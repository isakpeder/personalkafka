package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// ErrOutOfRange means the offset was never written, or was already deleted.
var ErrOutOfRange = errors.New("storage: offset out of range")

// default size a segment can reach before a new one is started
const defaultMaxSegmentBytes = 16 << 20 // 16 MiB

// Config holds the log's settings.
type Config struct {
	MaxSegmentBytes int64         // start a new segment once the newest one reaches this size, 0 means 16 MiB
	MaxLogBytes     int64         // delete oldest segments once the whole log is bigger than this, 0 means keep everything
	MaxAge          time.Duration // delete segments whose newest record is older than this, 0 means keep forever
}

// Log is the full ordered list of records, stored as a folder of segments.
type Log struct {
	dir      string     // folder holding the .log and .index files
	config   Config     // settings, defaults filled in
	segments []*segment // oldest first, the last one gets new records
}

// OpenLog opens every segment in folder dir, creating the folder and a first segment if there are none.
func OpenLog(dir string, config Config) (*Log, error) {
	if config.MaxSegmentBytes <= 0 {
		config.MaxSegmentBytes = defaultMaxSegmentBytes
	}

	if err := os.MkdirAll(dir, 0o755); err != nil { // creates "data" and any missing parent folders, ok if it exists
		return nil, err
	}

	// ReadDir sorts by name, and the zero padding makes name order the same as offset order
	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	var bases []int64
	for _, file := range files {
		if file.IsDir() || filepath.Ext(file.Name()) != ".log" { // skip .index files and anything else
			continue
		}
		baseOffset, err := parseSegmentName(file.Name()) // "00000000000000001000.log" -> 1000
		if err != nil {
			return nil, err
		}
		bases = append(bases, baseOffset)
	}

	// A crash can leave a half written record at the end of the newest segment. Older ones were
	// synced when the log rolled past them, so they're whole and opening them stays strict.
	if len(bases) > 0 {
		if _, err := recoverSegment(dir, bases[len(bases)-1]); err != nil {
			return nil, err
		}
	}

	l := &Log{dir: dir, config: config}
	for _, baseOffset := range bases {
		s, err := openSegment(dir, baseOffset)
		if err != nil {
			return nil, errors.Join(err, l.Close()) // close the segments already opened
		}
		l.segments = append(l.segments, s)
	}

	// The newest segment's index can be out of date after a crash, so make it again from the records
	if len(l.segments) > 0 {
		if err := l.active().rebuildIndex(); err != nil {
			return nil, errors.Join(err, l.Close())
		}
	}

	// Brand new log: first segment starts at offset 0
	if len(l.segments) == 0 {
		s, err := openSegment(dir, 0)
		if err != nil {
			return nil, err
		}
		l.segments = append(l.segments, s)
	}

	// Settings might have changed since last time, so the log could already be over its limits
	if err := l.DeleteOld(); err != nil {
		return nil, errors.Join(err, l.Close())
	}
	return l, nil
}

// active is the newest segment, the only one that gets new records
func (l *Log) active() *segment {
	return l.segments[len(l.segments)-1]
}

// NextOffset is the number the next appended record will get.
func (l *Log) NextOffset() int64 {
	return l.active().nextOffset
}

// Append adds payload to the end of the log and returns its offset.
func (l *Log) Append(payload []byte) (int64, error) {
	if l.active().size >= l.config.MaxSegmentBytes { // newest segment is full, start the next one first
		if err := l.roll(); err != nil {
			return 0, err
		}
	}
	offset, _, err := l.active().append(payload) // position stays inside storage, callers only need the offset
	return offset, err
}

// roll starts a new segment, numbered by the next offset: segment 0 holding 0-999 -> new segment 1000.
func (l *Log) roll() error {
	old := l.active()

	// The old segment never gets written again, so put it on the disk now.
	// That way after a crash only the newest segment can have a half writen record at its end.
	if err := old.sync(); err != nil {
		return err
	}

	s, err := openSegment(l.dir, old.nextOffset)
	if err != nil {
		return err
	}
	l.segments = append(l.segments, s)

	// A segment just became deletable. Retention is cleanup, so a failed delete shouldn't
	// fail the append, it gets tried again next roll.
	l.DeleteOld()
	return nil
}

// size is how many bytes all segments take up together
func (l *Log) size() int64 {
	var total int64
	for _, s := range l.segments {
		total += s.size
	}
	return total
}

// DeleteOld deletes the oldest segments while the log is over its limits.
// The newest segment is never deleted, it's where new records go. Old segments are also checked
// on every roll and open, the broker can call this on a timer so a quiet log still ages out.
func (l *Log) DeleteOld() error {
	for len(l.segments) > 1 {
		oldest := l.segments[0]

		tooBig := l.config.MaxLogBytes > 0 && l.size() > l.config.MaxLogBytes
		tooOld := false
		if l.config.MaxAge > 0 {
			info, err := oldest.file.Stat()
			if err != nil {
				return err
			}
			// ModTime is when the file was last written, so when its newest record was added
			tooOld = time.Since(info.ModTime()) > l.config.MaxAge
		}
		if !tooBig && !tooOld { // only checks the oldest, so the log never gets a gap in the middle
			return nil
		}

		l.segments = l.segments[1:] // out of the log first, so reads of it give ErrOutOfRange even if deleting fails
		if err := oldest.remove(); err != nil {
			return err
		}
	}
	return nil
}

// Read returns the payload of record number offset.
func (l *Log) Read(offset int64) ([]byte, error) {
	if offset < l.segments[0].baseOffset || offset >= l.active().nextOffset {
		return nil, fmt.Errorf("%w: %d", ErrOutOfRange, offset) // %w keeps ErrOutOfRange checkable with errors.Is
	}

	// Segments are sorted by base offset, so binary search for the first one starting after offset.
	// The one right before it holds the record: offset 1003 with segments 0, 1000, 2000 -> 1000.
	i := sort.Search(len(l.segments), func(i int) bool {
		return l.segments[i].baseOffset > offset
	})
	return l.segments[i-1].read(offset) // i is at least 1, the range check above made sure
}

// Close puts every segment on the disk and closes it (keeps going if one fails).
func (l *Log) Close() error {
	var errs []error
	for _, s := range l.segments {
		errs = append(errs, s.close())
	}
	return errors.Join(errs...) // nil if every close worked
}

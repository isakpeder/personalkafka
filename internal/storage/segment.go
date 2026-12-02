package storage

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/isakpeder/personalkafka/internal/record"
)

// how many bytes of records go between index entries by default
const defaultIndexInterval = 4096

// segment is one file on disk holding records back to back.
type segment struct {
	file            *os.File // the open file
	index           *index   // where some of the records start, for fast lookups
	size            int64    // bytes in the file so far, also where the next record will start
	baseOffset      int64    // number of the first record in file
	nextOffset      int64    // number next appended record will get
	indexInterval   int64    // bytes of records between index entries
	bytesSinceIndex int64    // bytes appended since the last index entry
}

// return s the file name for a segment, zero-paddded so names sort in number order
func segmentName(baseOffset int64) string {
	name := fmt.Sprintf("%020d.log", baseOffset) // 1000 -> "00000000000000001000.log"
	return name
}

// parseSegmentName does the reverse of segmentName: file name -> base offset.
func parseSegmentName(name string) (int64, error) {
	digits, hasLog := strings.CutSuffix(name, ".log") // text without ".log" and ifn ".log" was there
	if !hasLog {
		return 0, fmt.Errorf("storage: bad segemnt name %q", name)
	}

	baseOffset, err := strconv.ParseInt(digits, 10, 64) // "00000000000000001000" -> 1000
	if err != nil {                                     // not a number
		return 0, fmt.Errorf("storage: bad segment name %q", name)
	}

	// Reject names segmentName would never make, like "5.log" (not padded) or negative numbers.
	if baseOffset < 0 || segmentName(baseOffset) != name {
		return 0, fmt.Errorf("storage: bad segmnet name %q", name)
	}
	return baseOffset, nil
}

// Returns how many whole good records are at the start of file, and how many bytes they take up.
// err says why it stopped early (cut off/damaged/disk failure), nil if it reached a clean end.
func countRecords(file io.Reader) (count, size int64, err error) {
	reader := bufio.NewReader(file) // reads file in big chunks -> so fewer trips to  OS

	for {
		payload, err := record.Read(reader)
		if errors.Is(err, io.EOF) { // no more records
			return count, size, nil
		}
		if err != nil { // stop here, count and size still say how much was good
			return count, size, err
		}
		count++
		size += int64(record.HeaderSize + len(payload)) // "hi" -> 8 + 2 = 10 bytes
	}
}

// Opens the segment in folder dir that starts at baseOffset, creating it if it doesn't exist
func openSegment(dir string, baseOffset int64) (*segment, error) {
	path := filepath.Join(dir, segmentName(baseOffset))                      // "data" + 1000 -> "data/00000000000000001000.log"
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644) // 0o644: owner can read/write, others can only read
	if err != nil {
		return nil, err
	}

	count, size, err := countRecords(file) // records already in file and their bytes (0, 0 if new)
	if err != nil {
		file.Close() // close if can't use, recoverSegment fixes a damaged end
		return nil, err
	}

	idx, err := openIndex(dir, baseOffset) // "data/00000000000000001000.index"
	if err != nil {
		file.Close()
		return nil, err
	}

	// On reopen, count from where the last indexed record started, so spacing picks up where it left off
	bytesSinceIndex := size
	if n := len(idx.entries); n > 0 {
		bytesSinceIndex = size - int64(idx.entries[n-1].pos)
	}

	return &segment{
		file:            file,
		index:           idx,
		size:            size,
		baseOffset:      baseOffset,
		nextOffset:      baseOffset + count,
		indexInterval:   defaultIndexInterval,
		bytesSinceIndex: bytesSinceIndex,
	}, nil
}

// recoverSegment cuts a half written or damaged end off the segment starting at baseOffset,
// keeping every whole good record before it. Returns how many bytes were cut (0 if none).
func recoverSegment(dir string, baseOffset int64) (int64, error) {
	file, err := os.OpenFile(filepath.Join(dir, segmentName(baseOffset)), os.O_RDWR, 0) // no O_CREATE, it must exist
	if err != nil {
		return 0, err
	}
	defer file.Close() // openSegment reopens it after

	info, err := file.Stat()
	if err != nil {
		return 0, err
	}

	_, good, err := countRecords(file) // bytes of whole good records
	if err != nil && !errors.Is(err, record.ErrIncomplete) && !errors.Is(err, record.ErrCorrupt) {
		return 0, err // disk failure, not bad data, so dont cut anything
	}
	if good == info.Size() { // nothing bad at the end
		return 0, nil
	}

	if err := file.Truncate(good); err != nil {
		return 0, err
	}
	return info.Size() - good, file.Sync() // cut is on the disk before anything new is appended
}

// adds payload as a record at the end of the segmnt, and returns its offset (record number)
// and the byte position where it starts. Failed write is cut back off file.
func (s *segment) append(payload []byte) (offset, pos int64, err error) {
	rec, err := record.Encode(payload) // payload -> [length][CRC][payload] bytes
	if err != nil {
		return 0, 0, err
	}

	offset = s.nextOffset // this record's number
	pos = s.size          // record starts where file currently ends
	n, err := s.file.Write(rec)
	if err != nil {
		// Write mgiht stop partway so cut off the partial record.
		// Join also reports the Truncate error if there is one.
		return 0, 0, errors.Join(err, s.file.Truncate(pos))
	}

	// A failed index write is ok to skip: the record is already saved, lookups just
	// scan a bit further, and the next append tries again.
	s.trackIndex(offset, pos, int64(n))

	s.size += int64(n) // next record starts after this one
	s.nextOffset++     // and gets the next number
	return offset, pos, nil
}

// trackIndex adds an index entry for the record at pos once enough bytes went by since the
// last one, then counts the record's n bytes toward the next entry.
func (s *segment) trackIndex(offset, pos, n int64) error {
	var err error
	if s.bytesSinceIndex >= s.indexInterval {
		err = s.index.write(offset, pos)
		if err == nil {
			s.bytesSinceIndex = 0
		}
	}
	s.bytesSinceIndex += n
	return err
}

// rebuildIndex throws the index away and makes it again from the records in the file.
// After a crash the index can be out of date, like pointing at records that got cut off.
func (s *segment) rebuildIndex() error {
	if err := s.index.reset(); err != nil {
		return err
	}
	s.bytesSinceIndex = 0

	section := io.NewSectionReader(s.file, 0, s.size) // every good record, file position untouched
	reader := bufio.NewReader(section)
	offset, pos := s.baseOffset, int64(0) // first record: base offset at byte 0

	for {
		payload, err := record.Read(reader)
		if errors.Is(err, io.EOF) { // indexed every record
			return nil
		}
		if err != nil {
			return err
		}

		n := int64(record.HeaderSize + len(payload))         // "hi" -> 10 bytes
		if err := s.trackIndex(offset, pos, n); err != nil { // same spacing as append
			return err
		}
		offset++ // next record has the next number
		pos += n // and starts right after this one
	}
}

// returns the payload of the record that starts at byte pos
func (s *segment) readAt(pos int64) ([]byte, error) {
	if pos < 0 || pos > s.size { // pos == s.size is allowed, there's just no record there yet
		return nil, fmt.Errorf("storage: position %d outside segment", pos)
	}

	section := io.NewSectionReader(s.file, pos, s.size-pos) // only the bytes from pos to end of good data
	return record.Read(section)                             // reads one record and checks its CRC
}

// returns the payload of record number offset. The index gives a nearby starting point,
// then records are read forward untill the right one.
func (s *segment) read(offset int64) ([]byte, error) {
	if offset < s.baseOffset || offset >= s.nextOffset { // not in this segment, or not written yet
		return nil, fmt.Errorf("storage: offset %d outside segment", offset)
	}

	current, pos := s.index.lookup(offset) // closest indexed record at or before offset: 1003 -> 1002 at byte 20
	if pos > s.size {                      // index ahead of the data, only after a crash (fixed in recovery)
		return nil, fmt.Errorf("storage: index position %d past end of segment", pos)
	}

	section := io.NewSectionReader(s.file, pos, s.size-pos) // from pos to end of good data, file position untouched
	reader := bufio.NewReader(section)                      // records come one after another, so read in big chunks

	for {
		payload, err := record.Read(reader)
		if errors.Is(err, io.EOF) { // offset is below nextOffset so it should be here, running out means file is wrong
			return nil, io.ErrUnexpectedEOF
		}
		if err != nil {
			return nil, err
		}
		if current == offset {
			return payload, nil
		}
		current++ // skipped one, the next record has the next number
	}
}

// forces the file's data and its index onto physical disk -> ultimately to survive power cut
func (s *segment) sync() error {
	return errors.Join(s.file.Sync(), s.index.sync())
}

// puts data on the disk, then closes file and index (closes even if sync fails)
func (s *segment) close() error {
	return errors.Join(s.file.Sync(), s.file.Close(), s.index.close()) // index.close syncs the index itself
}

// closes file, then deletes it and its index
func (s *segment) remove() error {
	return errors.Join(s.file.Close(), os.Remove(s.file.Name()), s.index.remove())
}

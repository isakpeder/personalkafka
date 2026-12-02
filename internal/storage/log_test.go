package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/isakpeder/personalkafka/internal/record"
)

// mustOpenLog opens a log, failing the test on error. It's closed when the test ends.
func mustOpenLog(t *testing.T, dir string, config Config) *Log {
	t.Helper()
	l, err := OpenLog(dir, config)
	if err != nil {
		t.Fatalf("OpenLog: unexpected error: %v", err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

func TestOpenLogNew(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data") // doesn't exist yet
	l := mustOpenLog(t, dir, Config{})

	if len(l.segments) != 1 || l.segments[0].baseOffset != 0 {
		t.Fatalf("segments = %d, want one starting at 0", len(l.segments))
	}
	if _, err := os.Stat(filepath.Join(dir, segmentName(0))); err != nil {
		t.Errorf("first segment file: %v", err)
	}
}

func TestOpenLogExisting(t *testing.T) {
	dir := t.TempDir()
	for _, baseOffset := range []int64{1000, 0} { // made out of order, should load in order
		s, err := openSegment(dir, baseOffset)
		if err != nil {
			t.Fatalf("openSegment: unexpected error: %v", err)
		}
		s.close()
	}
	if err := os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("hi"), 0o644); err != nil {
		t.Fatalf("WriteFile: unexpected error: %v", err)
	}

	l := mustOpenLog(t, dir, Config{})
	if len(l.segments) != 2 || l.segments[0].baseOffset != 0 || l.segments[1].baseOffset != 1000 {
		t.Fatalf("segments = %d, want 0 then 1000", len(l.segments))
	}
}

func TestOpenLogBadName(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "5.log"), nil, 0o644); err != nil {
		t.Fatalf("WriteFile: unexpected error: %v", err)
	}

	if _, err := OpenLog(dir, Config{}); err == nil {
		t.Errorf("OpenLog: want an error for 5.log")
	}
}

// smallSegments makes each segment hold 2 records of 16 bytes, like "record-0"
var smallSegments = Config{MaxSegmentBytes: 32}

// appendRecords appends "record-from" up to "record-(to-1)", checking each gets its own number as offset.
func appendRecords(t *testing.T, l *Log, from, to int) {
	t.Helper()
	for i := from; i < to; i++ {
		offset, err := l.Append([]byte(fmt.Sprintf("record-%d", i)))
		if err != nil {
			t.Fatalf("Append(%d): unexpected error: %v", i, err)
		}
		if offset != int64(i) {
			t.Fatalf("Append(%d) offset = %d, want %d", i, offset, i)
		}
	}
}

// checkRecords reads offsets 0 to n-1 and checks each is "record-<offset>".
func checkRecords(t *testing.T, l *Log, n int) {
	t.Helper()
	for i := n - 1; i >= 0; i-- { // backwards so each read stands on its own
		payload, err := l.Read(int64(i))
		if err != nil {
			t.Fatalf("Read(%d): unexpected error: %v", i, err)
		}
		if want := fmt.Sprintf("record-%d", i); string(payload) != want {
			t.Errorf("Read(%d) = %q, want %q", i, payload, want)
		}
	}
}

// baseOffsets lists the base offset of every segment, oldest first.
func baseOffsets(l *Log) []int64 {
	var bases []int64
	for _, s := range l.segments {
		bases = append(bases, s.baseOffset)
	}
	return bases
}

func TestLogRolls(t *testing.T) {
	l := mustOpenLog(t, t.TempDir(), smallSegments)
	appendRecords(t, l, 0, 5)

	if got, want := baseOffsets(l), []int64{0, 2, 4}; !slices.Equal(got, want) {
		t.Errorf("segments = %v, want %v", got, want)
	}
	checkRecords(t, l, 5)
}

func TestLogReopenAfterRolling(t *testing.T) {
	dir := t.TempDir()
	l := mustOpenLog(t, dir, smallSegments)
	appendRecords(t, l, 0, 5)
	if err := l.Close(); err != nil {
		t.Fatalf("Close: unexpected error: %v", err)
	}

	l = mustOpenLog(t, dir, smallSegments)
	appendRecords(t, l, 5, 7) // 5 fills segment 4, 6 starts segment 6

	if got, want := baseOffsets(l), []int64{0, 2, 4, 6}; !slices.Equal(got, want) {
		t.Errorf("segments = %v, want %v", got, want)
	}
	checkRecords(t, l, 7)
}

func TestLogReadOutOfRange(t *testing.T) {
	l := mustOpenLog(t, t.TempDir(), smallSegments)
	appendRecords(t, l, 0, 3)

	for _, offset := range []int64{-1, 3, 100} {
		if _, err := l.Read(offset); !errors.Is(err, ErrOutOfRange) {
			t.Errorf("Read(%d): err = %v, want ErrOutOfRange", offset, err)
		}
	}
}

// writeAt overwrites bytes in the file at path starting at byte pos, like a crash or bad disk would.
func writeAt(t *testing.T, path string, data []byte, pos int64) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("os.OpenFile: unexpected error: %v", err)
	}
	defer f.Close()
	if _, err := f.WriteAt(data, pos); err != nil {
		t.Fatalf("WriteAt: unexpected error: %v", err)
	}
}

// closedLog writes records 0 to n-1 with small segments, closes the log, and returns its folder.
func closedLog(t *testing.T, n int) string {
	t.Helper()
	dir := t.TempDir()
	l := mustOpenLog(t, dir, smallSegments)
	appendRecords(t, l, 0, n)
	if err := l.Close(); err != nil {
		t.Fatalf("Close: unexpected error: %v", err)
	}
	return dir
}

func TestLogRecoversCutOffRecord(t *testing.T) {
	dir := closedLog(t, 3)                                                    // segment 2 holds record-2, 16 bytes
	writeAt(t, filepath.Join(dir, segmentName(2)), []byte{0, 0, 0, 8, 1}, 16) // 5 bytes of a record that never finished

	l := mustOpenLog(t, dir, smallSegments)
	checkRecords(t, l, 3)
	appendRecords(t, l, 3, 5) // numbering carries on at 3
	checkRecords(t, l, 5)
}

func TestLogRecoversCorruptRecord(t *testing.T) {
	dir := closedLog(t, 3)
	writeAt(t, filepath.Join(dir, segmentName(2)), []byte{'X'}, 8) // "record-2" -> "Xecord-2", CRC wont match

	l := mustOpenLog(t, dir, smallSegments)
	if _, err := l.Read(2); !errors.Is(err, ErrOutOfRange) {
		t.Errorf("Read(2): err = %v, want ErrOutOfRange (record was cut)", err)
	}
	checkRecords(t, l, 2)
	appendRecords(t, l, 2, 3) // offset 2 gets used again
	checkRecords(t, l, 3)
}

func TestLogOlderSegmentDamaged(t *testing.T) {
	dir := closedLog(t, 3)
	writeAt(t, filepath.Join(dir, segmentName(0)), []byte{'X'}, 8) // older segments are never cut

	if _, err := OpenLog(dir, smallSegments); !errors.Is(err, record.ErrCorrupt) {
		t.Errorf("OpenLog: err = %v, want ErrCorrupt", err)
	}
}

func TestRecoverSegment(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir, 1000)
	s.indexInterval = 0 // index every record
	mustAppend(t, s, "hi")
	mustAppend(t, s, "hello")
	s.close()

	if cut, err := recoverSegment(dir, 1000); err != nil || cut != 0 {
		t.Errorf("recoverSegment on good segment = %d, %v, want 0, nil", cut, err)
	}

	writeAt(t, filepath.Join(dir, segmentName(1000)), []byte{0, 0}, 23) // 2 junk bytes after "hello"
	if cut, err := recoverSegment(dir, 1000); err != nil || cut != 2 {
		t.Errorf("recoverSegment = %d, %v, want 2, nil", cut, err)
	}
	s = mustOpen(t, dir, 1000)
	if s.size != 23 || s.nextOffset != 1002 {
		t.Errorf("size, nextOffset = %d, %d, want 23, 1002", s.size, s.nextOffset)
	}
}

func TestRebuildIndex(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir, 1000)
	s.indexInterval = 0                         // index every record
	mustAppend(t, s, "hi")                      // 1000 at 0
	mustAppend(t, s, "hello")                   // 1001 at 10
	mustAppend(t, s, "again")                   // 1002 at 23
	if err := s.file.Truncate(10); err != nil { // like a crash losing the last two records but not their index entries
		t.Fatalf("Truncate: unexpected error: %v", err)
	}
	s.close()

	s = mustOpen(t, dir, 1000)
	s.indexInterval = 0
	if err := s.rebuildIndex(); err != nil {
		t.Fatalf("rebuildIndex: unexpected error: %v", err)
	}
	if len(s.index.entries) != 1 {
		t.Errorf("entries = %d, want 1 (only 1000 is left)", len(s.index.entries))
	}

	// 1001 and 1002 get new positions. A stale entry saying 1002 is at 23 would land mid record.
	mustAppend(t, s, "later!") // 1001 at 10, 14 bytes
	mustAppend(t, s, "x")      // 1002 at 24
	if got := mustRead(t, s, 1002); got != "x" {
		t.Errorf("read(1002) = %q, want %q", got, "x")
	}
}

func TestOpenLogRebuildsIndex(t *testing.T) {
	dir := closedLog(t, 3)
	writeAt(t, filepath.Join(dir, indexName(2)), []byte{0, 0, 0, 5, 0, 0, 0, 100}, 0) // made up entry: 7 at byte 100

	l := mustOpenLog(t, dir, smallSegments)
	if n := len(l.active().index.entries); n != 0 {
		t.Errorf("entries = %d, want 0 (records are smaller than the index interval)", n)
	}
}

func TestRetentionBySize(t *testing.T) {
	dir := t.TempDir()
	l := mustOpenLog(t, dir, Config{MaxSegmentBytes: 32, MaxLogBytes: 40})
	appendRecords(t, l, 0, 7) // segments of 2 records: 0, 2, 4, 6

	// Rolling to 4 made the log 64 bytes, so 0 went. Rolling to 6 did the same to 2.
	if got, want := baseOffsets(l), []int64{4, 6}; !slices.Equal(got, want) {
		t.Errorf("segments = %v, want %v", got, want)
	}
	for _, name := range []string{segmentName(0), indexName(0), segmentName(2)} {
		if _, err := os.Stat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s still there: err = %v", name, err)
		}
	}
	if _, err := l.Read(0); !errors.Is(err, ErrOutOfRange) {
		t.Errorf("Read(0): err = %v, want ErrOutOfRange", err)
	}
	for i := 4; i < 7; i++ {
		if payload, err := l.Read(int64(i)); err != nil || string(payload) != fmt.Sprintf("record-%d", i) {
			t.Errorf("Read(%d) = %q, %v", i, payload, err)
		}
	}
}

func TestRetentionBySizeOnOpen(t *testing.T) {
	dir := closedLog(t, 5) // segments 0, 2, 4, no size limit

	l := mustOpenLog(t, dir, Config{MaxSegmentBytes: 32, MaxLogBytes: 20})
	if got, want := baseOffsets(l), []int64{4}; !slices.Equal(got, want) {
		t.Errorf("segments = %v, want %v", got, want)
	}
}

// age sets the file's last modified time to d ago, like it was last written then.
func age(t *testing.T, path string, d time.Duration) {
	t.Helper()
	then := time.Now().Add(-d)
	if err := os.Chtimes(path, then, then); err != nil {
		t.Fatalf("Chtimes: unexpected error: %v", err)
	}
}

func TestRetentionByAge(t *testing.T) {
	dir := closedLog(t, 5) // segments 0, 2, 4
	age(t, filepath.Join(dir, segmentName(0)), 3*time.Hour)
	age(t, filepath.Join(dir, segmentName(2)), 30*time.Minute)

	l := mustOpenLog(t, dir, Config{MaxSegmentBytes: 32, MaxAge: time.Hour})
	if got, want := baseOffsets(l), []int64{2, 4}; !slices.Equal(got, want) {
		t.Errorf("segments = %v, want %v", got, want)
	}
}

func TestRetentionByAgeStopsAtYoung(t *testing.T) {
	dir := closedLog(t, 5)
	age(t, filepath.Join(dir, segmentName(2)), 3*time.Hour) // old, but 0 before it is young

	l := mustOpenLog(t, dir, Config{MaxSegmentBytes: 32, MaxAge: time.Hour})
	if got, want := baseOffsets(l), []int64{0, 2, 4}; !slices.Equal(got, want) {
		t.Errorf("segments = %v, want %v (deleting 2 alone would leave a gap)", got, want)
	}
}

func TestRetentionByAgeKeepsNewest(t *testing.T) {
	dir := closedLog(t, 5)
	for _, baseOffset := range []int64{0, 2, 4} {
		age(t, filepath.Join(dir, segmentName(baseOffset)), 3*time.Hour)
	}

	l := mustOpenLog(t, dir, Config{MaxSegmentBytes: 32, MaxAge: time.Hour})
	if got, want := baseOffsets(l), []int64{4}; !slices.Equal(got, want) {
		t.Errorf("segments = %v, want %v", got, want)
	}
	appendRecords(t, l, 5, 6) // numbering carries on after everything old is gone
}

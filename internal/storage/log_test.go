package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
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

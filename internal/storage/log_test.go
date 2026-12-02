package storage

import (
	"os"
	"path/filepath"
	"testing"
)

// mustOpenLog opens a log, failing the test on error. It's closed when the test ends.
func mustOpenLog(t *testing.T, dir string) *Log {
	t.Helper()
	l, err := OpenLog(dir)
	if err != nil {
		t.Fatalf("OpenLog: unexpected error: %v", err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

func TestOpenLogNew(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data") // doesn't exist yet
	l := mustOpenLog(t, dir)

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

	l := mustOpenLog(t, dir)
	if len(l.segments) != 2 || l.segments[0].baseOffset != 0 || l.segments[1].baseOffset != 1000 {
		t.Fatalf("segments = %d, want 0 then 1000", len(l.segments))
	}
}

func TestOpenLogBadName(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "5.log"), nil, 0o644); err != nil {
		t.Fatalf("WriteFile: unexpected error: %v", err)
	}

	if _, err := OpenLog(dir); err == nil {
		t.Errorf("OpenLog: want an error for 5.log")
	}
}

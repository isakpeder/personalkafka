package storage

import (
	"math"
	"os"
	"testing"
)

// mustOpenIndex opens an index, failing the test on error. The file is closed when the test ends.
func mustOpenIndex(t *testing.T, dir string, baseOffset int64) *index {
	t.Helper()
	idx, err := openIndex(dir, baseOffset)
	if err != nil {
		t.Fatalf("openIndex: unexpected error: %v", err)
	}
	t.Cleanup(func() { idx.close() })
	return idx
}

// mustWrite adds an index entry, failing the test on error.
func mustWrite(t *testing.T, idx *index, offset, pos int64) {
	t.Helper()
	if err := idx.write(offset, pos); err != nil {
		t.Fatalf("write(%d, %d): unexpected error: %v", offset, pos, err)
	}
}

// checkLookup fails the test if lookup(offset) doesn't return wantOffset, wantPos.
func checkLookup(t *testing.T, idx *index, offset, wantOffset, wantPos int64) {
	t.Helper()
	if gotOffset, gotPos := idx.lookup(offset); gotOffset != wantOffset || gotPos != wantPos {
		t.Errorf("lookup(%d) = %d, %d, want %d, %d", offset, gotOffset, gotPos, wantOffset, wantPos)
	}
}

func TestIndexLookup(t *testing.T) {
	idx := mustOpenIndex(t, t.TempDir(), 1000)
	mustWrite(t, idx, 1002, 20)
	mustWrite(t, idx, 1005, 50)
	mustWrite(t, idx, 1009, 90)

	checkLookup(t, idx, 1000, 1000, 0) // before first entry -> start of segment
	checkLookup(t, idx, 1001, 1000, 0)
	checkLookup(t, idx, 1002, 1002, 20) // exact match
	checkLookup(t, idx, 1004, 1002, 20) // between entries -> the earlier one
	checkLookup(t, idx, 1005, 1005, 50)
	checkLookup(t, idx, 1009, 1009, 90)
	checkLookup(t, idx, 2000, 1009, 90) // after last entry -> the last one
}

func TestIndexLookupEmpty(t *testing.T) {
	idx := mustOpenIndex(t, t.TempDir(), 1000)

	checkLookup(t, idx, 1003, 1000, 0)
}

func TestIndexReopen(t *testing.T) {
	dir := t.TempDir()
	idx := mustOpenIndex(t, dir, 1000)
	mustWrite(t, idx, 1002, 20)
	mustWrite(t, idx, 1005, 50)
	if err := idx.close(); err != nil {
		t.Fatalf("close: unexpected error: %v", err)
	}

	idx = mustOpenIndex(t, dir, 1000)
	if len(idx.entries) != 2 {
		t.Fatalf("entries after reopen = %d, want 2", len(idx.entries))
	}
	checkLookup(t, idx, 1004, 1002, 20)
	checkLookup(t, idx, 1007, 1005, 50)
}

func TestIndexCutOffEntry(t *testing.T) {
	dir := t.TempDir()
	idx := mustOpenIndex(t, dir, 1000)
	mustWrite(t, idx, 1002, 20)
	mustWrite(t, idx, 1005, 50)
	if _, err := idx.file.WriteAt([]byte{1, 2, 3}, 16); err != nil { // 3 bytes of a half written third entry
		t.Fatalf("WriteAt: unexpected error: %v", err)
	}
	idx.close()

	idx = mustOpenIndex(t, dir, 1000)
	if len(idx.entries) != 2 {
		t.Fatalf("entries = %d, want 2 (cut off entry ignored)", len(idx.entries))
	}

	mustWrite(t, idx, 1009, 90) // lands on top of the 3 leftover bytes
	info, err := os.Stat(idx.file.Name())
	if err != nil {
		t.Fatalf("Stat: unexpected error: %v", err)
	}
	if info.Size() != 3*entrySize {
		t.Errorf("file size = %d, want %d", info.Size(), 3*entrySize)
	}
	checkLookup(t, idx, 1010, 1009, 90)
}

func TestIndexWriteOutOfOrder(t *testing.T) {
	idx := mustOpenIndex(t, t.TempDir(), 1000)
	mustWrite(t, idx, 1005, 50)

	for _, offset := range []int64{1005, 1003} { // same and smaller offsets would break the binary search
		if err := idx.write(offset, 60); err == nil {
			t.Errorf("write(%d): want an error", offset)
		}
	}
	if len(idx.entries) != 1 {
		t.Errorf("entries = %d, want 1", len(idx.entries))
	}
}

func TestIndexWriteDoesntFit(t *testing.T) {
	idx := mustOpenIndex(t, t.TempDir(), 1000)

	tests := []struct {
		name        string
		offset, pos int64
	}{
		{"offset before base", 999, 0},
		{"offset too far from base", 1000 + math.MaxUint32 + 1, 0},
		{"negative position", 1001, -1},
		{"position past 4 GiB", 1001, math.MaxUint32 + 1},
	}
	for _, tc := range tests {
		if err := idx.write(tc.offset, tc.pos); err == nil {
			t.Errorf("%s: want an error", tc.name)
		}
	}
}

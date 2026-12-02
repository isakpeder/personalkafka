package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
)

const entrySize = 8 // 4 bytes relative offset + 4 bytes position

// one index entry: where one record starts in its segment
type indexEntry struct {
	relOffset uint32 // record's offset minus segment's base offset (1003 - 1000 -> 3)
	pos       uint32 // byte position where record starts in the .log file
}

// index is a small file next to a segment holding (offset, position) pairs, oldest first.
type index struct {
	file       *os.File     // the open .index file
	baseOffset int64        // same base offset as its segment
	entries    []indexEntry // every entry in the file, kept in memory so lookups dont touch disk
}

// returns the file name for an index, same number as its segment: 1000 -> "00000000000000001000.index"
func indexName(baseOffset int64) string {
	return fmt.Sprintf("%020d.index", baseOffset)
}

// Opens the index in folder dir for the segment starting at baseOffset, creating it if it doesn't exist,
// and loads its entries into memory.
func openIndex(dir string, baseOffset int64) (*index, error) {
	path := filepath.Join(dir, indexName(baseOffset))
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644) // no O_APPEND, write puts each entry at its exact spot
	if err != nil {
		return nil, err
	}

	data, err := io.ReadAll(file) // whole file, small since index is sparse
	if err != nil {
		file.Close()
		return nil, err
	}

	// A crash can leave a half written entry at the end. Only whole entries are used,
	// and the next write lands on top of the leftover bytes.
	count := len(data) / entrySize // 19 bytes -> 2 whole entries
	entries := make([]indexEntry, count)
	for i := range entries {
		entry := data[i*entrySize : (i+1)*entrySize] // the i-th 8 bytes
		entries[i] = indexEntry{
			relOffset: binary.BigEndian.Uint32(entry[0:4]),
			pos:       binary.BigEndian.Uint32(entry[4:8]),
		}
	}

	return &index{file: file, baseOffset: baseOffset, entries: entries}, nil
}

// adds an entry saying record number offset starts at byte pos.
// Offsets must go up each time so lookups can binary search the entries.
func (idx *index) write(offset, pos int64) error {
	relOffset := offset - idx.baseOffset // 1003 - 1000 -> 3, fits in 4 bytes instead of 8
	if relOffset < 0 || relOffset > math.MaxUint32 || pos < 0 || pos > math.MaxUint32 {
		return fmt.Errorf("storage: index entry for offset %d at %d doesn't fit", offset, pos)
	}
	if n := len(idx.entries); n > 0 && int64(idx.entries[n-1].relOffset) >= relOffset {
		return fmt.Errorf("storage: index entry for offset %d out of order", offset)
	}

	var buf [entrySize]byte
	binary.BigEndian.PutUint32(buf[0:4], uint32(relOffset))
	binary.BigEndian.PutUint32(buf[4:8], uint32(pos))

	at := int64(len(idx.entries)) * entrySize // right after the last whole entry: 2 entries -> byte 16
	if _, err := idx.file.WriteAt(buf[:], at); err != nil {
		return err // a partial write gets written over by the next one, so no truncate needed
	}

	idx.entries = append(idx.entries, indexEntry{relOffset: uint32(relOffset), pos: uint32(pos)})
	return nil
}

// returns the closest indexed record at or before offset: its offset and byte position.
// With no entry that early, returns the segment's first record (base offset, position 0).
func (idx *index) lookup(offset int64) (entryOffset, pos int64) {
	relOffset := offset - idx.baseOffset // 1003 - 1000 -> 3

	// sort.Search binary searches for the first entry with a bigger relOffset than ours.
	// Entries are sorted (write makes sure), so the one right before it is the closest at or before.
	i := sort.Search(len(idx.entries), func(i int) bool {
		return int64(idx.entries[i].relOffset) > relOffset
	})
	if i == 0 { // every entry is after offset, or there are none
		return idx.baseOffset, 0
	}

	entry := idx.entries[i-1]
	return idx.baseOffset + int64(entry.relOffset), int64(entry.pos)
}

// reset empties the index, both the file and the entries in memory
func (idx *index) reset() error {
	if err := idx.file.Truncate(0); err != nil {
		return err
	}
	idx.entries = idx.entries[:0] // same memory, length 0
	return nil
}

// forces the index onto physical disk
func (idx *index) sync() error {
	return idx.file.Sync()
}

// puts index on the disk, then closes it (closes even if sync fails)
func (idx *index) close() error {
	return errors.Join(idx.sync(), idx.file.Close())
}

// closes index file, then deletes it
func (idx *index) remove() error {
	return errors.Join(idx.file.Close(), os.Remove(idx.file.Name()))
}

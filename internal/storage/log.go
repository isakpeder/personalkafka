package storage

import (
	"errors"
	"os"
	"path/filepath"
)

// Log is the full ordered list of records, stored as a folder of segments.
type Log struct {
	dir      string     // folder holding the .log and .index files
	segments []*segment // oldest first, the last one gets new records
}

// OpenLog opens every segment in folder dir, creating the folder and a first segment if there are none.
func OpenLog(dir string) (*Log, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil { // creates "data" and any missing parent folders, ok if it exists
		return nil, err
	}

	// ReadDir sorts by name, and the zero padding makes name order the same as offset order
	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	l := &Log{dir: dir}
	for _, file := range files {
		if file.IsDir() || filepath.Ext(file.Name()) != ".log" { // skip .index files and anything else
			continue
		}
		baseOffset, err := parseSegmentName(file.Name()) // "00000000000000001000.log" -> 1000
		if err != nil {
			return nil, errors.Join(err, l.Close())
		}
		s, err := openSegment(dir, baseOffset)
		if err != nil {
			return nil, errors.Join(err, l.Close()) // close the segments already opened
		}
		l.segments = append(l.segments, s)
	}

	// Brand new log: first segment starts at offset 0
	if len(l.segments) == 0 {
		s, err := openSegment(dir, 0)
		if err != nil {
			return nil, err
		}
		l.segments = append(l.segments, s)
	}
	return l, nil
}

// Close puts every segment on the disk and closes it (keeps going if one fails).
func (l *Log) Close() error {
	var errs []error
	for _, s := range l.segments {
		errs = append(errs, s.close())
	}
	return errors.Join(errs...) // nil if every close worked
}

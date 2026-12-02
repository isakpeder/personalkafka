// crashwriter appends records to a log forever, printing each offset once Append returns.
// The crash test kills it with kill -9 and checks every printed offset is still there.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/isakpeder/personalkafka/internal/storage"
)

func main() {
	dir := flag.String("dir", "data", "folder for the log")
	segmentBytes := flag.Int64("segment-bytes", 4096, "size a segment reaches before a new one starts")
	flag.Parse() // reads -dir and -segment-bytes from the command line

	l, err := storage.OpenLog(*dir, storage.Config{MaxSegmentBytes: *segmentBytes})
	if err != nil {
		fmt.Fprintln(os.Stderr, "crashwriter:", err)
		os.Exit(1)
	}

	for {
		want := l.NextOffset()                    // carries on after a restart: 1003 -> "record-1003"
		payload := fmt.Sprintf("record-%d", want) // payload says its own offset, so the test can check it
		offset, err := l.Append([]byte(payload))
		if err != nil {
			fmt.Fprintln(os.Stderr, "crashwriter:", err)
			os.Exit(1)
		}
		if offset != want {
			fmt.Fprintf(os.Stderr, "crashwriter: got offset %d, want %d\n", offset, want)
			os.Exit(1)
		}

		// Printed only after Append returned, so it's a promise: this record is saved.
		// os.Stdout has no buffer, so the line goes out right away.
		fmt.Println(offset)
	}
}

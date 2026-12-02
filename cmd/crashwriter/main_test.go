package main

import (
	"bufio"
	"fmt"
	"math/rand/v2"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/isakpeder/personalkafka/internal/storage"
)

const segmentBytes = 256 << 10 // 256 KiB, small so the writer rolls a lot

// TestCrash kills crashwriter with kill -9 at random moments, reopens the log after each kill,
// and checks every offset it printed (promised as saved) is still there and correct.
func TestCrash(t *testing.T) {
	if testing.Short() {
		t.Skip("slow: builds and kills a real program")
	}

	// Build the real program and run it directly. With "go run" the kill would hit
	// the go tool, and the writer it started would keep running.
	bin := filepath.Join(t.TempDir(), "crashwriter")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}

	dir := filepath.Join(t.TempDir(), "data")
	var promisedTotal int
	for round := range 10 {
		promised := runAndKill(t, bin, dir)
		promisedTotal += len(promised)
		checkLog(t, dir, promised, round)
	}
	if promisedTotal == 0 {
		t.Fatal("writer never printed an offset, so nothing was tested")
	}
	t.Logf("%d offsets promised over 10 kills, all still there", promisedTotal)
}

// runAndKill starts the writer, kills it after 20-80 ms, and returns every offset it printed.
func runAndKill(t *testing.T, bin, dir string) []int64 {
	t.Helper()
	cmd := exec.Command(bin, "-dir", dir, "-segment-bytes", strconv.Itoa(segmentBytes))
	stdout, err := cmd.StdoutPipe() // lets the test read what the writer prints
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Process.Kill sends SIGKILL, the same as kill -9: the writer stops instantly, no cleanup
	delay := time.Duration(20+rand.IntN(60)) * time.Millisecond
	timer := time.AfterFunc(delay, func() { cmd.Process.Kill() })
	defer timer.Stop()

	var promised []int64
	scanner := bufio.NewScanner(stdout)
	for scanner.Scan() { // one line per saved record, ends when the killed writer's output closes
		offset, err := strconv.ParseInt(scanner.Text(), 10, 64)
		if err != nil {
			t.Fatalf("writer printed %q, want an offset", scanner.Text())
		}
		promised = append(promised, offset)
	}
	cmd.Wait() // error is expected, the writer was killed
	return promised
}

// checkLog reopens the log and checks it holds every promised offset, plus every record before the end.
func checkLog(t *testing.T, dir string, promised []int64, round int) {
	t.Helper()
	l, err := storage.OpenLog(dir, storage.Config{MaxSegmentBytes: segmentBytes})
	if err != nil {
		t.Fatalf("round %d: OpenLog after kill: %v", round, err)
	}
	defer l.Close()

	if n := len(promised); n > 0 && l.NextOffset() <= promised[n-1] {
		t.Fatalf("round %d: log ends at %d, but writer promised %d", round, l.NextOffset(), promised[n-1])
	}

	// Records past the last promised one are ok (saved but killed before printing), so check them all
	for offset := int64(0); offset < l.NextOffset(); offset++ {
		payload, err := l.Read(offset)
		if err != nil {
			t.Fatalf("round %d: Read(%d): %v", round, offset, err)
		}
		if want := fmt.Sprintf("record-%d", offset); string(payload) != want {
			t.Fatalf("round %d: Read(%d) = %q, want %q", round, offset, payload, want)
		}
	}
}

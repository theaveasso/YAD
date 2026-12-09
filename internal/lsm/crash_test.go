package lsm

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
)

// TestCrashRecovery kills a writer process for real (no clean shutdown,
// like kill -9 or a power cut) and checks that every acknowledged write
// survived.
//
// The test binary runs itself as the child: with YAD_CRASH_CHILD=1 it
// becomes the writer. The child prints "acked N" only after Put(N)
// returned, so every printed N is a promise the database made.
func TestCrashRecovery(t *testing.T) {
	if os.Getenv("YAD_CRASH_CHILD") == "1" {
		runCrashChild(os.Getenv("YAD_CRASH_DIR"))
		return
	}

	directory := t.TempDir()
	child := exec.Command(os.Args[0], "-test.run=^TestCrashRecovery$")
	child.Env = append(os.Environ(), "YAD_CRASH_CHILD=1", "YAD_CRASH_DIR="+directory)
	output, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}

	lastAcked := -1
	lineScanner := bufio.NewScanner(output)
	for lineScanner.Scan() {
		if number, found := strings.CutPrefix(lineScanner.Text(), "acked "); found {
			lastAcked, _ = strconv.Atoi(number)
			if lastAcked >= 500 {
				break
			}
		}
	}
	child.Process.Kill() // no Close, no flush: the process just stops
	child.Wait()
	if lastAcked < 500 {
		t.Fatalf("child stopped early at %d acknowledged writes", lastAcked)
	}

	db := openTestDB(t, directory, Options{MemtableBytes: 64 << 10, SyncWrites: true})
	defer db.Close()
	for number := 0; number <= lastAcked; number++ {
		mustGet(t, db, fmt.Sprintf("k%06d", number), fmt.Sprintf("v%06d", number))
	}
	t.Logf("killed after %d acknowledged writes; all %d recovered", lastAcked+1, lastAcked+1)
}

func runCrashChild(directory string) {
	db, err := Open(directory, Options{MemtableBytes: 64 << 10, SyncWrites: true})
	if err != nil {
		fmt.Println("open failed:", err)
		os.Exit(1)
	}
	for number := 0; ; number++ {
		key, value := fmt.Sprintf("k%06d", number), fmt.Sprintf("v%06d", number)
		if err := db.Put([]byte(key), []byte(value)); err != nil {
			fmt.Println("put failed:", err)
			os.Exit(1)
		}
		fmt.Printf("acked %d\n", number)
	}
}

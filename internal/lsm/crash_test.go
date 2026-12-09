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
			if lastAcked >= crashAckTarget {
				break
			}
		}
	}
	child.Process.Kill() // no Close, no flush: the process just stops
	child.Wait()
	if lastAcked < crashAckTarget {
		t.Fatalf("child stopped early at %d acknowledged writes", lastAcked)
	}

	db := openTestDB(t, directory, crashOptions)
	defer db.Close()
	if db.nextFileNumber < 10 {
		t.Fatalf("only %d tables were ever written: the kill never overlapped flush/compaction", db.nextFileNumber-1)
	}
	for number := 0; number <= lastAcked; number++ {
		mustGet(t, db, fmt.Sprintf("k%06d", number), fmt.Sprintf("v%06d", number))
	}
	t.Logf("killed after %d acknowledged writes; all %d recovered", lastAcked+1, lastAcked+1)
}

var crashOptions = Options{MemtableBytes: 512, L0CompactionTrigger: 4, SyncWrites: false}

const crashAckTarget = 3000

func runCrashChild(directory string) {
	db, err := Open(directory, crashOptions)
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

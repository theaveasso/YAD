package lsm

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestOpenRemovesFilesTheManifestDoesNotName(t *testing.T) {
	directory := t.TempDir()
	db := openTestDB(t, directory, testOptions(256))
	for number := range 40 {
		if err := db.Put([]byte(fmt.Sprintf("k%03d", number)), []byte(fmt.Sprintf("v%03d", number))); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	named, err := readManifest(filepath.Join(directory, manifestFileName))
	if err != nil || len(named) == 0 {
		t.Fatalf("manifest names %v, %v; want some tables", named, err)
	}

	leftovers := []string{"999999.sst", "000777.sst.tmp", manifestFileName + ".tmp"}
	for _, name := range leftovers {
		if err := os.WriteFile(filepath.Join(directory, name), []byte("left by a crash"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	neighbours := []string{"incarnation", filepath.Join("raft", "raft-state.tmp")}
	for _, name := range neighbours {
		os.MkdirAll(filepath.Dir(filepath.Join(directory, name)), 0o755)
		if err := os.WriteFile(filepath.Join(directory, name), []byte("not the LSM's"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	db = openTestDB(t, directory, testOptions(256))
	defer db.Close()
	for number := range 40 {
		mustGet(t, db, fmt.Sprintf("k%03d", number), fmt.Sprintf("v%03d", number))
	}
	for _, name := range leftovers {
		if _, err := os.Stat(filepath.Join(directory, name)); !os.IsNotExist(err) {
			t.Errorf("%s is still there after open (stat: %v)", name, err)
		}
	}
	for _, name := range append(neighbours, named...) {
		if _, err := os.Stat(filepath.Join(directory, name)); err != nil {
			t.Errorf("open removed %s, which it must keep: %v", name, err)
		}
	}
}

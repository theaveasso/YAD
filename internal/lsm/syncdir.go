package lsm

import (
	"errors"
	"os"
	"runtime"
)

// syncDirectory makes renames, creates and removes in directory survive a power cut; Windows cannot fsync a directory and journals that metadata itself.
func syncDirectory(directory string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	handle, err := os.Open(directory)
	if err != nil {
		return err
	}
	return errors.Join(handle.Sync(), handle.Close())
}

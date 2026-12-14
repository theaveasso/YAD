package raft

import (
	"bytes"
	"fmt"
	"testing"
)

func BenchmarkFilePersisterAppendAfterSnapshot(b *testing.B) {
	state := bytes.Repeat([]byte("l"), 64<<10)
	for _, snapshotBytes := range []int{1 << 20, 16 << 20, 64 << 20} {
		b.Run(fmt.Sprintf("snapshot=%dMiB", snapshotBytes>>20), func(b *testing.B) {
			persister, err := NewFilePersister(b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			if err := persister.Save(state, bytes.Repeat([]byte("s"), snapshotBytes)); err != nil {
				b.Fatal(err)
			}
			for b.Loop() {
				if err := persister.Save(state, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

package snapshotarchive

import (
	"context"
	"io"
	"log"
	"sync"
	"time"

	"github.com/theaveasso/YAD/internal/metrics"
)

const uploadTimeout = time.Minute

// Uploader sends this node's snapshots to the archive on its own goroutine.
// A snapshot offered while another waits replaces it: only the newest matters.
type Uploader struct {
	archive *Archive
	nodeID  int
	wake    chan struct{}
	uploads *metrics.CounterVec

	mu            sync.Mutex
	pending       *Snapshot
	restoredIndex int
}

// NewUploader returns an uploader for nodeID's snapshots; call Run to start it.
func NewUploader(archive *Archive, nodeID int) *Uploader {
	return &Uploader{archive: archive, nodeID: nodeID, wake: make(chan struct{}, 1), uploads: metrics.NewCounterVec()}
}

// Offer queues a snapshot for upload without blocking.
func (uploader *Uploader) Offer(index, term int, data []byte) {
	uploader.mu.Lock()
	uploader.pending = &Snapshot{NodeID: uploader.nodeID, Index: index, Term: term, Data: data}
	uploader.mu.Unlock()
	select {
	case uploader.wake <- struct{}{}:
	default:
	}
}

// Run uploads offered snapshots until ctx is cancelled.
func (uploader *Uploader) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-uploader.wake:
		}
		uploader.mu.Lock()
		snapshot := uploader.pending
		uploader.pending = nil
		uploader.mu.Unlock()
		if snapshot != nil {
			uploader.upload(ctx, *snapshot)
		}
	}
}

func (uploader *Uploader) upload(ctx context.Context, snapshot Snapshot) {
	uploadCtx, cancel := context.WithTimeout(ctx, uploadTimeout)
	defer cancel()
	if err := uploader.archive.Upload(uploadCtx, snapshot); err != nil {
		log.Printf("node %d: snapshot %d upload failed (the next snapshot retries): %v", uploader.nodeID, snapshot.Index, err)
		uploader.uploads.Add(`outcome="error"`)
		return
	}
	uploader.uploads.Add(`outcome="ok"`)
}

// SetRestoredIndex records the index of the archived snapshot this node started from.
func (uploader *Uploader) SetRestoredIndex(index int) {
	uploader.mu.Lock()
	defer uploader.mu.Unlock()
	uploader.restoredIndex = index
}

// WritePrometheus writes the upload counter and the restored index.
func (uploader *Uploader) WritePrometheus(writer io.Writer) {
	uploader.mu.Lock()
	restoredIndex := uploader.restoredIndex
	uploader.mu.Unlock()
	uploader.uploads.WritePrometheus(writer, "yad_snapshot_uploads_total", "Snapshot uploads to the object store by outcome.")
	metrics.WriteGauge(writer, "yad_snapshot_restored_index", "Index of the archived snapshot this node restored at startup (0 = none).", float64(restoredIndex))
}

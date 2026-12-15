package lsm

import (
	"io"

	"github.com/theaveasso/YAD/internal/metrics"
)

// Stats is the engine's shape now and the work it has done since it opened.
type Stats struct {
	MemtableBytes int
	Tables        int
	TableBytes    int64
	Flushes       int
	Compactions   int
}

func (db *DB) Stats() Stats {
	db.mu.Lock()
	defer db.mu.Unlock()
	stats := Stats{MemtableBytes: db.memtable.SizeBytes(), Tables: len(db.tables), Flushes: db.flushes, Compactions: db.compactions}
	for _, table := range db.tables {
		if info, err := table.file.Stat(); err == nil {
			stats.TableBytes += info.Size()
		}
	}
	return stats
}

// WriteMetrics writes the engine's stats in the Prometheus text format, each sample labelled with labels.
func (db *DB) WriteMetrics(writer io.Writer, labels string) {
	stats := db.Stats()
	metrics.WriteLabelledGauge(writer, "yad_lsm_memtable_bytes", "Bytes in the memtable, not yet flushed to an SSTable.", labels, float64(stats.MemtableBytes))
	metrics.WriteLabelledGauge(writer, "yad_lsm_tables", "SSTables on disk.", labels, float64(stats.Tables))
	metrics.WriteLabelledGauge(writer, "yad_lsm_table_bytes", "Bytes of SSTables on disk.", labels, float64(stats.TableBytes))
	metrics.WriteCounterHeader(writer, "yad_lsm_flushes_total", "Memtables written out as SSTables since the store opened.")
	metrics.WriteSample(writer, "yad_lsm_flushes_total", labels, float64(stats.Flushes))
	metrics.WriteCounterHeader(writer, "yad_lsm_compactions_total", "Compactions that merged the SSTables into one since the store opened.")
	metrics.WriteSample(writer, "yad_lsm_compactions_total", labels, float64(stats.Compactions))
}

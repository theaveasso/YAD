package lsm

import (
	"bufio"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
)

// The write-ahead log (WAL) makes the memtable durable. Every write is
// appended here BEFORE it goes into the memtable, so after a crash the
// memtable can be rebuilt by replaying the log.
//
// Record layout (little-endian):
//
//	checksum u32 | kind u8 | keyLength u32 | valueLength u32 | key | value
//	└─ CRC-32 (IEEE) of everything after it in the record
//
// A crash can cut the last record short ("torn write"). The checksum is how
// replay tells a complete record from a half-written or corrupted one.

const walHeaderSize = 4 + 1 + 4 + 4

// WAL is an append-only log file.
type WAL struct {
	logFile   *os.File
	syncEvery bool // fsync after every Append
}

// OpenWAL opens path for appending, creating it if needed. If syncEvery is
// true, every Append is fsynced: slower, but an acknowledged write survives
// a power cut.
func OpenWAL(path string, syncEvery bool) (*WAL, error) {
	logFile, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return &WAL{logFile: logFile, syncEvery: syncEvery}, nil
}

// Append writes one record in a single write call.
func (w *WAL) Append(entry Entry) error {
	if _, err := w.logFile.Write(encodeWALRecord(entry)); err != nil {
		return err
	}
	if w.syncEvery {
		return w.logFile.Sync()
	}
	return nil
}

// Close syncs and closes the log.
func (w *WAL) Close() error {
	syncErr := w.logFile.Sync()
	closeErr := w.logFile.Close()
	return errors.Join(syncErr, closeErr)
}

func encodeWALRecord(entry Entry) []byte {
	record := make([]byte, walHeaderSize, walHeaderSize+len(entry.Key)+len(entry.Value))
	record[4] = byte(entry.Kind)
	binary.LittleEndian.PutUint32(record[5:9], uint32(len(entry.Key)))
	binary.LittleEndian.PutUint32(record[9:13], uint32(len(entry.Value)))
	record = append(record, entry.Key...)
	record = append(record, entry.Value...)
	binary.LittleEndian.PutUint32(record[0:4], crc32.ChecksumIEEE(record[4:]))
	return record
}

// ReplayWAL calls onEntry for every complete, valid record in path, in order.
// A missing file is not an error (nothing to replay).
//
// Torn-write rule: a truncated header, a truncated body, or a checksum
// mismatch ENDS replay and returns nil. Records before it were delivered.
//
// TODO(you) — Task 6, Step 3. Steps:
//  1. os.Open(path). If errors.Is(err, os.ErrNotExist) → return nil.
//  2. reader := bufio.NewReader(file); header := make([]byte, walHeaderSize)
//  3. Loop:
//     a. io.ReadFull(reader, header)
//     - io.EOF              → clean end, return nil
//     - io.ErrUnexpectedEOF → torn header, return nil
//     - other error         → return it
//     b. Decode checksum (header[0:4]), kind (header[4]),
//     keyLength (header[5:9]), valueLength (header[9:13]).
//     c. body := make([]byte, keyLength+valueLength); io.ReadFull(reader, body)
//     - io.EOF or io.ErrUnexpectedEOF → torn body, return nil
//     d. Recompute: crc32.Update(crc32.ChecksumIEEE(header[4:]), crc32.IEEETable, body)
//     mismatch → return nil
//     e. onEntry(Entry{Key: body[:keyLength], Value: body[keyLength:], Kind: Kind(kind)})
//     if it returns an error, return that error.
func ReplayWAL(path string, onEntry func(Entry) error) error {
	_ = bufio.NewReader // remove these three lines once you use them
	_ = io.ReadFull
	return errors.New("lsm: ReplayWAL TODO — your turn (Task 6, Step 3)")
}

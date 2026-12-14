package lsm

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
)

var errTornRecord = errors.New("lsm: torn WAL record")

const walHeaderSize = 4 + 1 + 4 + 4

type walFile interface {
	Write(data []byte) (int, error)
	Sync() error
	Close() error
}

type WAL struct {
	logFile   walFile
	syncEvery bool  // fsync after every Append
	failed    error // set by the first failed Append; the WAL refuses writes after it
}

func OpenWAL(path string, syncEvery bool) (*WAL, error) {
	logFile, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return &WAL{logFile: logFile, syncEvery: syncEvery}, nil
}

func (w *WAL) Append(entry Entry) error {
	if w.failed != nil {
		return fmt.Errorf("lsm: WAL unusable after earlier failure: %w", w.failed)
	}
	if _, err := w.logFile.Write(encodeWALRecord(entry)); err != nil {
		w.failed = err
		return err
	}
	if w.syncEvery {
		if err := w.logFile.Sync(); err != nil {
			w.failed = err
			return err
		}
	}
	return nil
}

// AppendBatch writes several entries and syncs once at the end.
func (w *WAL) AppendBatch(entries []Entry) error {
	if w.failed != nil {
		return fmt.Errorf("lsm: WAL unusable after earlier failure: %w", w.failed)
	}
	var records []byte
	for _, entry := range entries {
		records = append(records, encodeWALRecord(entry)...)
	}
	if _, err := w.logFile.Write(records); err != nil {
		w.failed = err
		return err
	}
	if w.syncEvery {
		if err := w.logFile.Sync(); err != nil {
			w.failed = err
			return err
		}
	}
	return nil
}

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

func ReplayWAL(path string, onEntry func(Entry) error) error {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}

	reader := bufio.NewReader(file)
	remaining := info.Size()
	for {
		entry, err := readWALRecord(reader, remaining)
		if errors.Is(err, io.EOF) || errors.Is(err, errTornRecord) {
			break
		}
		if err != nil {
			return err
		}
		remaining -= int64(walHeaderSize + len(entry.Key) + len(entry.Value))
		if err := onEntry(entry); err != nil {
			return err
		}
	}
	return nil
}

func readWALRecord(reader *bufio.Reader, remaining int64) (Entry, error) {
	header := make([]byte, walHeaderSize)
	if _, err := io.ReadFull(reader, header); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return Entry{}, errTornRecord
		}
		return Entry{}, err
	}

	storeChecksum := binary.LittleEndian.Uint32(header[0:4])
	kind := Kind(header[4])
	keyLength := binary.LittleEndian.Uint32(header[5:9])
	valueLength := binary.LittleEndian.Uint32(header[9:13])

	bodyLength := int64(keyLength) + int64(valueLength)
	if bodyLength > remaining-walHeaderSize {
		return Entry{}, errTornRecord
	}
	body := make([]byte, bodyLength)
	if _, err := io.ReadFull(reader, body); err != nil {
		return Entry{}, errTornRecord
	}

	computedChecksum := crc32.Update(crc32.ChecksumIEEE(header[4:]), crc32.IEEETable, body)
	if computedChecksum != storeChecksum {
		return Entry{}, errTornRecord
	}

	return Entry{Key: body[:keyLength], Value: body[keyLength:], Kind: kind}, nil
}

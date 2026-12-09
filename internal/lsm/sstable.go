package lsm

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
)

// An SSTable ("Sorted String Table") is an immutable file of entries sorted
// by key. The memtable is flushed into one; compaction merges several into one.
//
// File layout, version 1 (DDIA Ch 4: the format carries a version, so future
// code can still read old files, and old code refuses new ones safely):
//
//	┌─────────────┐
//	│ data        │ entry*   entry = kind u8 | keyLength uvarint | valueLength uvarint | key | value
//	├─────────────┤
//	│ index       │ every 16th entry (incl. the first): keyLength uvarint | key | dataOffset u64
//	├─────────────┤
//	│ bloom       │ Bloom.MarshalBinary()
//	├─────────────┤
//	│ footer (40) │ indexOffset u64 | indexLength u64 | bloomOffset u64 | bloomLength u64 |
//	│             │ version u16 | magic "YADSST"
//	└─────────────┘
//
// The index is "sparse": it doesn't list every key, only every 16th. To find
// a key, binary-search the index for the closest key <= target, jump to its
// offset, and scan forward at most 16 entries.

var (
	ErrBadMagic           = errors.New("sstable: bad magic (not a YAD SSTable)")
	ErrUnsupportedVersion = errors.New("sstable: unsupported version")
)

const (
	sstableVersion     uint16 = 1
	sstableMagic              = "YADSST"
	sstableFooterSize         = 8*4 + 2 + len(sstableMagic) // 40
	sstableIndexStride        = 16
)

type indexEntry struct {
	key    []byte
	offset uint64 // where this entry starts in the data section
}

// SSTable is an open, read-only table. Footer, index and bloom filter are
// kept in memory; data entries are read from disk on demand.
type SSTable struct {
	path       string
	file       *os.File
	dataLength int64 // the data section is [0, dataLength)
	index      []indexEntry
	bloom      *Bloom
}

// WriteSSTable writes every entry from iterator (already sorted, no duplicate
// keys) to a new table at path. It writes path+".tmp", fsyncs, then renames,
// so a crash never leaves a half-written table under the real name.
// Returns the number of entries written.
func WriteSSTable(path string, iterator Iterator, expectedKeys int) (int, error) {
	temporaryPath := path + ".tmp"
	file, err := os.Create(temporaryPath)
	if err != nil {
		return 0, err
	}
	written, writeErr := writeSSTableBody(file, iterator, expectedKeys)
	if writeErr == nil {
		writeErr = file.Sync()
	}
	closeErr := file.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		os.Remove(temporaryPath)
		return 0, err
	}
	if err := os.Rename(temporaryPath, path); err != nil {
		os.Remove(temporaryPath)
		return 0, err
	}
	return written, nil
}

func writeSSTableBody(file *os.File, iterator Iterator, expectedKeys int) (int, error) {
	writer := bufio.NewWriter(file)
	bloom := NewBloom(expectedKeys, 0.01)
	var index []indexEntry
	var offset uint64
	var previousKey []byte
	entryCount := 0

	for iterator.Next() {
		entry := iterator.Entry()
		if entryCount > 0 && bytes.Compare(entry.Key, previousKey) <= 0 {
			return 0, fmt.Errorf("sstable: keys out of order: %q after %q", entry.Key, previousKey)
		}
		if entryCount%sstableIndexStride == 0 {
			index = append(index, indexEntry{key: bytes.Clone(entry.Key), offset: offset})
		}
		bloom.Add(entry.Key)

		encoded := encodeDataEntry(entry)
		if _, err := writer.Write(encoded); err != nil {
			return 0, err
		}
		offset += uint64(len(encoded))
		previousKey = bytes.Clone(entry.Key)
		entryCount++
	}
	if err := iterator.Err(); err != nil {
		return 0, err
	}

	indexOffset := offset
	var indexBytes []byte
	for _, item := range index {
		indexBytes = binary.AppendUvarint(indexBytes, uint64(len(item.key)))
		indexBytes = append(indexBytes, item.key...)
		indexBytes = binary.LittleEndian.AppendUint64(indexBytes, item.offset)
	}
	bloomBytes := bloom.MarshalBinary()
	bloomOffset := indexOffset + uint64(len(indexBytes))

	footer := make([]byte, 0, sstableFooterSize)
	footer = binary.LittleEndian.AppendUint64(footer, indexOffset)
	footer = binary.LittleEndian.AppendUint64(footer, uint64(len(indexBytes)))
	footer = binary.LittleEndian.AppendUint64(footer, bloomOffset)
	footer = binary.LittleEndian.AppendUint64(footer, uint64(len(bloomBytes)))
	footer = binary.LittleEndian.AppendUint16(footer, sstableVersion)
	footer = append(footer, sstableMagic...)

	for _, section := range [][]byte{indexBytes, bloomBytes, footer} {
		if _, err := writer.Write(section); err != nil {
			return 0, err
		}
	}
	return entryCount, writer.Flush()
}

func encodeDataEntry(entry Entry) []byte {
	encoded := []byte{byte(entry.Kind)}
	encoded = binary.AppendUvarint(encoded, uint64(len(entry.Key)))
	encoded = binary.AppendUvarint(encoded, uint64(len(entry.Value)))
	encoded = append(encoded, entry.Key...)
	return append(encoded, entry.Value...)
}

// decodeDataEntry reads one data entry. Returns io.EOF at a clean end.
// Key and value are fresh slices.
func decodeDataEntry(reader *bufio.Reader) (Entry, error) {
	kind, err := reader.ReadByte()
	if err != nil {
		return Entry{}, err // io.EOF at the end of the data section
	}
	keyLength, err := binary.ReadUvarint(reader)
	if err != nil {
		return Entry{}, fmt.Errorf("sstable: corrupt entry: %w", err)
	}
	valueLength, err := binary.ReadUvarint(reader)
	if err != nil {
		return Entry{}, fmt.Errorf("sstable: corrupt entry: %w", err)
	}
	body := make([]byte, keyLength+valueLength)
	if _, err := io.ReadFull(reader, body); err != nil {
		return Entry{}, fmt.Errorf("sstable: corrupt entry: %w", err)
	}
	return Entry{Kind: Kind(kind), Key: body[:keyLength], Value: body[keyLength:]}, nil
}

// OpenSSTable opens a table and loads its footer, index and bloom filter.
func OpenSSTable(path string) (*SSTable, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	table, err := loadSSTable(path, file)
	if err != nil {
		file.Close()
		return nil, err
	}
	return table, nil
}

func loadSSTable(path string, file *os.File) (*SSTable, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() < int64(sstableFooterSize) {
		return nil, ErrBadMagic
	}
	footer := make([]byte, sstableFooterSize)
	if _, err := file.ReadAt(footer, info.Size()-int64(sstableFooterSize)); err != nil {
		return nil, err
	}
	if string(footer[34:]) != sstableMagic {
		return nil, ErrBadMagic
	}
	if version := binary.LittleEndian.Uint16(footer[32:34]); version != sstableVersion {
		return nil, fmt.Errorf("%w: %d (this build reads %d)", ErrUnsupportedVersion, version, sstableVersion)
	}
	indexOffset := binary.LittleEndian.Uint64(footer[0:8])
	indexLength := binary.LittleEndian.Uint64(footer[8:16])
	bloomOffset := binary.LittleEndian.Uint64(footer[16:24])
	bloomLength := binary.LittleEndian.Uint64(footer[24:32])

	indexBytes := make([]byte, indexLength)
	if _, err := file.ReadAt(indexBytes, int64(indexOffset)); err != nil {
		return nil, fmt.Errorf("sstable: read index: %w", err)
	}
	index, err := decodeIndex(indexBytes)
	if err != nil {
		return nil, err
	}

	bloomBytes := make([]byte, bloomLength)
	if _, err := file.ReadAt(bloomBytes, int64(bloomOffset)); err != nil {
		return nil, fmt.Errorf("sstable: read bloom: %w", err)
	}
	bloom, err := UnmarshalBloom(bloomBytes)
	if err != nil {
		return nil, err
	}

	return &SSTable{path: path, file: file, dataLength: int64(indexOffset), index: index, bloom: bloom}, nil
}

func decodeIndex(indexBytes []byte) ([]indexEntry, error) {
	var index []indexEntry
	for len(indexBytes) > 0 {
		keyLength, read := binary.Uvarint(indexBytes)
		if read <= 0 || uint64(len(indexBytes)-read) < keyLength+8 {
			return nil, errors.New("sstable: corrupt index")
		}
		indexBytes = indexBytes[read:]
		key := bytes.Clone(indexBytes[:keyLength])
		offset := binary.LittleEndian.Uint64(indexBytes[keyLength : keyLength+8])
		index = append(index, indexEntry{key: key, offset: offset})
		indexBytes = indexBytes[keyLength+8:]
	}
	return index, nil
}

// readerAt returns a buffered reader over the data section starting at offset.
func (t *SSTable) readerAt(offset int64) *bufio.Reader {
	return bufio.NewReader(io.NewSectionReader(t.file, offset, t.dataLength-offset))
}

// Get looks up key. Tombstones are returned with ok = true (Kind = KindDelete).
//
// TODO(you) — Task 8, Step 3:
//  1. Bloom: if !t.bloom.MayContain(key) → return Entry{}, false, nil.
//  2. Binary search: sort.Search(len(t.index), func(i int) bool { ... })
//     finds the FIRST index entry whose key is > target. The block that
//     could hold the key starts one before that. If that's -1 (target is
//     before the first key, or the table is empty) → not found.
//  3. reader := t.readerAt(int64(t.index[block].offset))
//  4. Decode up to sstableIndexStride entries with decodeDataEntry(reader):
//     - io.EOF      → not found (ran off the end of the data)
//     - other error → return it
//     - key equal   → return entry, true, nil
//     - key greater → not found (sorted, so it can't be further on)
func (t *SSTable) Get(key []byte) (Entry, bool, error) {
	_ = sort.Search // remove once you use sort.Search
	return Entry{}, false, errors.New("sstable: Get TODO — your turn (Task 8, Step 3)")
}

// Iter walks every entry in key order.
func (t *SSTable) Iter() Iterator {
	return &sstableIterator{reader: t.readerAt(0)}
}

// Close closes the underlying file.
func (t *SSTable) Close() error { return t.file.Close() }

type sstableIterator struct {
	reader  *bufio.Reader
	current Entry
	err     error
}

func (iterator *sstableIterator) Next() bool {
	if iterator.err != nil {
		return false
	}
	entry, err := decodeDataEntry(iterator.reader)
	if err != nil {
		if !errors.Is(err, io.EOF) {
			iterator.err = err
		}
		return false
	}
	iterator.current = entry
	return true
}

func (iterator *sstableIterator) Entry() Entry { return iterator.current }
func (iterator *sstableIterator) Err() error   { return iterator.err }
func (iterator *sstableIterator) Close() error { return nil }

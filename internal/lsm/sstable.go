package lsm

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
)

var (
	ErrBadMagic           = errors.New("sstable: bad magic (not a YAD SSTable)")
	ErrUnsupportedVersion = errors.New("sstable: unsupported version")
	ErrCorruptTable       = errors.New("sstable: corrupt table")
)

const (
	sstableVersion       uint16 = 2
	sstableMagic                = "YADSST"
	sstableFooterSize           = 8*4 + 2 + len(sstableMagic) // 40, the same in every version
	sstableChecksumsSize        = 4 + 4                       // version 2: CRC32 of the index and of the bloom filter, just before the footer
	sstableIndexStride          = 16
)

type indexEntry struct {
	key    []byte
	offset uint64 // where this entry starts in the data section
}

type SSTable struct {
	path       string
	file       *os.File
	version    uint16
	dataLength int64
	index      []indexEntry
	bloom      *Bloom
}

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
	return written, syncDirectory(filepath.Dir(path))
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

		encoded := binary.LittleEndian.AppendUint32(nil, crc32.ChecksumIEEE(encodeDataEntry(entry)))
		encoded = append(encoded, encodeDataEntry(entry)...)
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

	footer := make([]byte, 0, sstableChecksumsSize+sstableFooterSize)
	footer = binary.LittleEndian.AppendUint32(footer, crc32.ChecksumIEEE(indexBytes))
	footer = binary.LittleEndian.AppendUint32(footer, crc32.ChecksumIEEE(bloomBytes))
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

type entryReader interface {
	io.Reader
	io.ByteReader
}

type checksummingReader struct {
	reader *bufio.Reader
	crc    uint32
	single [1]byte
	stored [4]byte
}

func (summed *checksummingReader) ReadByte() (byte, error) {
	read, err := summed.reader.ReadByte()
	if err == nil {
		summed.single[0] = read
		summed.crc = crc32.Update(summed.crc, crc32.IEEETable, summed.single[:])
	}
	return read, err
}

func (summed *checksummingReader) Read(buffer []byte) (int, error) {
	count, err := summed.reader.Read(buffer)
	summed.crc = crc32.Update(summed.crc, crc32.IEEETable, buffer[:count])
	return count, err
}

// decodeCheckedEntry reads a version 2 entry: a CRC32 of the entry, then the entry as version 1 wrote it.
func decodeCheckedEntry(summed *checksummingReader, limit int64) (Entry, error) {
	if _, err := io.ReadFull(summed.reader, summed.stored[:]); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return Entry{}, fmt.Errorf("%w: an entry checksum is cut short", ErrCorruptTable)
		}
		return Entry{}, err
	}
	summed.crc = 0
	entry, err := decodeDataEntry(summed, limit)
	if errors.Is(err, io.EOF) {
		return Entry{}, fmt.Errorf("%w: an entry ends after its checksum", ErrCorruptTable)
	}
	if err != nil {
		return Entry{}, err
	}
	if summed.crc != binary.LittleEndian.Uint32(summed.stored[:]) {
		return Entry{}, fmt.Errorf("%w: entry %q does not match its checksum", ErrCorruptTable, entry.Key)
	}
	return entry, nil
}

func decodeDataEntry(reader entryReader, limit int64) (Entry, error) {
	kind, err := reader.ReadByte()
	if err != nil {
		return Entry{}, err
	}
	keyLength, err := binary.ReadUvarint(reader)
	if err != nil {
		return Entry{}, fmt.Errorf("sstable: corrupt entry: %w", err)
	}
	valueLength, err := binary.ReadUvarint(reader)
	if err != nil {
		return Entry{}, fmt.Errorf("sstable: corrupt entry: %w", err)
	}
	if keyLength > uint64(limit) || valueLength > uint64(limit)-keyLength {
		return Entry{}, fmt.Errorf("%w: an entry claims %d+%d bytes in a %d-byte data section", ErrCorruptTable, keyLength, valueLength, limit)
	}
	body := make([]byte, keyLength+valueLength)
	if _, err := io.ReadFull(reader, body); err != nil {
		return Entry{}, fmt.Errorf("sstable: corrupt entry: %w", err)
	}
	return Entry{Kind: Kind(kind), Key: body[:keyLength], Value: body[keyLength:]}, nil
}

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
	version := binary.LittleEndian.Uint16(footer[32:34])
	if version < 1 || version > sstableVersion {
		return nil, fmt.Errorf("%w: %d (this build reads 1 to %d)", ErrUnsupportedVersion, version, sstableVersion)
	}
	trailerSize := int64(sstableFooterSize)
	var indexCRC, bloomCRC uint32
	if version >= 2 {
		trailerSize += sstableChecksumsSize
		if info.Size() < trailerSize {
			return nil, fmt.Errorf("%w: too short for a version %d footer", ErrCorruptTable, version)
		}
		checksums := make([]byte, sstableChecksumsSize)
		if _, err := file.ReadAt(checksums, info.Size()-trailerSize); err != nil {
			return nil, err
		}
		indexCRC, bloomCRC = binary.LittleEndian.Uint32(checksums[0:4]), binary.LittleEndian.Uint32(checksums[4:8])
	}
	indexOffset := binary.LittleEndian.Uint64(footer[0:8])
	indexLength := binary.LittleEndian.Uint64(footer[8:16])
	bloomOffset := binary.LittleEndian.Uint64(footer[16:24])
	bloomLength := binary.LittleEndian.Uint64(footer[24:32])
	bodyEnd := uint64(info.Size() - trailerSize)
	if indexOffset > bodyEnd || indexLength > bodyEnd-indexOffset || bloomOffset != indexOffset+indexLength || bloomLength != bodyEnd-bloomOffset {
		return nil, fmt.Errorf("%w: the footer's sections do not tile the %d-byte file", ErrCorruptTable, info.Size())
	}

	indexBytes := make([]byte, indexLength)
	if _, err := file.ReadAt(indexBytes, int64(indexOffset)); err != nil {
		return nil, fmt.Errorf("sstable: read index: %w", err)
	}
	if version >= 2 && crc32.ChecksumIEEE(indexBytes) != indexCRC {
		return nil, fmt.Errorf("%w: the index does not match its checksum", ErrCorruptTable)
	}
	index, err := decodeIndex(indexBytes)
	if err != nil {
		return nil, err
	}

	bloomBytes := make([]byte, bloomLength)
	if _, err := file.ReadAt(bloomBytes, int64(bloomOffset)); err != nil {
		return nil, fmt.Errorf("sstable: read bloom: %w", err)
	}
	if version >= 2 && crc32.ChecksumIEEE(bloomBytes) != bloomCRC {
		return nil, fmt.Errorf("%w: the bloom filter does not match its checksum", ErrCorruptTable)
	}
	bloom, err := UnmarshalBloom(bloomBytes)
	if err != nil {
		return nil, err
	}

	return &SSTable{path: path, file: file, version: version, dataLength: int64(indexOffset), index: index, bloom: bloom}, nil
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

func (t *SSTable) decodeEntry(source *checksummingReader) (Entry, error) {
	if t.version >= 2 {
		return decodeCheckedEntry(source, t.dataLength)
	}
	return decodeDataEntry(source.reader, t.dataLength)
}

func (t *SSTable) readerAt(offset int64) *checksummingReader {
	return &checksummingReader{reader: bufio.NewReader(io.NewSectionReader(t.file, offset, t.dataLength-offset))}
}

func (t *SSTable) Get(key []byte) (Entry, bool, error) {
	if !t.bloom.MayContain(key) {
		return Entry{}, false, nil
	}

	firstGreater := sort.Search(len(t.index), func(position int) bool {
		return bytes.Compare(t.index[position].key, key) > 0
	})
	block := firstGreater - 1
	if block < 0 {
		return Entry{}, false, nil
	}

	reader := t.readerAt(int64(t.index[block].offset))
	for range sstableIndexStride {
		entry, err := t.decodeEntry(reader)
		if errors.Is(err, io.EOF) {
			return Entry{}, false, nil
		}
		if err != nil {
			return Entry{}, false, err
		}

		comparision := bytes.Compare(entry.Key, key)
		if comparision == 0 {
			return entry, true, nil
		}
		if comparision > 0 {
			return Entry{}, false, nil
		}
	}
	return Entry{}, false, nil
}

func (t *SSTable) Iter() Iterator {
	return &sstableIterator{table: t, reader: t.readerAt(0)}
}

// Seek returns an iterator that starts at the first entry with a key >= key.
func (t *SSTable) Seek(key []byte) Iterator {
	firstGreater := sort.Search(len(t.index), func(position int) bool {
		return bytes.Compare(t.index[position].key, key) > 0
	})
	block := max(firstGreater-1, 0)
	if len(t.index) == 0 {
		return t.Iter()
	}
	return &sstableIterator{table: t, reader: t.readerAt(int64(t.index[block].offset)), skipBelow: key}
}

func (t *SSTable) maxEntries() int { return len(t.index) * sstableIndexStride }

func (t *SSTable) Close() error { return t.file.Close() }

type sstableIterator struct {
	table     *SSTable
	reader    *checksummingReader
	current   Entry
	err       error
	skipBelow []byte
}

func (iterator *sstableIterator) Next() bool {
	for iterator.err == nil {
		entry, err := iterator.table.decodeEntry(iterator.reader)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				iterator.err = err
			}
			return false
		}
		if iterator.skipBelow != nil && bytes.Compare(entry.Key, iterator.skipBelow) < 0 {
			continue
		}
		iterator.skipBelow = nil
		iterator.current = entry
		return true
	}
	return false
}

func (iterator *sstableIterator) Entry() Entry { return iterator.current }
func (iterator *sstableIterator) Err() error   { return iterator.err }
func (iterator *sstableIterator) Close() error { return nil }

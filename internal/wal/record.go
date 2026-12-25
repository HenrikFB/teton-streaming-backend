package wal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
)

// On-disk record, little-endian:
//
//	length u32 | crc32c u32 | offset u64 | received_at i64 | version u8 | kind u8 | payload
//
// length counts the bytes after the crc field. The CRC covers the same bytes,
// so a damaged offset, version, or kind is caught as well as a damaged payload.
const (
	prefixSize    = 8
	headerSize    = prefixSize + 8 + 8 + 1 + 1
	recordVersion = 1
	// maxRecordSize bounds a record, so a corrupt length never makes a reader
	// allocate or skip an arbitrary amount.
	maxRecordSize = 1 << 20
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

var (
	// errTruncated means the bytes end inside a record.
	errTruncated = errors.New("wal: truncated record")
	// errCorrupt means the bytes are not a valid record.
	errCorrupt = errors.New("wal: corrupt record")
)

// frame is one record before its payload is interpreted.
type frame struct {
	Offset     int64
	ReceivedAt int64
	Kind       uint8
	Payload    []byte
}

func frameSize(payloadLen int) int {
	return headerSize + payloadLen
}

// appendFrame appends the encoding of f to dst.
func appendFrame(dst []byte, f frame) []byte {
	start := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(frameSize(len(f.Payload))-prefixSize))
	dst = binary.LittleEndian.AppendUint32(dst, 0)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(f.Offset))
	dst = binary.LittleEndian.AppendUint64(dst, uint64(f.ReceivedAt))
	dst = append(dst, recordVersion, f.Kind)
	dst = append(dst, f.Payload...)
	crc := crc32.Checksum(dst[start+prefixSize:], castagnoli)
	binary.LittleEndian.PutUint32(dst[start+4:], crc)
	return dst
}

// recordLength reads the length field from a prefix and returns the full
// record size. It rejects lengths no valid record can have.
func recordLength(prefix []byte) (int, error) {
	n := int(binary.LittleEndian.Uint32(prefix))
	if n < headerSize-prefixSize || n > maxRecordSize-prefixSize {
		return 0, errCorrupt
	}
	return prefixSize + n, nil
}

// decodeFrame decodes the record at the start of b and returns its size.
// The payload aliases b.
func decodeFrame(b []byte) (frame, int, error) {
	if len(b) < prefixSize {
		return frame{}, 0, errTruncated
	}
	size, err := recordLength(b)
	if err != nil {
		return frame{}, 0, err
	}
	if len(b) < size {
		return frame{}, 0, errTruncated
	}
	body := b[prefixSize:size]
	if crc32.Checksum(body, castagnoli) != binary.LittleEndian.Uint32(b[4:]) {
		return frame{}, 0, errCorrupt
	}
	if body[16] != recordVersion {
		return frame{}, 0, errCorrupt
	}
	return frame{
		Offset:     int64(binary.LittleEndian.Uint64(body)),
		ReceivedAt: int64(binary.LittleEndian.Uint64(body[8:])),
		Kind:       body[17],
		Payload:    body[18:],
	}, size, nil
}

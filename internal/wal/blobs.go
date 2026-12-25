package wal

import "fmt"

// kindBlob marks a record of a Blobs log. Like the event kinds it is part of
// the file format.
const kindBlob uint8 = 17

// Blobs is a log of opaque payloads with the framing, recovery, and group
// commit of the event log. Packages that keep their own append-only state,
// such as the alarm log, build on it.
type Blobs struct {
	s *store
}

// Blob is one payload read back with its offset in the log.
type Blob struct {
	Offset  int64
	Payload []byte
}

// OpenBlobs recovers the log in dir, creating it if needed, and starts its
// writer. Only one process can have dir open at a time.
func OpenBlobs(dir string, opts Options) (*Blobs, Recovery, error) {
	s, rec, err := openStore(dir, opts)
	if err != nil {
		return nil, Recovery{}, err
	}
	return &Blobs{s: s}, rec, nil
}

// Append stores payloads as one group commit and returns the first offset.
// On error none of them are visible.
func (b *Blobs) Append(payloads [][]byte) (int64, error) {
	entries := make([]entry, len(payloads))
	for i, p := range payloads {
		entries[i] = entry{kind: kindBlob, payload: p}
	}
	return b.s.append(entries)
}

// ReadFrom returns the payloads committed when it is called, from offset on.
func (b *Blobs) ReadFrom(offset int64) *BlobIter {
	return &BlobIter{raw: b.s.readFrom(offset)}
}

// Close flushes and closes the log.
func (b *Blobs) Close() error {
	return b.s.close()
}

// BlobIter walks payloads in offset order.
type BlobIter struct {
	raw *rawIter
	err error
}

// Next returns false at the end or on an error; Err tells them apart. The
// payload is a copy the caller may keep.
func (it *BlobIter) Next() (Blob, bool) {
	if it.err != nil {
		return Blob{}, false
	}
	f, ok := it.raw.next()
	if !ok {
		return Blob{}, false
	}
	if f.Kind != kindBlob {
		it.err = fmt.Errorf("wal: record kind %d in a blob log", f.Kind)
		it.raw.release()
		return Blob{}, false
	}
	return Blob{Offset: f.Offset, Payload: append([]byte(nil), f.Payload...)}, true
}

func (it *BlobIter) Err() error {
	if it.err != nil {
		return it.err
	}
	return it.raw.err
}

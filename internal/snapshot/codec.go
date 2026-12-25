package snapshot

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Encoder appends values to a payload. Aggregates use it to write their state.
type Encoder struct {
	buf []byte
}

// Bytes returns the payload written so far.
func (e *Encoder) Bytes() []byte { return e.buf }

func (e *Encoder) Uvarint(v uint64) { e.buf = binary.AppendUvarint(e.buf, v) }

func (e *Encoder) Varint(v int64) { e.buf = binary.AppendVarint(e.buf, v) }

func (e *Encoder) Uint64(v uint64) { e.buf = binary.LittleEndian.AppendUint64(e.buf, v) }

func (e *Encoder) String(s string) {
	e.Uvarint(uint64(len(s)))
	e.buf = append(e.buf, s...)
}

func (e *Encoder) Bool(b bool) {
	if b {
		e.buf = append(e.buf, 1)
	} else {
		e.buf = append(e.buf, 0)
	}
}

var errShort = errors.New("snapshot: payload ends early")

// Decoder reads what an Encoder wrote. After the first error every read
// returns a zero value, and Err reports that error.
type Decoder struct {
	b   []byte
	err error
}

// NewDecoder reads payload.
func NewDecoder(payload []byte) *Decoder { return &Decoder{b: payload} }

// Err returns the first error, or an error when bytes are left over.
func (d *Decoder) Err() error {
	if d.err == nil && len(d.b) > 0 {
		return fmt.Errorf("snapshot: %d bytes left over", len(d.b))
	}
	return d.err
}

func (d *Decoder) fail(err error) {
	if d.err == nil {
		d.err = err
	}
	d.b = nil
}

func (d *Decoder) Uvarint() uint64 {
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.fail(errShort)
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *Decoder) Varint() int64 {
	v, n := binary.Varint(d.b)
	if n <= 0 {
		d.fail(errShort)
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *Decoder) Uint64() uint64 {
	if len(d.b) < 8 {
		d.fail(errShort)
		return 0
	}
	v := binary.LittleEndian.Uint64(d.b)
	d.b = d.b[8:]
	return v
}

func (d *Decoder) String() string {
	n := d.Uvarint()
	if n > uint64(len(d.b)) {
		d.fail(errShort)
		return ""
	}
	s := string(d.b[:n])
	d.b = d.b[n:]
	return s
}

func (d *Decoder) Bool() bool {
	if len(d.b) < 1 {
		d.fail(errShort)
		return false
	}
	v := d.b[0]
	d.b = d.b[1:]
	if v > 1 {
		d.fail(fmt.Errorf("snapshot: bool byte %d", v))
	}
	return v == 1
}

// Count reads a length for items of at least minSize bytes each and fails
// when the rest of the payload cannot hold that many, so a bad count never
// makes the caller allocate a huge slice.
func (d *Decoder) Count(minSize int) int {
	n := d.Uvarint()
	if n > uint64(len(d.b)/max(minSize, 1)) {
		d.fail(fmt.Errorf("snapshot: count %d does not fit in %d bytes", n, len(d.b)))
		return 0
	}
	return int(n)
}

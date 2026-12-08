// ///////////////////////////////////////////////////////////////////////////
//
// # ACE - Active Consistency Engine
//
// Copyright (C) 2023 - 2026, pgEdge (https://www.pgedge.com/)
//
// This software is released under the PostgreSQL License:
// https://opensource.org/license/postgresql
//
// ///////////////////////////////////////////////////////////////////////////

package cdc

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/pgedge/ace/db/queries"
)

// spoolMagic is the first bytes of a spool file. A spool file is read and
// written only by ACE. After the magic come frames: the length of the body
// and the CRC-32C of the body, as big-endian uint32 values, and the body.
// The first frame is the header. Each next frame is a change or a mark of
// all leaves.
//
// The body of the header is the kind 'H', the slot, the name of the node,
// the system identifier of its server as a big-endian uint64, the schema
// and the table, the OID of the tree table as a big-endian uint32, and the
// 16 bytes of the generation of the file. The body of a change is the kind
// 'I', 'U' or 'D', the number of key columns, and the text of each key
// column. The body of a mark of all leaves is the kind 'M'. Any other number
// is an unsigned varint, and a text is its length and its bytes, so a key
// keeps its bytes whatever its encoding.
//
// A file can stay on disk after ACE stops and be read by a later release,
// so a change of this format needs a new magic.
const spoolMagic = "ACESPL01"

// maxSpoolFrame is the largest body of a frame that a reader accepts.
const maxSpoolFrame = 64 << 20

// maxSpoolKeyColumns is the largest number of key columns that a reader
// accepts. A key cannot have more columns than a table, and PostgreSQL
// allows at most 1600 columns in a table.
const maxSpoolKeyColumns = 1600

// The kinds of frame bodies: the first byte of a body. The files keep
// these values, so they must not change.
const (
	kindHeader  = 'H'
	kindInsert  = 'I'
	kindUpdate  = 'U'
	kindDelete  = 'D'
	kindMarkAll = 'M'
)

// spoolCRC is the table of CRC-32C, the checksum of a frame body.
var spoolCRC = crc32.MakeTable(crc32.Castagnoli)

// errTornFrame means that the file ends inside a frame: a crash stopped the
// write of the frame, or a damaged length points past the end of the file.
var errTornFrame = errors.New("incomplete frame")

// errBadFrame means that a frame is complete but its length or its CRC is
// wrong.
var errBadFrame = errors.New("damaged frame")

// spoolGen is a random value that tells one spool file from every other
// file of the same tree: a file and the mark of the same generation belong
// together.
type spoolGen [16]byte

// spoolHeader is the header of a spool file.
type spoolHeader struct {
	source spoolSource
	schema string
	table  string
	oid    uint32
	gen    spoolGen
}

// spoolEntry is a frame after the header: a mark of all leaves or a change.
type spoolEntry struct {
	markAll bool
	change  queries.MtreeKeyChange
}

// appendFrame appends a frame with body to buf.
func appendFrame(buf, body []byte) []byte {
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(body)))
	buf = binary.BigEndian.AppendUint32(buf, crc32.Checksum(body, spoolCRC))
	return append(buf, body...)
}

// appendText appends the length and the bytes of s to buf.
func appendText(buf []byte, s string) []byte {
	buf = binary.AppendUvarint(buf, uint64(len(s)))
	return append(buf, s...)
}

// appendHeader appends the frame of h to buf.
func appendHeader(buf []byte, h spoolHeader) []byte {
	body := []byte{kindHeader}
	body = appendText(body, h.source.slot)
	body = appendText(body, h.source.node)
	body = binary.BigEndian.AppendUint64(body, h.source.system)
	body = appendText(body, h.schema)
	body = appendText(body, h.table)
	body = binary.BigEndian.AppendUint32(body, h.oid)
	body = append(body, h.gen[:]...)
	return appendFrame(buf, body)
}

// appendMarkAll appends the frame of a mark of all leaves to buf.
func appendMarkAll(buf []byte) []byte {
	return appendFrame(buf, []byte{kindMarkAll})
}

// appendChange appends the frame of ch to buf.
func appendChange(buf []byte, ch queries.MtreeKeyChange) ([]byte, error) {
	var kind byte
	switch ch.Op {
	case queries.MtreeOpInsert:
		kind = kindInsert
	case queries.MtreeOpUpdate:
		kind = kindUpdate
	case queries.MtreeOpDelete:
		kind = kindDelete
	default:
		return nil, fmt.Errorf("unknown operation %q", ch.Op)
	}
	body := []byte{kind}
	body = binary.AppendUvarint(body, uint64(len(ch.Key)))
	for _, text := range ch.Key {
		body = appendText(body, text)
	}
	return appendFrame(buf, body), nil
}

// spoolReader reads the frames of a spool file.
type spoolReader struct {
	r *bufio.Reader
	// end is the position after the last complete frame read.
	end int64
	buf []byte
}

// readError returns errTornFrame for an error of io.ReadFull that means
// the end of the file, and err itself for any other error.
func readError(err error) error {
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return errTornFrame
	}
	return err
}

// newSpoolReader checks the magic of a spool file and returns a reader of
// its frames. A file shorter than the magic gives errTornFrame, and a file
// with another magic gives errBadFrame.
func newSpoolReader(r io.Reader) (*spoolReader, error) {
	br := bufio.NewReaderSize(r, 64<<10)
	magic := make([]byte, len(spoolMagic))
	if _, err := io.ReadFull(br, magic); err != nil {
		return nil, readError(err)
	}
	if string(magic) != spoolMagic {
		return nil, fmt.Errorf("%w: not a spool file", errBadFrame)
	}
	return &spoolReader{r: br, end: int64(len(spoolMagic))}, nil
}

// next returns the body of the next frame. The body is valid until the next
// call. At the end of the file it returns io.EOF, errTornFrame for a frame
// that the end of the file cuts, and errBadFrame for a complete frame with
// a wrong length or CRC. An error of the read itself is returned as it is.
func (rd *spoolReader) next() ([]byte, error) {
	var head [8]byte
	n, err := io.ReadFull(rd.r, head[:])
	if n == 0 && err == io.EOF {
		return nil, io.EOF
	}
	if err != nil {
		return nil, readError(err)
	}
	// A body has at least its kind, so a length of zero is wrong. A tail of
	// zeros, which a file system can leave after a crash, gives it.
	size := binary.BigEndian.Uint32(head[:4])
	if size == 0 || size > maxSpoolFrame {
		return nil, errBadFrame
	}
	if cap(rd.buf) < int(size) {
		rd.buf = make([]byte, size)
	}
	body := rd.buf[:size]
	if _, err := io.ReadFull(rd.r, body); err != nil {
		return nil, readError(err)
	}
	if crc32.Checksum(body, spoolCRC) != binary.BigEndian.Uint32(head[4:]) {
		return nil, errBadFrame
	}
	rd.end += int64(len(head)) + int64(size)
	return body, nil
}

// bodyReader reads the fields of a frame body. After the first error, each
// next read returns a zero value, and done returns that error.
type bodyReader struct {
	b   []byte
	err error
}

// uvarint reads an unsigned varint.
func (br *bodyReader) uvarint() uint64 {
	if br.err != nil {
		return 0
	}
	v, n := binary.Uvarint(br.b)
	if n <= 0 {
		br.err = errors.New("bad number")
		return 0
	}
	br.b = br.b[n:]
	return v
}

// text reads a length and that number of bytes.
func (br *bodyReader) text() string {
	n := br.uvarint()
	if br.err != nil {
		return ""
	}
	if n > uint64(len(br.b)) {
		br.err = errors.New("bad text")
		return ""
	}
	s := string(br.b[:n])
	br.b = br.b[n:]
	return s
}

// uint32 reads a big-endian uint32.
func (br *bodyReader) uint32() uint32 {
	if br.err != nil {
		return 0
	}
	if len(br.b) < 4 {
		br.err = errors.New("bad uint32")
		return 0
	}
	v := binary.BigEndian.Uint32(br.b)
	br.b = br.b[4:]
	return v
}

// uint64 reads a big-endian uint64.
func (br *bodyReader) uint64() uint64 {
	if br.err != nil {
		return 0
	}
	if len(br.b) < 8 {
		br.err = errors.New("bad uint64")
		return 0
	}
	v := binary.BigEndian.Uint64(br.b)
	br.b = br.b[8:]
	return v
}

// done returns the error of the body, also for bytes left after its fields.
func (br *bodyReader) done() error {
	if br.err == nil && len(br.b) > 0 {
		br.err = errors.New("extra bytes")
	}
	return br.err
}

// decodeHeader decodes the body of a header frame.
func decodeHeader(body []byte) (spoolHeader, error) {
	if len(body) == 0 || body[0] != kindHeader {
		return spoolHeader{}, errors.New("no header")
	}
	br := &bodyReader{b: body[1:]}
	var h spoolHeader
	h.source.slot = br.text()
	h.source.node = br.text()
	h.source.system = br.uint64()
	h.schema = br.text()
	h.table = br.text()
	h.oid = br.uint32()
	binary.BigEndian.PutUint64(h.gen[:8], br.uint64())
	binary.BigEndian.PutUint64(h.gen[8:], br.uint64())
	if err := br.done(); err != nil {
		return spoolHeader{}, fmt.Errorf("bad header: %w", err)
	}
	return h, nil
}

// decodeEntry decodes the body of a frame after the header.
func decodeEntry(body []byte) (spoolEntry, error) {
	if len(body) == 0 {
		return spoolEntry{}, errors.New("empty frame")
	}
	var op string
	switch body[0] {
	case kindMarkAll:
		if len(body) != 1 {
			return spoolEntry{}, errors.New("bad mark")
		}
		return spoolEntry{markAll: true}, nil
	case kindInsert:
		op = queries.MtreeOpInsert
	case kindUpdate:
		op = queries.MtreeOpUpdate
	case kindDelete:
		op = queries.MtreeOpDelete
	default:
		return spoolEntry{}, fmt.Errorf("unknown kind %q", body[0])
	}
	br := &bodyReader{b: body[1:]}
	n := br.uvarint()
	if br.err != nil {
		return spoolEntry{}, fmt.Errorf("bad change: %w", br.err)
	}
	// Each key column takes at least one byte, so a count larger than the
	// rest of the body is corrupt. A count above the column limit of
	// PostgreSQL is corrupt too. Both checks come before the allocation, so
	// that a corrupt count cannot cause a large one.
	if n > uint64(len(br.b)) || n > maxSpoolKeyColumns {
		return spoolEntry{}, errors.New("bad change: bad number of key columns")
	}
	key := make([]string, 0, n)
	for i := uint64(0); i < n && br.err == nil; i++ {
		key = append(key, br.text())
	}
	if err := br.done(); err != nil {
		return spoolEntry{}, fmt.Errorf("bad change: %w", err)
	}
	return spoolEntry{change: queries.MtreeKeyChange{Op: op, Key: key}}, nil
}

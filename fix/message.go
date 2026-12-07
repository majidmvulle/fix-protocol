// Package fix implements the FIX "tag=value" wire format: building, encoding,
// framing and parsing messages. It knows nothing about sessions.
package fix

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Field is one tag=value pair.
type Field struct {
	Tag   int
	Value string
}

// Message is a FIX message. Order matters in FIX, so fields are kept in a
// slice rather than a map. BeginString (8), BodyLength (9) and CheckSum (10)
// are not stored: they are computed by Encode and verified by Parse.
type Message struct {
	MsgType string  // tag 35
	Fields  []Field // every field after 35, in wire order
}

// New creates a message of the given MsgType.
func New(msgType string) *Message { return &Message{MsgType: msgType} }

// Set replaces a field's value, or appends the field if absent.
func (m *Message) Set(tag int, value string) *Message {
	for i := range m.Fields {
		if m.Fields[i].Tag == tag {
			m.Fields[i].Value = value
			return m
		}
	}
	m.Fields = append(m.Fields, Field{tag, value})
	return m
}

// SetInt is Set for integer values.
func (m *Message) SetInt(tag, value int) *Message { return m.Set(tag, strconv.Itoa(value)) }

// Get returns a field's value and whether it is present.
func (m *Message) Get(tag int) (string, bool) {
	for _, f := range m.Fields {
		if f.Tag == tag {
			return f.Value, true
		}
	}
	return "", false
}

// GetString returns a field's value or "".
func (m *Message) GetString(tag int) string { v, _ := m.Get(tag); return v }

// GetInt parses an integer field.
func (m *Message) GetInt(tag int) (int, error) {
	v, ok := m.Get(tag)
	if !ok {
		return 0, fmt.Errorf("missing tag %d", tag)
	}
	return strconv.Atoi(v)
}

// Clone returns a deep copy.
func (m *Message) Clone() *Message {
	c := &Message{MsgType: m.MsgType, Fields: make([]Field, len(m.Fields))}
	copy(c.Fields, m.Fields)
	return c
}

// Encode serialises the message to wire bytes:
//
//	8=FIX.4.4|9=<len>|35=<type>|...fields...|10=<checksum>|
//
// BodyLength counts bytes from the start of tag 35 up to and including the
// SOH before tag 10. CheckSum is the sum of every byte before "10=", mod 256,
// written as exactly three digits.
func (m *Message) Encode() []byte {
	// TODO(stage 1):
	//  1. Build the body in a bytes.Buffer: "35=<MsgType><SOH>" then every
	//     field in m.Fields. (writeField below helps.)
	//  2. Build the output: "8=FIX.4.4<SOH>9=<len(body)><SOH>" + body.
	//  3. Append "10=<checksum of everything so far, 3 digits><SOH>".
	//     Hint: fmt.Fprintf(&out, "10=%03d%c", ...)
	return nil
}

func writeField(b *bytes.Buffer, tag int, value string) {
	b.WriteString(strconv.Itoa(tag))
	b.WriteByte('=')
	b.WriteString(value)
	b.WriteByte(SOH)
}

// Imported for you; you will need io.ReadFull in stage 2.
var _ = io.ReadFull

func checksum(b []byte) int {
	// TODO(stage 1): sum of all bytes, modulo 256.
	return 0
}

// String renders the message with '|' instead of SOH, for logs.
func (m *Message) String() string { return Pretty(m.Encode()) }

// Pretty replaces SOH with '|' so raw FIX is readable.
func Pretty(raw []byte) string { return strings.ReplaceAll(string(raw), string(SOH), "|") }

var (
	ErrGarbled  = errors.New("garbled message")
	ErrChecksum = errors.New("checksum mismatch")
)

// Parse validates and decodes one complete raw message.
func Parse(raw []byte) (*Message, error) {
	// TODO(stage 1):
	//  1. Split raw on SOH into "tag=value" pairs (it must end with SOH).
	//  2. Check the order: 8=FIX.4.4 first, 9 second, 35 third, 10 last.
	//     Return an error wrapping ErrGarbled if not.
	//  3. Check BodyLength: bytes after "9=...<SOH>" up to the "10=" field.
	//  4. Recompute the checksum over everything before "10=" and compare.
	//     Return an error wrapping ErrChecksum on mismatch.
	//  5. Return &Message{MsgType: <35 value>, Fields: <fields between 35 and 10>}.
	return nil, errors.New("TODO: Parse")
}

// ReadMessage reads exactly one framed message from a stream.
//
// TCP is a byte stream, not a message stream: one Read may return half a
// message or three messages. FIX framing works like this:
//  1. read "8=FIX.4.4<SOH>"
//  2. read "9=<n><SOH>" – now we know the body is n bytes
//  3. read the n body bytes
//  4. read the 7-byte trailer "10=xxx<SOH>"
func ReadMessage(r *bufio.Reader) ([]byte, error) {
	// TODO(stage 2): follow the 4 steps in the comment above.
	// Useful: r.ReadBytes(SOH), strconv.Atoi, io.ReadFull.
	// Guard against silly BodyLength values (<= 0 or huge).
	return nil, errors.New("TODO: ReadMessage")
}

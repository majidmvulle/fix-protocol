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
	var body bytes.Buffer
	writeField(&body, TagMsgType, m.MsgType)
	for _, f := range m.Fields {
		writeField(&body, f.Tag, f.Value)
	}

	var out bytes.Buffer
	writeField(&out, TagBeginString, BeginString)
	writeField(&out, TagBodyLength, strconv.Itoa(body.Len()))
	out.Write(body.Bytes())
	fmt.Fprintf(&out, "10=%03d%c", checksum(out.Bytes()), SOH)
	return out.Bytes()
}

func writeField(b *bytes.Buffer, tag int, value string) {
	b.WriteString(strconv.Itoa(tag))
	b.WriteByte('=')
	b.WriteString(value)
	b.WriteByte(SOH)
}

func checksum(b []byte) int {
	sum := 0
	for _, c := range b {
		sum += int(c)
	}
	return sum % 256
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
	if len(raw) == 0 || raw[len(raw)-1] != SOH {
		return nil, fmt.Errorf("%w: must end with SOH", ErrGarbled)
	}
	parts := strings.Split(string(raw[:len(raw)-1]), string(SOH))
	if len(parts) < 4 {
		return nil, fmt.Errorf("%w: too few fields", ErrGarbled)
	}

	fields := make([]Field, 0, len(parts))
	for _, p := range parts {
		eq := strings.IndexByte(p, '=')
		if eq <= 0 {
			return nil, fmt.Errorf("%w: bad field %q", ErrGarbled, p)
		}
		tag, err := strconv.Atoi(p[:eq])
		if err != nil {
			return nil, fmt.Errorf("%w: bad tag %q", ErrGarbled, p[:eq])
		}
		fields = append(fields, Field{tag, p[eq+1:]})
	}

	// The first three fields and the last one are fixed by the standard.
	if fields[0].Tag != TagBeginString || fields[0].Value != BeginString {
		return nil, fmt.Errorf("%w: expected 8=%s first", ErrGarbled, BeginString)
	}
	if fields[1].Tag != TagBodyLength {
		return nil, fmt.Errorf("%w: expected 9 second", ErrGarbled)
	}
	if fields[2].Tag != TagMsgType {
		return nil, fmt.Errorf("%w: expected 35 third", ErrGarbled)
	}
	last := fields[len(fields)-1]
	if last.Tag != TagCheckSum {
		return nil, fmt.Errorf("%w: expected 10 last", ErrGarbled)
	}

	// Verify BodyLength.
	bodyStart := len(fmt.Sprintf("8=%s%c9=%s%c", BeginString, SOH, fields[1].Value, SOH))
	trailer := len("10=000") + 1
	declared, err := strconv.Atoi(fields[1].Value)
	if err != nil || declared != len(raw)-bodyStart-trailer {
		return nil, fmt.Errorf("%w: BodyLength %s, actual %d", ErrGarbled, fields[1].Value, len(raw)-bodyStart-trailer)
	}

	// Verify CheckSum.
	want := fmt.Sprintf("%03d", checksum(raw[:len(raw)-trailer]))
	if last.Value != want {
		return nil, fmt.Errorf("%w: got %s, want %s", ErrChecksum, last.Value, want)
	}

	return &Message{MsgType: fields[2].Value, Fields: fields[3 : len(fields)-1]}, nil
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
	begin, err := r.ReadBytes(SOH)
	if err != nil {
		return nil, err
	}
	if !bytes.HasPrefix(begin, []byte("8=")) {
		return nil, fmt.Errorf("%w: stream does not start with 8=", ErrGarbled)
	}
	lenField, err := r.ReadBytes(SOH)
	if err != nil {
		return nil, err
	}
	if !bytes.HasPrefix(lenField, []byte("9=")) {
		return nil, fmt.Errorf("%w: expected 9= after 8=", ErrGarbled)
	}
	n, err := strconv.Atoi(string(lenField[2 : len(lenField)-1]))
	if err != nil || n <= 0 || n > 1<<20 {
		return nil, fmt.Errorf("%w: bad BodyLength", ErrGarbled)
	}
	rest := make([]byte, n+7) // body + "10=xxx<SOH>"
	if _, err := io.ReadFull(r, rest); err != nil {
		return nil, err
	}
	raw := make([]byte, 0, len(begin)+len(lenField)+len(rest))
	raw = append(raw, begin...)
	raw = append(raw, lenField...)
	raw = append(raw, rest...)
	return raw, nil
}

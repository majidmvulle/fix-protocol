package fix

import (
	"bufio"
	"bytes"
	"errors"
	"strings"
	"testing"
)

func TestStage1_EncodeKnownMessage(t *testing.T) {
	m := New(MsgHeartbeat).
		Set(TagSenderCompID, "A").
		Set(TagTargetCompID, "B").
		SetInt(TagMsgSeqNum, 2).
		Set(TagSendingTime, "20260101-00:00:00.000")

	got := Pretty(m.Encode())
	// body = "35=0|49=A|56=B|34=2|52=20260101-00:00:00.000|" = 45 bytes
	if !strings.HasPrefix(got, "8=FIX.4.4|9=45|35=0|49=A|56=B|34=2|") {
		t.Fatalf("unexpected encoding: %s", got)
	}
	if !strings.HasSuffix(got, "|") || !strings.Contains(got, "|10=") {
		t.Fatalf("missing trailer: %s", got)
	}
}

func TestStage1_RoundTrip(t *testing.T) {
	m := New(MsgNewOrderSingle).Set(TagClOrdID, "ord-1").Set(TagSymbol, "AAPL").SetInt(TagOrderQty, 100)
	p, err := Parse(m.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if p.MsgType != MsgNewOrderSingle || p.GetString(TagSymbol) != "AAPL" {
		t.Fatalf("round trip lost data: %v", p)
	}
}

func TestStage1_ParseRejectsBadChecksum(t *testing.T) {
	raw := New(MsgHeartbeat).Encode()
	raw[len(raw)-2]++ // corrupt last checksum digit
	if _, err := Parse(raw); !errors.Is(err, ErrChecksum) {
		t.Fatalf("want ErrChecksum, got %v", err)
	}
}

func TestStage2_ReadMessageSplitsStream(t *testing.T) {
	a := New(MsgHeartbeat).SetInt(TagMsgSeqNum, 1).Encode()
	b := New(MsgTestRequest).SetInt(TagMsgSeqNum, 2).Set(TagTestReqID, "x").Encode()
	r := bufio.NewReader(bytes.NewReader(append(a, b...)))

	for i, want := range [][]byte{a, b} {
		got, err := ReadMessage(r)
		if err != nil {
			t.Fatalf("msg %d: %v", i, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("msg %d: got %s want %s", i, Pretty(got), Pretty(want))
		}
	}
}

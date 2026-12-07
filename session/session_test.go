package session

import (
	"bufio"
	"io"
	"log"
	"net"
	"testing"
	"time"

	"github.com/majidmvulle/fix-protocol/fix"
)

// These tests run a real acceptor Session ("SERVER") and play the client
// ourselves over an in-memory connection, writing and reading raw FIX.

func init() { log.SetOutput(io.Discard) }

// echoApp answers every application message with an ExecutionReport.
type echoApp struct{}

func (echoApp) OnLogon(*Session)  {}
func (echoApp) OnLogout(*Session) {}
func (echoApp) FromApp(s *Session, m *fix.Message) {
	_ = s.Send(fix.New(fix.MsgExecutionReport).Set(fix.TagClOrdID, m.GetString(fix.TagClOrdID)))
}

type peer struct {
	t    *testing.T
	conn net.Conn
	r    *bufio.Reader
	done chan error
}

func startServer(t *testing.T) *peer {
	t.Helper()
	ours, theirs := net.Pipe()
	p := &peer{t: t, conn: ours, r: bufio.NewReader(ours), done: make(chan error, 1)}
	go func() {
		p.done <- Run(theirs, Config{SenderCompID: "SERVER", TargetCompID: "CLIENT"}, echoApp{})
	}()
	t.Cleanup(func() { ours.Close() })
	return p
}

// send writes a message from CLIENT to SERVER with the given seq number.
func (p *peer) send(m *fix.Message, seq int) {
	p.t.Helper()
	m.Set(fix.TagSenderCompID, "CLIENT").Set(fix.TagTargetCompID, "SERVER").
		SetInt(fix.TagMsgSeqNum, seq).
		Set(fix.TagSendingTime, time.Now().UTC().Format(fix.SendingTimeFormat))
	_ = p.conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if _, err := p.conn.Write(m.Encode()); err != nil {
		p.t.Fatalf("write: %v", err)
	}
}

// expect reads the next message from SERVER and checks its type.
func (p *peer) expect(msgType string, within time.Duration) *fix.Message {
	p.t.Helper()
	_ = p.conn.SetReadDeadline(time.Now().Add(within))
	raw, err := fix.ReadMessage(p.r)
	if err != nil {
		p.t.Fatalf("waiting for 35=%s: %v", msgType, err)
	}
	m, err := fix.Parse(raw)
	if err != nil {
		p.t.Fatalf("server sent invalid FIX: %v", err)
	}
	if m.MsgType != msgType {
		p.t.Fatalf("want 35=%s, got %s", msgType, fix.Pretty(raw))
	}
	return m
}

func (p *peer) logon(hb int) {
	p.t.Helper()
	p.send(fix.New(fix.MsgLogon).Set(fix.TagEncryptMethod, "0").SetInt(fix.TagHeartBtInt, hb), 1)
	p.expect(fix.MsgLogon, time.Second)
}

func wantTag(t *testing.T, m *fix.Message, tag int, want string) {
	t.Helper()
	if got := m.GetString(tag); got != want {
		t.Errorf("tag %d = %q, want %q in %v", tag, got, want, m)
	}
}

// ---- Stage 3: Logon / Logout -------------------------------------------

func TestStage3_LogonHandshake(t *testing.T) {
	p := startServer(t)
	p.send(fix.New(fix.MsgLogon).Set(fix.TagEncryptMethod, "0").SetInt(fix.TagHeartBtInt, 30), 1)
	m := p.expect(fix.MsgLogon, time.Second)
	wantTag(t, m, fix.TagHeartBtInt, "30")
	wantTag(t, m, fix.TagMsgSeqNum, "1")
	wantTag(t, m, fix.TagSenderCompID, "SERVER")
	wantTag(t, m, fix.TagTargetCompID, "CLIENT")
}

func TestStage3_FirstMessageMustBeLogon(t *testing.T) {
	p := startServer(t)
	p.send(fix.New(fix.MsgHeartbeat), 1)
	select {
	case err := <-p.done:
		if err == nil {
			t.Fatal("Run should return an error when the first message is not Logon")
		}
	case <-time.After(time.Second):
		t.Fatal("session should disconnect when the first message is not Logon")
	}
}

func TestStage3_LogoutIsConfirmed(t *testing.T) {
	p := startServer(t)
	p.logon(30)
	p.send(fix.New(fix.MsgLogout), 2)
	p.expect(fix.MsgLogout, time.Second)
	select {
	case err := <-p.done:
		if err != nil {
			t.Fatalf("graceful logout should end Run with nil, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run should return after Logout")
	}
}

// ---- Stage 4: Heartbeats and TestRequest -------------------------------

func TestStage4_TestRequestIsAnswered(t *testing.T) {
	p := startServer(t)
	p.logon(30)
	p.send(fix.New(fix.MsgTestRequest).Set(fix.TagTestReqID, "ping-42"), 2)
	m := p.expect(fix.MsgHeartbeat, time.Second)
	wantTag(t, m, fix.TagTestReqID, "ping-42")
}

func TestStage4_HeartbeatWhenQuiet(t *testing.T) {
	p := startServer(t)
	p.logon(1) // 1-second heartbeat interval
	p.expect(fix.MsgHeartbeat, 2500*time.Millisecond)
}

func TestStage4_TestRequestWhenPeerSilent(t *testing.T) {
	p := startServer(t)
	p.logon(1)
	// Stay silent. Within ~1.2s the server should probe us with a TestRequest
	// (it may send a Heartbeat first).
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		_ = p.conn.SetReadDeadline(deadline)
		raw, err := fix.ReadMessage(p.r)
		if err != nil {
			break
		}
		if m, _ := fix.Parse(raw); m != nil && m.MsgType == fix.MsgTestRequest {
			if m.GetString(fix.TagTestReqID) == "" {
				t.Fatal("TestRequest needs a TestReqID (112)")
			}
			return
		}
	}
	t.Fatal("expected a TestRequest after the peer went silent")
}

// ---- Stage 5: Sequence numbers, gaps and resends ------------------------

func TestStage5_OutgoingSeqNumsIncrement(t *testing.T) {
	p := startServer(t)
	p.logon(30)
	p.send(fix.New(fix.MsgNewOrderSingle).Set(fix.TagClOrdID, "a"), 2)
	wantTag(t, p.expect(fix.MsgExecutionReport, time.Second), fix.TagMsgSeqNum, "2")
	p.send(fix.New(fix.MsgNewOrderSingle).Set(fix.TagClOrdID, "b"), 3)
	wantTag(t, p.expect(fix.MsgExecutionReport, time.Second), fix.TagMsgSeqNum, "3")
}

func TestStage5_GapTriggersResendRequest(t *testing.T) {
	p := startServer(t)
	p.logon(30)
	p.send(fix.New(fix.MsgHeartbeat), 5) // 2, 3, 4 went missing
	m := p.expect(fix.MsgResendRequest, time.Second)
	wantTag(t, m, fix.TagBeginSeqNo, "2")
	wantTag(t, m, fix.TagEndSeqNo, "0")
}

func TestStage5_SeqTooLowLogsOut(t *testing.T) {
	p := startServer(t)
	p.logon(30)
	p.send(fix.New(fix.MsgHeartbeat), 1) // reuses seq 1, no PossDupFlag
	p.expect(fix.MsgLogout, time.Second)
}

func TestStage5_PossDupIsIgnored(t *testing.T) {
	p := startServer(t)
	p.logon(30)
	p.send(fix.New(fix.MsgNewOrderSingle).Set(fix.TagClOrdID, "a").Set(fix.TagPossDupFlag, "Y"), 1)
	// Must not be processed or cause a logout: next real message still works.
	p.send(fix.New(fix.MsgTestRequest).Set(fix.TagTestReqID, "still-alive"), 2)
	wantTag(t, p.expect(fix.MsgHeartbeat, time.Second), fix.TagTestReqID, "still-alive")
}

func TestStage5_SequenceResetGapFill(t *testing.T) {
	p := startServer(t)
	p.logon(30)
	p.send(fix.New(fix.MsgSequenceReset).Set(fix.TagGapFillFlag, "Y").SetInt(fix.TagNewSeqNo, 10), 2)
	// Server should now expect 10: a message with seq 10 is processed normally.
	p.send(fix.New(fix.MsgTestRequest).Set(fix.TagTestReqID, "after-reset"), 10)
	wantTag(t, p.expect(fix.MsgHeartbeat, time.Second), fix.TagTestReqID, "after-reset")
}

func TestStage5_ResendRequestReplaysMessages(t *testing.T) {
	p := startServer(t)
	p.logon(30) // server seq 1 = Logon (admin)
	p.send(fix.New(fix.MsgNewOrderSingle).Set(fix.TagClOrdID, "ord-1"), 2)
	p.expect(fix.MsgExecutionReport, time.Second) // server seq 2 (app)

	p.send(fix.New(fix.MsgResendRequest).SetInt(fix.TagBeginSeqNo, 1).SetInt(fix.TagEndSeqNo, 0), 3)

	// Seq 1 was an admin message: it is skipped with a GapFill, not resent.
	gf := p.expect(fix.MsgSequenceReset, time.Second)
	wantTag(t, gf, fix.TagMsgSeqNum, "1")
	wantTag(t, gf, fix.TagGapFillFlag, "Y")
	wantTag(t, gf, fix.TagNewSeqNo, "2")
	wantTag(t, gf, fix.TagPossDupFlag, "Y")

	// Seq 2 was an app message: resent with its original seq and PossDupFlag.
	er := p.expect(fix.MsgExecutionReport, time.Second)
	wantTag(t, er, fix.TagMsgSeqNum, "2")
	wantTag(t, er, fix.TagPossDupFlag, "Y")
	wantTag(t, er, fix.TagClOrdID, "ord-1")
	if er.GetString(fix.TagOrigSendingTime) == "" {
		t.Error("a resent message needs OrigSendingTime (122)")
	}
}

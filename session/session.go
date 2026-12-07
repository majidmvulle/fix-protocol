// Package session implements the FIX session layer: logon, heartbeats,
// test requests, sequence numbers, gap detection / resend, and logout.
//
// The same code runs on both sides. The only difference between an
// initiator (client) and an acceptor (server) is who sends Logon first.
package session

import (
	"bufio"
	"errors"
	"fmt"
	"log"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/majidmvulle/fix-protocol/fix"
)

// Config identifies this side of the connection.
type Config struct {
	SenderCompID string // who we are (tag 49 on messages we send)
	TargetCompID string // who we expect (tag 56 on messages we send)
	HeartBtInt   int    // heartbeat interval in seconds (initiator proposes it)
	Initiator    bool   // true = client: we send Logon first
}

// Application is your business logic. The session calls it; it never sees
// admin messages except as lifecycle events.
type Application interface {
	OnLogon(s *Session)
	OnLogout(s *Session)
	FromApp(s *Session, m *fix.Message)
}

// Session is one live FIX conversation over one TCP connection.
type Session struct {
	cfg  Config
	app  Application
	conn net.Conn

	sendMu   sync.Mutex
	outSeq   int                  // next MsgSeqNum we will send
	sent     map[int]*fix.Message // our outgoing app messages, by seq, for resends
	lastSent time.Time

	// Fields below are touched only by the Run goroutine.
	inSeq        int // next MsgSeqNum we expect to receive
	loggedOn     bool
	lastRecv     time.Time
	testReqID    string // non-empty while a TestRequest is outstanding
	logoutSentAt time.Time
}

// Run drives a session until the connection ends. It blocks.
func Run(conn net.Conn, cfg Config, app Application) error {
	s := &Session{cfg: cfg, app: app, conn: conn, outSeq: 1, inSeq: 1, sent: map[int]*fix.Message{}}
	defer conn.Close()
	return s.run()
}

func (s *Session) logf(format string, args ...any) {
	log.Printf("[%s] "+format, append([]any{s.cfg.SenderCompID}, args...)...)
}

// Send stamps the standard header (49, 56, 34, 52) and writes the message.
// It is safe to call from any goroutine.
func (s *Session) Send(m *fix.Message) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	seq := s.outSeq
	s.outSeq++
	if !fix.IsAdmin(m.MsgType) {
		s.sent[seq] = m.Clone() // keep for possible ResendRequest
	}
	return s.write(m, seq, false)
}

// write must be called with sendMu held.
func (s *Session) write(m *fix.Message, seq int, possDup bool) error {
	out := fix.New(m.MsgType).
		Set(fix.TagSenderCompID, s.cfg.SenderCompID).
		Set(fix.TagTargetCompID, s.cfg.TargetCompID).
		SetInt(fix.TagMsgSeqNum, seq)
	now := time.Now().UTC().Format(fix.SendingTimeFormat)
	if possDup {
		orig := m.GetString(fix.TagSendingTime)
		if orig == "" {
			orig = now
		}
		out.Set(fix.TagPossDupFlag, "Y").
			Set(fix.TagSendingTime, now).
			Set(fix.TagOrigSendingTime, orig)
	} else {
		out.Set(fix.TagSendingTime, now)
	}
	for _, f := range m.Fields {
		switch f.Tag {
		case fix.TagSenderCompID, fix.TagTargetCompID, fix.TagMsgSeqNum,
			fix.TagSendingTime, fix.TagPossDupFlag, fix.TagOrigSendingTime:
			continue // header fields set above
		}
		out.Fields = append(out.Fields, f)
	}
	raw := out.Encode()
	s.logf("OUT %s", fix.Pretty(raw))
	s.lastSent = time.Now()
	if !possDup && !fix.IsAdmin(m.MsgType) {
		// remember original SendingTime for OrigSendingTime on resend
		s.sent[seq].Set(fix.TagSendingTime, now)
	}
	_, err := s.conn.Write(raw)
	return err
}

// Logout starts a graceful logout. The session ends when the peer replies.
func (s *Session) Logout(text string) {
	m := fix.New(fix.MsgLogout)
	if text != "" {
		m.Set(fix.TagText, text)
	}
	s.logoutSentAt = time.Now()
	_ = s.Send(m)
}

var errDone = errors.New("session ended")

// Imported for you; strconv.FormatInt is handy for TestReqIDs in stage 4.
var _ = strconv.Itoa

func (s *Session) run() error {
	// A reader goroutine turns the byte stream into messages.
	type result struct {
		raw []byte
		err error
	}
	incoming := make(chan result)
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		r := bufio.NewReader(s.conn)
		for {
			raw, err := fix.ReadMessage(r)
			select {
			case incoming <- result{raw, err}:
			case <-stop:
				return
			}
			if err != nil {
				return
			}
		}
	}()

	if s.cfg.Initiator {
		// TODO(stage 3): the initiator speaks first. Send a Logon (35=A) with
		// EncryptMethod 98=0, HeartBtInt 108=s.cfg.HeartBtInt and
		// ResetSeqNumFlag 141=Y (we start at seq 1 on every connection).
	}

	s.lastRecv = time.Now()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case in := <-incoming:
			if in.err != nil {
				if s.loggedOn {
					s.app.OnLogout(s)
				}
				return in.err
			}
			s.lastRecv = time.Now()
			s.logf("IN  %s", fix.Pretty(in.raw))
			msg, err := fix.Parse(in.raw)
			if err != nil {
				// Garbled messages are ignored (spec), not rejected.
				s.logf("dropping garbled message: %v", err)
				continue
			}
			if err := s.handle(msg); err != nil {
				if s.loggedOn {
					s.app.OnLogout(s)
				}
				if errors.Is(err, errDone) {
					return nil
				}
				return err
			}
		case <-ticker.C:
			if err := s.onTimer(); err != nil {
				return err
			}
		}
	}
}

// onTimer implements the heartbeat / test-request liveness protocol.
func (s *Session) onTimer() error {
	if !s.loggedOn {
		return nil
	}
	// TODO(stage 4): liveness. Called once a second. With hb = HeartBtInt:
	//  - if we sent a Logout more than 5s ago and got no answer, return an error.
	//  - if we haven't sent anything for >= hb, send a Heartbeat (35=0).
	//    (s.lastSent is written under s.sendMu, so read it under the lock.)
	//  - if we haven't received anything for >= 1.2*hb and no TestRequest is
	//    outstanding, send a TestRequest (35=1) with a unique TestReqID (112)
	//    and remember it in s.testReqID.
	//  - if we haven't received anything for >= 2.2*hb, return an error
	//    (the peer is gone).
	return nil
}

func (s *Session) handle(m *fix.Message) error {
	// 1. Identity check (done for you): the peer's Sender must be our Target.
	if m.GetString(fix.TagSenderCompID) != s.cfg.TargetCompID ||
		m.GetString(fix.TagTargetCompID) != s.cfg.SenderCompID {
		s.Logout("CompID problem")
		return fmt.Errorf("wrong CompIDs %s->%s", m.GetString(fix.TagSenderCompID), m.GetString(fix.TagTargetCompID))
	}

	// TODO(stage 3): until we are logged on, the only acceptable message is
	// a Logon. Anything else: return an error (which drops the connection).

	seq, err := m.GetInt(fix.TagMsgSeqNum)
	if err != nil {
		return err
	}
	_ = seq

	// TODO(stage 5): ResendRequest and SequenceReset are serviced *before*
	// the gap check below (why? think about two sides that both have gaps).
	// Call s.handleResendRequest(m) / return s.handleSequenceReset(m, seq).

	// TODO(stage 5): the sequence number check. Compare seq with s.inSeq:
	//  - higher: we missed messages. Send a ResendRequest (35=2) with
	//    BeginSeqNo 7=s.inSeq and EndSeqNo 16=0, and don't process this one.
	//  - lower: if PossDupFlag 43=Y it's a harmless duplicate, ignore it.
	//    Otherwise it's fatal: send a Logout with a reason and return an error.
	//  - equal: increment s.inSeq and fall through to dispatch.
	// For stages 3-4 the unconditional increment below is enough.
	s.inSeq++

	switch m.MsgType {
	case fix.MsgLogon:
		return s.handleLogon(m)
	case fix.MsgHeartbeat:
		// TODO(stage 4): if it carries the TestReqID we're waiting for, clear s.testReqID.
	case fix.MsgTestRequest:
		// TODO(stage 4): reply with a Heartbeat echoing the TestReqID (112).
	case fix.MsgLogout:
		// TODO(stage 3): if we didn't start the logout (s.logoutSentAt is zero),
		// confirm it by sending our own Logout. Then return errDone.
	case fix.MsgReject:
		s.logf("peer rejected our message: %s", m.GetString(fix.TagText))
	default:
		if !fix.IsAdmin(m.MsgType) {
			s.app.FromApp(s, m)
		}
	}
	return nil
}

func (s *Session) handleLogon(m *fix.Message) error {
	if s.loggedOn {
		return nil
	}
	// TODO(stage 3):
	//  - read HeartBtInt (108); return an error if missing or <= 0.
	//  - if we are the acceptor: adopt that interval into s.cfg.HeartBtInt
	//    and reply with our own Logon (98=0, 108=<same>, 141=Y).
	//  - set s.loggedOn = true and call s.app.OnLogon(s).
	return errors.New("TODO: handleLogon")
}

// handleResendRequest replays our messages [begin, end]. Application
// messages are resent with PossDupFlag=Y; admin messages are never resent,
// instead runs of them are skipped with SequenceReset-GapFill.
func (s *Session) handleResendRequest(m *fix.Message) {
	// TODO(stage 5): replay our messages BeginSeqNo (7) .. EndSeqNo (16).
	//  - EndSeqNo 0 means "up to the last one I sent" (s.outSeq - 1).
	//  - Hold s.sendMu for the whole replay and use s.write(msg, seq, true)
	//    so the original sequence numbers are reused (not s.Send!).
	//  - App messages are in s.sent[seq]: resend them as they were.
	//  - Admin messages were not stored: never resend them. Instead cover
	//    each run of them with ONE SequenceReset (35=4) with GapFillFlag
	//    123=Y and NewSeqNo 36=<seq after the run>, sent with the seq
	//    number of the first message in the run.
}

func (s *Session) handleSequenceReset(m *fix.Message, seq int) error {
	// TODO(stage 5): read NewSeqNo (36). If it's GapFill (123=Y) but its own
	// seq is beyond what we expect, ignore it for now (earlier messages are
	// still coming). Otherwise, if NewSeqNo > s.inSeq, set s.inSeq to it.
	return nil
}

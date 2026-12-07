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
		_ = s.Send(fix.New(fix.MsgLogon).
			Set(fix.TagEncryptMethod, "0").
			SetInt(fix.TagHeartBtInt, s.cfg.HeartBtInt).
			Set(fix.TagResetSeqNumFlag, "Y"))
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
	hb := time.Duration(s.cfg.HeartBtInt) * time.Second
	now := time.Now()

	if !s.logoutSentAt.IsZero() && now.Sub(s.logoutSentAt) > 5*time.Second {
		return errors.New("peer did not answer Logout")
	}

	// We have been quiet for a full interval: prove we're alive.
	s.sendMu.Lock()
	quiet := now.Sub(s.lastSent)
	s.sendMu.Unlock()
	if quiet >= hb {
		_ = s.Send(fix.New(fix.MsgHeartbeat))
	}

	// The peer has been quiet: poke it, then give up.
	silent := now.Sub(s.lastRecv)
	switch {
	case silent >= 2*hb+hb/5:
		return errors.New("peer timed out")
	case silent >= hb+hb/5 && s.testReqID == "":
		s.testReqID = "TEST-" + strconv.FormatInt(now.UnixNano(), 10)
		_ = s.Send(fix.New(fix.MsgTestRequest).Set(fix.TagTestReqID, s.testReqID))
	}
	return nil
}

func (s *Session) handle(m *fix.Message) error {
	// 1. Identity check: the peer's Sender must be our Target and vice versa.
	if m.GetString(fix.TagSenderCompID) != s.cfg.TargetCompID ||
		m.GetString(fix.TagTargetCompID) != s.cfg.SenderCompID {
		s.Logout("CompID problem")
		return fmt.Errorf("wrong CompIDs %s->%s", m.GetString(fix.TagSenderCompID), m.GetString(fix.TagTargetCompID))
	}

	// 2. The first message must be a Logon.
	if !s.loggedOn && m.MsgType != fix.MsgLogon {
		return fmt.Errorf("first message was %s, not Logon", m.MsgType)
	}

	seq, err := m.GetInt(fix.TagMsgSeqNum)
	if err != nil {
		return err
	}

	// 3. ResendRequest and SequenceReset are serviced regardless of gaps,
	//    otherwise two sides with gaps could deadlock waiting on each other.
	switch m.MsgType {
	case fix.MsgResendRequest:
		s.handleResendRequest(m)
	case fix.MsgSequenceReset:
		return s.handleSequenceReset(m, seq)
	}

	// 4. Sequence number check — the heart of FIX reliability.
	switch {
	case seq > s.inSeq:
		// We missed messages. Ask for them; ignore this one (it'll be resent).
		s.logf("gap detected: expected %d, got %d", s.inSeq, seq)
		_ = s.Send(fix.New(fix.MsgResendRequest).
			SetInt(fix.TagBeginSeqNo, s.inSeq).
			SetInt(fix.TagEndSeqNo, 0)) // 0 = "everything up to now"
		return nil
	case seq < s.inSeq:
		if m.GetString(fix.TagPossDupFlag) == "Y" {
			return nil // a duplicate we already processed
		}
		s.Logout(fmt.Sprintf("MsgSeqNum too low, expecting %d but received %d", s.inSeq, seq))
		return fmt.Errorf("seq too low: %d < %d", seq, s.inSeq)
	}
	s.inSeq++

	// 5. Dispatch.
	switch m.MsgType {
	case fix.MsgLogon:
		return s.handleLogon(m)
	case fix.MsgHeartbeat:
		if id := m.GetString(fix.TagTestReqID); id != "" && id == s.testReqID {
			s.testReqID = ""
		}
	case fix.MsgTestRequest:
		_ = s.Send(fix.New(fix.MsgHeartbeat).Set(fix.TagTestReqID, m.GetString(fix.TagTestReqID)))
	case fix.MsgResendRequest:
		// already handled above
	case fix.MsgReject:
		s.logf("peer rejected our message: %s", m.GetString(fix.TagText))
	case fix.MsgLogout:
		if s.logoutSentAt.IsZero() {
			s.Logout("") // confirm the peer's logout
		}
		return errDone
	default:
		s.app.FromApp(s, m)
	}
	return nil
}

func (s *Session) handleLogon(m *fix.Message) error {
	if s.loggedOn {
		return nil
	}
	hb, err := m.GetInt(fix.TagHeartBtInt)
	if err != nil || hb <= 0 {
		return fmt.Errorf("invalid HeartBtInt")
	}
	if !s.cfg.Initiator {
		// Acceptor adopts the interval the initiator proposed and replies.
		s.cfg.HeartBtInt = hb
		_ = s.Send(fix.New(fix.MsgLogon).
			Set(fix.TagEncryptMethod, "0").
			SetInt(fix.TagHeartBtInt, hb).
			Set(fix.TagResetSeqNumFlag, "Y"))
	}
	s.loggedOn = true
	s.logf("logged on (HeartBtInt=%ds)", s.cfg.HeartBtInt)
	s.app.OnLogon(s)
	return nil
}

// handleResendRequest replays our messages [begin, end]. Application
// messages are resent with PossDupFlag=Y; admin messages are never resent,
// instead runs of them are skipped with SequenceReset-GapFill.
func (s *Session) handleResendRequest(m *fix.Message) {
	begin, _ := m.GetInt(fix.TagBeginSeqNo)
	end, _ := m.GetInt(fix.TagEndSeqNo)

	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	if end == 0 || end >= s.outSeq {
		end = s.outSeq - 1
	}
	s.logf("resending %d..%d", begin, end)

	gapStart := 0
	flushGap := func(next int) {
		if gapStart == 0 {
			return
		}
		gf := fix.New(fix.MsgSequenceReset).
			Set(fix.TagGapFillFlag, "Y").
			SetInt(fix.TagNewSeqNo, next)
		_ = s.write(gf, gapStart, true)
		gapStart = 0
	}
	for seq := begin; seq <= end; seq++ {
		if orig, ok := s.sent[seq]; ok {
			flushGap(seq)
			_ = s.write(orig, seq, true)
		} else if gapStart == 0 {
			gapStart = seq
		}
	}
	flushGap(end + 1)
}

func (s *Session) handleSequenceReset(m *fix.Message, seq int) error {
	newSeq, err := m.GetInt(fix.TagNewSeqNo)
	if err != nil {
		return err
	}
	gapFill := m.GetString(fix.TagGapFillFlag) == "Y"
	if gapFill && seq > s.inSeq {
		return nil // still a gap before this; wait for the earlier messages
	}
	if newSeq > s.inSeq {
		s.logf("sequence reset: expecting %d -> %d", s.inSeq, newSeq)
		s.inSeq = newSeq
	}
	return nil
}

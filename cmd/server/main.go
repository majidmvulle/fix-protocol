// Command server is a FIX acceptor: a toy broker that accepts
// NewOrderSingle (35=D) and fills every valid order immediately.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/majidmvulle/fix-protocol/fix"
	"github.com/majidmvulle/fix-protocol/session"
)

var ids atomic.Int64

func nextID(prefix string) string { return fmt.Sprintf("%s-%d", prefix, ids.Add(1)) }

type broker struct{}

func (broker) OnLogon(s *session.Session)  { log.Println("client logged on") }
func (broker) OnLogout(s *session.Session) { log.Println("client logged out") }

func (broker) FromApp(s *session.Session, m *fix.Message) {
	if m.MsgType != fix.MsgNewOrderSingle {
		log.Printf("ignoring unsupported MsgType %s", m.MsgType)
		return
	}
	for _, er := range executionReports(m) {
		_ = s.Send(er)
	}
}

// executionReports decides how the broker answers one NewOrderSingle:
// an invalid order gets one Rejected report; a valid one gets New, then Filled.
func executionReports(m *fix.Message) []*fix.Message {
	qty, _ := strconv.ParseFloat(m.GetString(fix.TagOrderQty), 64)
	px, _ := strconv.ParseFloat(m.GetString(fix.TagPrice), 64)
	orderID := nextID("ORD")

	report := func(execType, ordStatus string, leaves, cum, last, lastPx float64, text string) *fix.Message {
		er := fix.New(fix.MsgExecutionReport).
			Set(fix.TagOrderID, orderID).
			Set(fix.TagClOrdID, m.GetString(fix.TagClOrdID)).
			Set(fix.TagExecID, nextID("EXEC")).
			Set(fix.TagExecType, execType).
			Set(fix.TagOrdStatus, ordStatus).
			Set(fix.TagSymbol, m.GetString(fix.TagSymbol)).
			Set(fix.TagSide, m.GetString(fix.TagSide)).
			Set(fix.TagOrderQty, m.GetString(fix.TagOrderQty)).
			Set(fix.TagLastQty, fmtF(last)).
			Set(fix.TagLastPx, fmtF(lastPx)).
			Set(fix.TagLeavesQty, fmtF(leaves)).
			Set(fix.TagCumQty, fmtF(cum)).
			Set(fix.TagAvgPx, fmtF(lastPx)).
			Set(fix.TagTransactTime, time.Now().UTC().Format(fix.SendingTimeFormat))
		if text != "" {
			er.Set(fix.TagText, text)
		}
		return er
	}

	if qty <= 0 || m.GetString(fix.TagSymbol) == "" {
		// ExecType 8 / OrdStatus 8 = Rejected. A rejected order has LeavesQty 0.
		return []*fix.Message{report("8", "8", 0, 0, 0, 0, "invalid quantity or symbol")}
	}
	return []*fix.Message{
		report("0", "0", qty, 0, 0, 0, ""),    // ExecType 0 = New: order accepted
		report("F", "2", 0, qty, qty, px, ""), // ExecType F = Trade, OrdStatus 2 = Filled
	}
}

func fmtF(f float64) string { return strconv.FormatFloat(f, 'f', -1, 64) }

func main() {
	addr := flag.String("addr", ":9878", "listen address")
	flag.Parse()

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("FIX acceptor listening on %s", *addr)
	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Fatal(err)
		}
		go func() {
			cfg := session.Config{SenderCompID: "SERVER", TargetCompID: "CLIENT"}
			if err := session.Run(conn, cfg, broker{}); err != nil {
				log.Printf("session ended: %v", err)
			}
		}()
	}
}

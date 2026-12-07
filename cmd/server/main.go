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
	// TODO(stage 6):
	//  - parse OrderQty (38) and Price (44); generate an OrderID with nextID("ORD").
	//  - invalid (qty <= 0 or no Symbol): return ONE ExecutionReport (35=8)
	//    with ExecType 150=8, OrdStatus 39=8, LeavesQty 151=0 and a Text (58).
	//  - valid: return TWO reports with the same OrderID (37):
	//      New:    150=0, 39=0, 151=<qty>, 14=0
	//      Filled: 150=F, 39=2, 151=0, 14=<qty>, 32=<qty>, 31=<price>, 6=<price>
	//  - every report: unique ExecID (17, nextID("EXEC")), echo ClOrdID 11,
	//    Symbol 55, Side 54, OrderQty 38, and set TransactTime 60.
	//    Format numbers with fmtF.
	return nil
}

// Imported for you; you need time.Now() for TransactTime.
var _ = time.Now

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

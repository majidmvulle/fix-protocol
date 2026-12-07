// Command client is a FIX initiator: it logs on, sends a few orders,
// waits for their fills, then logs out.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"time"

	"github.com/majidmvulle/fix-protocol/fix"
	"github.com/majidmvulle/fix-protocol/session"
)

type order struct {
	symbol, side, qty, price string
}

type trader struct {
	orders  []order
	pending int
}

func (t *trader) OnLogon(s *session.Session) {
	t.pending = len(t.orders)
	for i, o := range t.orders {
		_ = s.Send(newOrder(o, fmt.Sprintf("CL-%d-%d", time.Now().Unix(), i+1)))
	}
}

// newOrder builds a limit NewOrderSingle (35=D).
func newOrder(o order, clOrdID string) *fix.Message {
	return fix.New(fix.MsgNewOrderSingle).
		Set(fix.TagClOrdID, clOrdID).
		Set(fix.TagSymbol, o.symbol).
		Set(fix.TagSide, o.side). // 1 = Buy, 2 = Sell
		Set(fix.TagOrderQty, o.qty).
		Set(fix.TagOrdType, "2"). // 2 = Limit
		Set(fix.TagPrice, o.price).
		Set(fix.TagTransactTime, time.Now().UTC().Format(fix.SendingTimeFormat))
}

func (t *trader) OnLogout(s *session.Session) { log.Println("logged out") }

func (t *trader) FromApp(s *session.Session, m *fix.Message) {
	if m.MsgType != fix.MsgExecutionReport {
		return
	}
	log.Printf("ExecutionReport: ClOrdID=%s ExecType=%s OrdStatus=%s CumQty=%s AvgPx=%s %s",
		m.GetString(fix.TagClOrdID), m.GetString(fix.TagExecType), m.GetString(fix.TagOrdStatus),
		m.GetString(fix.TagCumQty), m.GetString(fix.TagAvgPx), m.GetString(fix.TagText))

	switch m.GetString(fix.TagOrdStatus) {
	case "2", "8": // Filled or Rejected: order is done
		t.pending--
	}
	if t.pending == 0 {
		s.Logout("done trading")
	}
}

func main() {
	addr := flag.String("addr", "localhost:9878", "server address")
	hb := flag.Int("hb", 30, "heartbeat interval (seconds)")
	flag.Parse()

	conn, err := net.Dial("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	app := &trader{orders: []order{
		{"AAPL", "1", "100", "190.50"},
		{"MSFT", "2", "50", "410.25"},
		{"TSLA", "1", "0", "250"}, // invalid qty -> rejected
	}}
	cfg := session.Config{SenderCompID: "CLIENT", TargetCompID: "SERVER", HeartBtInt: *hb, Initiator: true}
	if err := session.Run(conn, cfg, app); err != nil {
		log.Fatalf("session ended: %v", err)
	}
}

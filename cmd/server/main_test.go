package main

import (
	"testing"

	"github.com/majidmvulle/fix-protocol/fix"
)

func order(qty, symbol string) *fix.Message {
	return fix.New(fix.MsgNewOrderSingle).
		Set(fix.TagClOrdID, "C1").Set(fix.TagSymbol, symbol).Set(fix.TagSide, "1").
		Set(fix.TagOrderQty, qty).Set(fix.TagOrdType, "2").Set(fix.TagPrice, "10.5")
}

func TestStage6_ValidOrderIsAcceptedThenFilled(t *testing.T) {
	ers := executionReports(order("100", "AAPL"))
	if len(ers) != 2 {
		t.Fatalf("want 2 ExecutionReports (New, Filled), got %d", len(ers))
	}
	for _, er := range ers {
		if er.MsgType != fix.MsgExecutionReport || er.GetString(fix.TagClOrdID) != "C1" {
			t.Fatalf("report must be 35=8 echoing ClOrdID: %v", er)
		}
	}
	n, f := ers[0], ers[1]
	if n.GetString(fix.TagExecType) != "0" || n.GetString(fix.TagOrdStatus) != "0" || n.GetString(fix.TagLeavesQty) != "100" {
		t.Errorf("first report should be New (150=0, 39=0, 151=100): %v", n)
	}
	if f.GetString(fix.TagExecType) != "F" || f.GetString(fix.TagOrdStatus) != "2" ||
		f.GetString(fix.TagCumQty) != "100" || f.GetString(fix.TagLeavesQty) != "0" || f.GetString(fix.TagLastPx) != "10.5" {
		t.Errorf("second report should be Filled (150=F, 39=2, 14=100, 151=0, 31=10.5): %v", f)
	}
	if n.GetString(fix.TagOrderID) == "" || n.GetString(fix.TagOrderID) != f.GetString(fix.TagOrderID) {
		t.Errorf("both reports need the same non-empty OrderID (37)")
	}
	if n.GetString(fix.TagExecID) == f.GetString(fix.TagExecID) {
		t.Errorf("each report needs a unique ExecID (17)")
	}
}

func TestStage6_InvalidOrderIsRejected(t *testing.T) {
	for _, m := range []*fix.Message{order("0", "AAPL"), order("10", "")} {
		ers := executionReports(m)
		if len(ers) != 1 || ers[0].GetString(fix.TagExecType) != "8" || ers[0].GetString(fix.TagOrdStatus) != "8" {
			t.Fatalf("want one Rejected report (150=8, 39=8), got %v", ers)
		}
	}
}

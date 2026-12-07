package main

import (
	"testing"

	"github.com/majidmvulle/fix-protocol/fix"
)

func TestStage6_NewOrder(t *testing.T) {
	m := newOrder(order{"AAPL", "1", "100", "190.50"}, "CL-1")
	want := map[int]string{
		fix.TagClOrdID: "CL-1", fix.TagSymbol: "AAPL", fix.TagSide: "1",
		fix.TagOrderQty: "100", fix.TagOrdType: "2", fix.TagPrice: "190.50",
	}
	if m.MsgType != fix.MsgNewOrderSingle {
		t.Fatalf("MsgType = %q, want D", m.MsgType)
	}
	for tag, v := range want {
		if got := m.GetString(tag); got != v {
			t.Errorf("tag %d = %q, want %q", tag, got, v)
		}
	}
	if m.GetString(fix.TagTransactTime) == "" {
		t.Errorf("TransactTime (60) is required")
	}
}

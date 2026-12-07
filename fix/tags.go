package fix

// SOH (Start Of Header, ASCII 0x01) separates every tag=value field on the wire.
const SOH = '\x01'

// BeginString identifies the protocol version. We implement FIX 4.4.
const BeginString = "FIX.4.4"

// Tag numbers used in this project. The full list lives in the FIX spec /
// a data dictionary (e.g. https://www.onixs.biz/fix-dictionary/4.4/fields_by_tag.html).
const (
	TagAvgPx           = 6
	TagBeginSeqNo      = 7
	TagBeginString     = 8
	TagBodyLength      = 9
	TagCheckSum        = 10
	TagClOrdID         = 11
	TagCumQty          = 14
	TagEndSeqNo        = 16
	TagExecID          = 17
	TagLastPx          = 31
	TagLastQty         = 32
	TagMsgSeqNum       = 34
	TagMsgType         = 35
	TagNewSeqNo        = 36
	TagOrderID         = 37
	TagOrderQty        = 38
	TagOrdStatus       = 39
	TagOrdType         = 40
	TagPossDupFlag     = 43
	TagPrice           = 44
	TagSenderCompID    = 49
	TagSendingTime     = 52
	TagSide            = 54
	TagSymbol          = 55
	TagTargetCompID    = 56
	TagText            = 58
	TagTransactTime    = 60
	TagEncryptMethod   = 98
	TagHeartBtInt      = 108
	TagTestReqID       = 112
	TagOrigSendingTime = 122
	TagGapFillFlag     = 123
	TagResetSeqNumFlag = 141
	TagExecType        = 150
	TagLeavesQty       = 151
)

// MsgType (tag 35) values.
const (
	// Session ("admin") messages – handled by the session layer.
	MsgHeartbeat     = "0"
	MsgTestRequest   = "1"
	MsgResendRequest = "2"
	MsgReject        = "3"
	MsgSequenceReset = "4"
	MsgLogout        = "5"
	MsgLogon         = "A"

	// Application messages – handed to your business logic.
	MsgExecutionReport = "8"
	MsgNewOrderSingle  = "D"
)

// IsAdmin reports whether a MsgType belongs to the session layer.
func IsAdmin(msgType string) bool {
	switch msgType {
	case MsgHeartbeat, MsgTestRequest, MsgResendRequest, MsgReject,
		MsgSequenceReset, MsgLogout, MsgLogon:
		return true
	}
	return false
}

// SendingTimeFormat is the UTCTimestamp format FIX uses (tag 52, 60, ...).
const SendingTimeFormat = "20060102-15:04:05.000"

# Learn FIX by building it (Go)

You'll build a FIX 4.4 engine from scratch, plus a **server** (acceptor, a toy broker) and a **client** (initiator, a trader). The plumbing is already written: sockets, the event loop, logging and the tests. **Your job is every `TODO(stage N)`.**

```
fix/        wire format: encode, parse, checksum, framing     stages 1–2
session/    session layer: logon, heartbeats, seq nums        stages 3–5
cmd/server  the broker: answers orders                        stage 6
cmd/client  the trader: sends orders                          stage 6
```

## How to work

1. Read the concept section for the stage below.
2. Find its TODOs:
   ```bash
   grep -rn "TODO(stage 1)" .
   ```
3. Run that stage's tests until they pass:
   ```bash
   go test ./... -run Stage1 -v
   ```
4. Stuck? Ask Claude to explain or review your code. The finished version is on the `solution` branch, so peek only at the function you're stuck on:
   ```bash
   git diff main solution -- fix/message.go
   ```

Stages build on each other, because the session tests send real encoded messages. Do them in order: everything fails until stage 1 passes.

---

## Stage 1: The wire format (`fix/message.go`)

A FIX message is `tag=value` fields separated by the SOH byte (`0x01`). In logs, SOH is shown as `|`:

```
8=FIX.4.4|9=45|35=0|49=A|56=B|34=2|52=20260101-00:00:00.000|10=123|
```

- **8 BeginString** always comes first, then **9 BodyLength**, then **35 MsgType**.
- **BodyLength** is the number of bytes from the start of `35=` up to and including the SOH just before `10=`.
- **10 CheckSum** always comes last. It is the sum of every byte before `10=`, mod 256, written as exactly 3 digits (`007`).
- Field order matters in FIX, which is why `Message.Fields` is a slice, not a map.

You implement `Encode`, `checksum` and `Parse`.

## Stage 2: Framing (`fix/message.go`)

TCP gives you a byte stream, not messages: one read can return half a message, or three. You implement `ReadMessage`:

1. Read up to the first SOH: that's `8=...`.
2. Read up to the next SOH: that's `9=n`. Now you know how long the message is.
3. Read exactly `n` more bytes of body.
4. Read the 7-byte trailer `10=xxx<SOH>`.

Once stages 1 and 2 pass, the codec is done.

## Stage 3: Logon and Logout (`session/session.go`)

FIX runs a *session* on top of TCP.

- **Logon (35=A):** the initiator sends it first and proposes **108 HeartBtInt**. The acceptor checks it and replies with its own Logon. Until logon completes, any other message is a protocol violation.
- **Logout (35=5)** is a handshake: one side sends it, the other confirms it, and then the socket closes.

Once stage 3 passes, you can watch a real logon between the two programs:

```bash
go run ./cmd/server
```

```bash
go run ./cmd/client -hb 5
```

## Stage 4: Heartbeats and TestRequest

How do you tell a quiet peer from a dead one?

- If **you** have sent nothing for one interval, send a **Heartbeat (35=0)**.
- If **the peer** has sent nothing for about 1.2 intervals, send a **TestRequest (35=1)** with a **112 TestReqID**. The peer must answer with a Heartbeat that echoes that ID.
- If the peer is still silent after about 2 intervals, it's dead: disconnect.

## Stage 5: Sequence numbers (the heart of FIX)

Each side numbers its outgoing messages **34 MsgSeqNum** 1, 2, 3, … (`Send` already does this). This is what lets FIX promise that no message is lost and none is processed twice.

The receiver checks every incoming number against the one it expects:

| incoming vs expected | meaning | action |
|---|---|---|
| equal | normal | process it, expect +1 |
| higher | messages were lost | send **ResendRequest (35=2)** `7=expected 16=0` |
| lower, `43=Y` | a resend of something you already have | ignore it |
| lower, no `43=Y` | the sessions are out of sync | Logout, disconnect |

When you **receive** a ResendRequest, replay what you sent, keeping the original sequence numbers:

- **Application messages** are resent with **43 PossDupFlag=Y** and **122 OrigSendingTime**. This way the other side can recognise them as copies.
- **Admin messages** (heartbeats and so on) are never resent. Instead, cover each run of them with a **SequenceReset-GapFill** (`35=4 123=Y 36=<next seq>`), which says "skip ahead to here".

Think about it: why must ResendRequest and SequenceReset be handled *before* the gap check?

## Stage 6: Orders (`cmd/server`, `cmd/client`)

Now the business messages.

- The client sends a **NewOrderSingle (35=D)** with these fields:
  - 11 ClOrdID: the client's own order ID
  - 55 Symbol
  - 54 Side: 1 = Buy, 2 = Sell
  - 38 OrderQty
  - 40 OrdType: 2 = Limit
  - 44 Price
  - 60 TransactTime
- The server answers with **ExecutionReports (35=8)**:
  - **New** (`150=0, 39=0`): the order was accepted.
  - **Filled** (`150=F, 39=2`), carrying CumQty 14, LeavesQty 151, LastQty 32, LastPx 31 and AvgPx 6.
  - Or **Rejected** (`150=8, 39=8`) if the order is invalid.

When everything passes, run the server and client again. You should see the client log on, get its orders filled (and one rejected), and log out.

---

## After that: extensions

- **Persist** sequence numbers and sent messages to disk so a reconnect resumes the session instead of resetting it (`141=Y`).
- **Validate messages:** check for required fields and send a Reject (35=3) when one is missing.
- **Handle repeating groups** (e.g. `453 NoPartyIDs`).
- **Add order types:** partial fills, OrderCancelRequest (35=F), a real order book.
- **Interoperate:** connect your client to a QuickFIX/J or quickfixgo acceptor. A real third-party engine is the real test.

Spec: https://www.fixtrading.org/standards/ · Field lookup: https://www.onixs.biz/fix-dictionary/4.4/

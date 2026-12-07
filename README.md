# FIX protocol from scratch (Go)

A minimal FIX 4.4 engine, a **server** (acceptor, a toy broker) and a **client** (initiator, a trader), written without any FIX library so every part of the protocol is visible.

```
fix/       wire format: encode, parse, checksum, stream framing   (layer 1)
session/   session layer: logon, heartbeats, seq nums, resend      (layer 2)
cmd/server acceptor app: fills NewOrderSingle with ExecutionReports (layer 3)
cmd/client initiator app: sends 3 orders, waits for fills, logs out
```

## Run it

```bash
go run ./cmd/server
```

```bash
go run ./cmd/client -hb 5
```

Every message in and out is logged with `|` in place of the SOH byte.

## Suggested reading order

1. **`fix/message.go`: the wire format.** A message is `tag=value` fields separated by SOH (`0x01`).
   - It always starts with `8=FIX.4.4`, then `9=BodyLength`, then `35=MsgType`, and ends with `10=CheckSum`.
   - BodyLength counts the bytes from `35=` up to the SOH before `10=`.
   - CheckSum is the sum of all preceding bytes mod 256, written as three digits.
   - `ReadMessage` shows how you frame messages on a TCP byte stream: read `8=`, read `9=n`, then read exactly `n + 7` bytes.
2. **`session/session.go`: the session layer.** This is where FIX gets its reliability.
   - **Logon (35=A):** the initiator sends it first and proposes `HeartBtInt` (108); the acceptor replies with its own Logon.
   - **Sequence numbers (34):** each side numbers its outgoing messages 1, 2, 3, … The receiver checks every number it gets:
     - **too high** means messages are missing, so it sends a ResendRequest (35=2).
     - **too low** without `PossDupFlag` is a fatal error, so it logs out.
   - **Resend:** application messages are re-sent with `43=Y`. Admin messages are skipped with SequenceReset-GapFill (`35=4|123=Y|36=next`).
   - **Liveness:** if you have been quiet for one interval, send a Heartbeat (35=0). If the peer has been silent for about 1.2 intervals, send a TestRequest (35=1); the peer must answer with a Heartbeat that echoes 112. If it stays silent for about 2 intervals, drop the connection.
   - **Logout (35=5):** one side sends it, the other confirms it, and then the TCP connection closes.
3. **`cmd/server`, `cmd/client`: the application layer.**
   - NewOrderSingle (35=D) carries ClOrdID 11, Symbol 55, Side 54, OrderQty 38, OrdType 40 and Price 44.
   - The server answers with ExecutionReports (35=8): first New (`150=0`), then Trade/Filled (`150=F, 39=2`), or Rejected (`150=8`).

## Simplifications (good next exercises)

- **Sequence numbers live in memory** and reset on every connection (`141=Y`). Real engines persist them, along with sent messages, so a reconnect can resume the session and resend what was lost.
- **No data dictionary:** required fields and value types are not validated, and nothing sends a Reject (35=3) or BusinessMessageReject (35=j).
- **No repeating groups** (e.g. `453=NoPartyIDs`): the parser treats every field as flat.
- **One hard-coded counterparty, no TLS, no auth** (Username 553 / Password 554).
- **The matching engine fills every order** at its limit price. You could try partial fills, OrderCancelRequest (35=F), or a real order book.
- **Test resends** by changing the client so it skips a seq number, then watch the ResendRequest and GapFill flow.

Reference: the FIX Trading Community specs at https://www.fixtrading.org/standards/

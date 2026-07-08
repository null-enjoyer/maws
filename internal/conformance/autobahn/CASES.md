# Autobahn Testsuite - Case Catalog (maws conformance reference)

Extracted from `crossbario/autobahn-testsuite` @ `master` (commit `b8a5120`,
2025-11-15), case files under
`autobahntestsuite/autobahntestsuite/case/`. This is the specification the
Go-native conformance harness (`internal/conformance/autobahn`, server/echo
role) reproduces in `cases.go`; the exact test vectors live there. The official
`wstest` Docker run regenerates the same verdict when Docker is available.

Server-role totals: **517 cases** - §1=16, §2=11, §3=7, §4=10, §5=20, §6=145,
§7=37, §9=54, §10=1, §12=90, §13=126. (§8 has no cases.) Without compression the
gate is **§1-10 = 301 cases**; §12/13 (permessage-deflate) cover the rest.

INFORMATIONAL cases (always pass; never gate): **7.1.6, 7.13.1, 7.13.2** (and
the 9.7/9.8 roundtrip-timing group, performance-only).

## Harness semantics

A conformant echo server must:
- echo every received DATA message byte-for-byte with the same opcode/binary flag;
- reply Pong to Ping with identical payload; auto-handle pong (ignore);
- **fail the connection** (send Close with the indicated code, then a TCP drop
  is acceptable) on every protocol / UTF-8 violation.

`chopsize=N` = the frame's octet stream is written to TCP in N-byte chunks
(TCP-level chopping, NOT WS fragmentation) - server must reassemble identically.
`payload_len` tiling: a frame of declared length L from pattern P carries
`P*(L//len(P)) + P[:L%len(P)]`.

Outcome classes for the driver:

| Class | Sections | server initiates close? | acceptable codes | clean handshake required |
|---|---|---|---|---|
| Echo OK / valid | 1, 2(echo), 5(echo), 6(valid), 7.1.1, 7.3.1/3/4/5, 7.7, 9, 10 | no (client closes 1000) | [1000] (empty allowed) | yes |
| Protocol error | 2.5, 3.\*, 4.\*, 5(fail), 7.3.2, 7.3.6, 7.9 | yes (server fails) | [1002] | no (TCP drop ok) |
| Invalid UTF-8 | 6.3, 6.4, 6.x invalid | yes (server must detect) | [1007] | no |
| Mixed close-value | 7.5.1 | n/a | [1002, 1007] | no |
| Informational | 7.1.6, 7.13.1, 7.13.2, 9.7/9.8 | - | varies | always pass |

## Per-section summary

The exact payload bytes for every case are encoded in `cases.go`; this section
records what each group tests and its expected outcome class.

- **§1 Framing (16)** - echo unchanged, then clean 1000. Text (opcode 1) and
  binary (opcode 2) over the size ladder 0, 125, 126, 127, 128, 65535, 65536,
  and 65536 at chopsize=997.
- **§2 Ping/Pong (11)** - pong with identical payload; unsolicited pong ignored;
  ordering preserved across ten pings. **2.5** (control payload >125) -> FAIL 1002.
- **§3 Reserved bits (7)** - any RSV bit set without a negotiated extension ->
  FAIL 1002 (server initiates, unclean ok). Cases ending in a trailing ping echo
  the leading valid frame first, then 1002, no pong.
- **§4 Opcodes (10)** - any reserved opcode -> FAIL 1002. §4.1.x non-control
  reserved (3-7), §4.2.x control reserved (0xB-0xF).
- **§5 Fragmentation (20)** - valid text fragmentation echoes the joined payload
  and closes clean; a fragmented control frame, an orphan continuation, or a new
  data frame where a continuation is required -> FAIL 1002. Interleaved pings
  within a fragmented message are ponged in order.
- **§6 UTF-8 (145)** - valid -> echo + clean 1000; invalid -> FAIL 1007, which the
  server must detect fail-fast (`closedByWrongEndpointIsFatal`: not detecting is
  a hard fail). Covers zero-payload and fragmented valid text (§6.1-6.2),
  fail-fast on a mid-stream invalid continuation (§6.4), the κόσμε prefix ladder
  (§6.6), first/last code points of each UTF-8 length (§6.7/6.9/6.11), overlong
  and 5/6-byte sequences (§6.8/6.10/6.17-6.19), unexpected/missing continuation
  bytes (§6.12/6.14/6.15), impossible bytes 0xFE/0xFF (§6.16), single and paired
  surrogates (§6.20/6.21), and the valid non-characters and specials (§6.22/6.23).
- **§7 Close (37)**
  - **7.1 basic (6)** - close handshake; frames after a Close are ignored, no
    pong after Close. **7.1.6 INFORMATIONAL**.
  - **7.3 payload length (6)** - len0 and code-only clean; a 1-byte (reason-only)
    or over-125 close payload -> 1002/drop.
  - **7.5 payload value (1)** - 7.5.1 invalid-UTF-8 close reason -> 1002 or 1007 / drop.
  - **7.7 valid codes (13)** - 1000-1011 and 3000-4999 sample -> clean, echo NORMAL
    or the same code.
  - **7.9 invalid codes (9)** - 0, 999, 1004, 1005, 1006, 1016, 1100, 2000, 2999
    -> FAIL 1002. (The suite does not test 1012-1015 here.)
  - **7.13 informational (2)** - 7.13.1 code 5000, 7.13.2 code 65535.
- **§9 Limits/Performance (54)** - echo the full message with matching
  opcode+length, then clean 1000. Text/binary over the size ladder up to 16 MiB
  (§9.1/9.2), 4 MiB across a WS-fragment-size ladder (§9.3/9.4), and 1 MiB across
  a chopsize ladder (§9.5/9.6). **§9.7/9.8 roundtrip timing is INFORMATIONAL**
  ((len,count) grid, 1000 messages each; text and binary).
- **§10 Misc (1)** - 10.1.1 a 65536-byte text message the sender auto-fragments
  at 1300 bytes -> server echoes the full message, clean 1000.
- **§12/13 (permessage-deflate gate)** - §12 (90) echoes compressed payloads
  (decompress -> recompress); §13 (126) fuzzes pmd parameter negotiation. The
  reduced `server_max_window_bits` cases (§13.3.\*/13.5.\* server role, **36**)
  are conformantly **declined** with stdlib flate - a clean close, not a failure.

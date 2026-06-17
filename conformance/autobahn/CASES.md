# Autobahn Testsuite — Case Catalog (maws conformance reference)

Extracted from `crossbario/autobahn-testsuite` @ `master` (commit `b8a5120`,
2025-11-15), case files under
`autobahntestsuite/autobahntestsuite/case/`. This is the byte-exact
specification the Go-native conformance harness (`conformance/autobahn`,
server/echo role) reproduces, and the catalog the committed report is checked
against. The official `wstest` Docker run regenerates the same verdict when
Docker is available.

Server-role totals (per gorillax's green archive, same internals): **517
cases** — §1=16, §2=11, §3=7, §4=10, §5=20, §6=145, §7=37, §9=54, §10=1,
§12=90, §13=126. (§8 has no cases.) For M2 (no compression) the gate is
**§1–10 = 301 cases**; §12/13 (pmd) are the M3 gate.

INFORMATIONAL cases (always pass; never gate): **7.1.6, 7.13.1, 7.13.2** (and
the 9.7/9.8 roundtrip-timing group, performance-only).

## Harness semantics

A conformant echo server must:
- echo every received DATA message byte-for-byte with the same opcode/binary flag;
- reply Pong to Ping with identical payload; auto-handle pong (ignore);
- **fail the connection** (send Close with the indicated code, then a TCP drop
  is acceptable) on every protocol / UTF-8 violation.

`chopsize=N` = the frame's octet stream is written to TCP in N-byte chunks
(TCP-level chopping, NOT WS fragmentation) — server must reassemble identically.
`payload_len` tiling: a frame of declared length L from pattern P carries
`P*(L//len(P)) + P[:L%len(P)]`.

Outcome classes for the driver:

| Class | Sections | server initiates close? | acceptable codes | clean handshake required |
|---|---|---|---|---|
| Echo OK / valid | 1, 2(echo), 5(echo), 6(valid), 7.1.1, 7.3.1/3/4/5, 7.7, 9, 10 | no (client closes 1000) | [1000] (empty allowed) | yes |
| Protocol error | 2.5, 3.\*, 4.\*, 5(fail), 7.3.2, 7.3.6, 7.9 | yes (server fails) | [1002] | no (TCP drop ok) |
| Invalid UTF-8 | 6.3, 6.4, 6.x invalid | yes (server must detect) | [1007] | no |
| Mixed close-value | 7.5.1 | n/a | [1002, 1007] | no |
| Informational | 7.1.6, 7.13.1, 7.13.2, 9.7/9.8 | — | varies | always pass |

## §1 Framing (16) — echo unchanged, then clean 1000
- 1.1.x text (opcode 1), payload `"*"`×N; 1.2.x binary (opcode 2), payload `0xFE`×N (1.2.1 empty).
- Size ladder both: **0, 125, 126, 127, 128, 65535, 65536, 65536(chopsize=997)**.

## §2 Ping/Pong (11) — pong identical payload
- 2.1 ping ""; 2.2 ping "Hello, world!"; 2.3 ping binary `00 ff fe fd fc fb 00 ff`; 2.4 ping 125×`FE`.
- **2.5 ping 126×`FE` → FAIL 1002** (control >125), server initiates, requireClean=False.
- 2.6 ping 125×`FE` chopsize=1 → pong (TCP-clean). 2.7/2.8 unsolicited pong (+Close 1000) → nothing.
- 2.9 unsolicited pong then ping "ping payload" → one pong "ping payload".
- 2.10 ten pings "payload-0".."payload-9" → ten pongs in order. 2.11 same chopsize=1.

## §3 Reserved bits (7) — any RSV set w/o extension → FAIL 1002 (server initiates, unclean ok)
- 3.1 text rsv=1 → immediate 1002. 3.2 text(clean)+text rsv=2+ping → echo1, 1002, no pong.
- 3.3 text+text rsv=3+ping sync. 3.4 text+text rsv=4+ping chopsize=1. 3.5 binary rsv=5. 3.6 binary rsv=6. 3.7 close rsv=7.
- (rsv 3-bit field: 1=RSV1,2=RSV2,4=RSV3; 3/5/6/7 set multiple.)

## §4 Opcodes (10) — reserved opcode → FAIL 1002
- 4.1.x non-control reserved 3–7: 4.1.1 op3; 4.1.2 op4 w/payload; 4.1.3 text+op5+ping; 4.1.4 text+op6+ping; 4.1.5 text+op7+ping chopsize=1.
- 4.2.x control reserved 0xB–0xF (11–15): 4.2.1 op11; 4.2.2 op12; 4.2.3 text+op13+ping; 4.2.4 text+op14+ping; 4.2.5 text+op15+ping chopsize=1.
- (Cases ending in ping: echo the leading valid text, then 1002, no pong.)

## §5 Fragmentation (20)
- 5.1 ping(fin0)+cont(fin1) → 1002 (control not fragmentable). 5.2 pong(fin0)+cont(fin1) → 1002.
- 5.3 text(fin0,"fragment1")+cont(fin1,"fragment2") → echo "fragment1fragment2", clean. 5.4 sync, 5.5 chopsize=1.
- 5.6 text(fin0)+Ping+cont(fin1) → pong "ping payload" then echo joined. 5.7 sync, 5.8 chopsize=1.
- 5.9 cont(fin1,...)+text(fin1) → 1002 (nothing to continue). 5.10 sync, 5.11 chopsize=1.
- 5.12 cont(fin0,...)+text(fin1) → 1002. 5.13 sync, 5.14 chopsize=1.
- 5.15 text(fin0,f1)+cont(fin1,f2)+cont(fin0,f3)+text(fin1,f4) → echo "fragment1fragment2" then 1002.
- 5.16 2×[cont(fin0,f1)+text(fin0,f2)+cont(fin1,f3)] → 1002. 5.17 2×[cont(fin1,..)+text(fin0,..)+cont(fin1,..)] → 1002.
- 5.18 text(fin0,f1)+text(fin1,f2) → 1002 (2nd data frame must be opcode 0).
- 5.19 f1(fin0)+f2(cont,fin0)+Ping(p1); 1s; f3+f4(cont,fin0)+Ping(p2)+f5(cont,fin1) → pong p1, pong p2, echo "fragment1..fragment5". 5.20 same all-sync.

## §6 UTF-8 (145) — valid → echo+clean 1000; invalid → FAIL 1007 (server must detect, fail-fast)
`vss` = `cebae1bdb9cf83cebcceb5` (κόσμε). Invalid cases: server initiates Close 1007, unclean ok, `closedByWrongEndpointIsFatal` (not detecting = hard fail).

**6.1 zero-payload fragments (valid):** 6.1.1 text len0; 6.1.2 text(fin0,"")+cont(fin0,"")+cont(fin1,"") echo empty; 6.1.3 ""+"middle frame payload"+"" → echo middle.
**6.2 valid, fragmented:** 6.2.1 "Hello-µ@ßöäüàá-UTF-8!!" = `48656c6c6f2dc2b540c39fc3b6c3a4c3bcc3a0c3a12d5554462d382121`. 6.2.2 split: P1 `48656c6c6f2dc2b540c39fc3b6c3a4`(fin0), P2 `c3bcc3a0c3a12d5554462d382121`(cont fin1). 6.2.3 6.2.1 fragmentSize=1. 6.2.4 κόσμε fragmentSize=1.
**6.3 invalid (fail 1007):** payload `cebae1bdb9cf83cebcceb5eda080656469746564` (κόσμε + surrogate U+D800 `eda080` + "edited"). 6.3.1 unfragmented; 6.3.2 fragmentSize=1.
**6.4 fail-fast (fail 1007):** P1 `cebae1bdb9cf83cebcceb5`(valid), P2 `f4908080`(U+110000 over-range, invalid), P3 `656469746564`. 6.4.1 three frames text/cont/cont; 6.4.2 P1=`PAYLOAD[:12]`,P2=`90`,P3=rest; 6.4.3 like .1 in 3 TCP chops; 6.4.4 like .2 in 3 chops. Expect server reject at P2.

**6.5 valid:** 6.5.1 `68656c6c6f24776f726c64` 6.5.2 `68656c6c6fc2a2776f726c64` 6.5.3 `68656c6c6fe282ac776f726c64` 6.5.4 `68656c6c6ff0a4ada2776f726c64` 6.5.5 `cebae1bdb9cf83cebcceb5`
**6.6 prefixes of κόσμε:** 6.6.1 I `ce`; 6.6.2 V `ceba`; 6.6.3 I `cebae1`; 6.6.4 I `cebae1bd`; 6.6.5 V `cebae1bdb9`; 6.6.6 I `cebae1bdb9cf`; 6.6.7 V `cebae1bdb9cf83`; 6.6.8 I `cebae1bdb9cf83ce`; 6.6.9 V `cebae1bdb9cf83cebc`; 6.6.10 I `cebae1bdb9cf83cebcce`; 6.6.11 V `cebae1bdb9cf83cebcceb5`
**6.7 first of len 1-4 (V):** 6.7.1 `00` 6.7.2 `c280` 6.7.3 `e0a080` 6.7.4 `f0908080`
**6.8 first len 5/6 (I):** 6.8.1 `f888808080` 6.8.2 `fc8480808080`
**6.9 last of len 1-4 (V):** 6.9.1 `7f` 6.9.2 `dfbf` 6.9.3 `efbfbf` 6.9.4 `f48fbfbf`
**6.10 last len 4/5/6 (I):** 6.10.1 `f7bfbfbf` 6.10.2 `fbbfbfbfbf` 6.10.3 `fdbfbfbfbfbf`
**6.11 boundary:** 6.11.1 V `ed9fbf`(U+D7FF) 6.11.2 V `ee8080`(U+E000) 6.11.3 V `efbfbd`(U+FFFD) 6.11.4 V `f48fbfbf`(U+10FFFF) 6.11.5 I `f4908080`(U+110000)
**6.12 unexpected continuation (I):** 6.12.1 `80` 6.12.2 `bf` 6.12.3 `80bf` 6.12.4 `80bf80` 6.12.5 `80bf80bf` 6.12.6 `80bf80bf80` 6.12.7 `80bf80bf80bf` 6.12.8 all 0x80..0xBE: `808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9fa0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbe`
**6.13 lonely start (start byte + 0x20, I):** 6.13.1 0xC0..0xDE each+20 `c020c120...de20`; 6.13.2 0xE0..0xEE each+20; 6.13.3 0xF0..0xF6 each+20; 6.13.4 0xF8..0xFA each+20 `f820f920fa20`; 6.13.5 `fc20`
**6.14 missing last continuation (I):** 6.14.1 `c0` 6.14.2 `e080` 6.14.3 `f08080` 6.14.4 `f8808080` 6.14.5 `fc80808080` 6.14.6 `df` 6.14.7 `efbf` 6.14.8 `f7bfbf` 6.14.9 `fbbfbfbf` 6.14.10 `fdbfbfbfbf`
**6.15 concat of 6.14 (I):** 6.15.1 `c0e080f08080f8808080fc80808080dfefbff7bfbffbbfbfbffdbfbfbfbf`
**6.16 impossible (I):** 6.16.1 `fe` 6.16.2 `ff` 6.16.3 `fefeffff`
**6.17 overlong `/` (I):** 6.17.1 `c0af` 6.17.2 `e080af` 6.17.3 `f08080af` 6.17.4 `f8808080af` 6.17.5 `fc80808080af`
**6.18 max overlong (I):** 6.18.1 `c1bf` 6.18.2 `e09fbf` 6.18.3 `f08fbfbf` 6.18.4 `f887bfbfbf` 6.18.5 `fc83bfbfbfbf`
**6.19 overlong NUL (I):** 6.19.1 `c080` 6.19.2 `e08080` 6.19.3 `f0808080` 6.19.4 `f880808080` 6.19.5 `fc8080808080`
**6.20 single surrogates (I):** 6.20.1 `eda080` 6.20.2 `edadbf` 6.20.3 `edae80` 6.20.4 `edafbf` 6.20.5 `edb080` 6.20.6 `edbe80` 6.20.7 `edbfbf`
**6.21 paired surrogates (I):** 6.21.1 `eda080edb080` 6.21.2 `eda080edbfbf` 6.21.3 `edadbfedb080` 6.21.4 `edadbfedbfbf` 6.21.5 `edae80edb080` 6.21.6 `edae80edbfbf` 6.21.7 `edafbfedb080` 6.21.8 `edafbfedbfbf`
**6.22 non-characters (VALID, 34):** `efbfbe efbfbf f09fbfbe f09fbfbf f0afbfbe f0afbfbf f0bfbfbe f0bfbfbf f18fbfbe f18fbfbf f19fbfbe f19fbfbf f1afbfbe f1afbfbf f1bfbfbe f1bfbfbf f28fbfbe f28fbfbf f29fbfbe f29fbfbf f2afbfbe f2afbfbf f2bfbfbe f2bfbfbf f38fbfbe f38fbfbf f39fbfbe f39fbfbf f3afbfbe f3afbfbf f3bfbfbe f3bfbfbf f48fbfbe f48fbfbf`
**6.23 specials (V):** `efbfb9 efbfba efbfbb efbfbc efbfbd efbfbe efbfbf`

## §7 Close (37)
**7.1 basic (6):** 7.1.1 text "Hello World!" then client Close 1000 → echo, clean. 7.1.2 Close(1000)+Close() → clean, 2nd ignored. 7.1.3 Close(1000)+Ping → clean, NO pong. 7.1.4 Close(1000)+text → clean, ignored. 7.1.5 text(fin0,"fragment1")+Close(1000)+cont(fin1,"fragment2") → clean. **7.1.6 INFORMATIONAL** (256KiB text + text + Close + Ping).
**7.3 payload length (6):** 7.3.1 len0 → clean 1000. **7.3.2 len1 (reason byte only) → 1002/drop.** 7.3.3 code1000 → clean. 7.3.4 1000+"Hello World!" → clean. 7.3.5 1000+`"*"`×123 (max reason) → clean. **7.3.6 1000+`"*"`×124 (payload 126) → 1002/drop.**
**7.5 payload value (1):** 7.5.1 Close 1000 + invalid-UTF-8 reason `cebae1bdb9cf83cebcceb5eda080656469746564` → 1002 or 1007 / drop.
**7.7 valid codes (13) → clean, echo NORMAL or same code:** 1000,1001,1002,1003,1007,1008,1009,1010,1011,3000,3999,4000,4999 (cases 7.7.1..7.7.13).
**7.9 invalid codes (9) → FAIL 1002:** 0,999,1004,1005,1006,1016,1100,2000,2999 (cases 7.9.1..7.9.9). NB suite does NOT test 1012–1015 here.
**7.13 informational (2):** 7.13.1 code 5000 INFORMATIONAL; 7.13.2 code 65535 INFORMATIONAL.

## §9 Limits/Performance (54) — echo full message, matching opcode+length, clean 1000
- 9.1.x text pattern `"BAsd7&jh23"` tiled: 64KiB,256KiB,1MiB,4MiB,8MiB,16MiB. 9.2.x binary pattern `00 fe 23 fa f0` tiled: same ladder.
- 9.3.x text 4MiB of `"*"`, WS fragsize 64,256,1K,4K,16K,64K,256K,1M,4M (9). 9.4.x binary 4MiB of `FE`, same fragsize ladder (9).
- 9.5.x 1MiB text, chopsize 64,128,256,512,1024,2048 (6). 9.6.x 1MiB binary, same chopsize ladder (6).
- 9.7.x/9.8.x roundtrip timing (INFORMATIONAL): tests (len,count) = (0,1000),(16,1000),(64,1000),(256,1000),(1024,1000),(4096,1000); 9.7 text, 9.8 binary. Echo each identically.

## §10 Misc (1)
- 10.1.1 65536-byte text `"*"`×65536, sender autoFragmentSize=1300 → server echoes full message, clean 1000.

## §12/13 (pmd, M3 gate) — see CASES-pmd notes
- §12 (90): permessage-deflate compressed payloads, echo decompressed-then-recompressed. §13 (126): pmd parameter negotiation; reduced `server_max_window_bits` cases (13.3.\*/13.5.\* server role, 36) are conformantly **UNIMPLEMENTED** (declined) with stdlib flate — clean close, not a failure.

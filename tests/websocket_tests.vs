package websocket_tests

import "websocket"
import {
    WebSocket, Message, Text, CloseCode, CloseInfo, ErrorKind, Connection, Event, Role,
    Opcode, FrameHeader, ServerConfig, ClientConfig, KeepAlive,
    parseFrameHeader, encodeFrameHeader, applyMask, acceptKey, isUpgrade,
    DEFAULT_MAX_MESSAGE_BYTES,
} from "websocket"
import testing from "websocket/testing"
import "http"
import { Request, Response, StatusCode } from "http"
import { Bytes, ByteBuffer } from "bytes"
import { TcpListener } from "net"
import { Duration } from "time"
import { Arc, Mutex } from "sync"
import "io"
import "task"
import "time"
import tls from "tls"
import tlstesting from "tls/testing"

// --- 1. Codec ---

@test
func acceptKeyMatchesRfc6455() {
    // RFC 6455 section 1.3.
    assertEq(acceptKey("dGhlIHNhbXBsZSBub25jZQ=="), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")
}

@test
func frameHeadersRoundTripAtEveryLengthEncoding() {
    let lengths: [uint64; 7] = [0, 1, 125, 126, 65535, 65536, 1 << 40]
    for len in lengths.iter() {
        for masked in [false, true].iter() {
            var h = FrameHeader.new(Opcode.Binary, *len)
            if *masked { h.mask = Some([1, 2, 3, 4]) }
            var out = ByteBuffer.new()
            encodeFrameHeader(&mut out, &h)
            assertEq(out.len(), h.encodedLen())
            let (parsed, used) = parseFrameHeader(out.asSlice()).unwrap().unwrap()
            assertEq(parsed, h)
            assertEq(used, out.len())
            // Every strict prefix is "not yet".
            var i: uint = 0
            while i < out.len() {
                assert(parseFrameHeader(&out.asSlice()[..i]).unwrap().isNone())
                i += 1
            }
        }
    }
}

@test
func frameHeaderRejectsWhatRfc6455Forbids() {
    assertEq(parseFrameHeader(&[0x83, 0x00]).unwrapErr().kind(), ErrorKind.Protocol)        // reserved opcode 3
    assertEq(parseFrameHeader(&[0x09, 0x00]).unwrapErr().kind(), ErrorKind.Protocol)        // fragmented ping
    assertEq(parseFrameHeader(&[0x89, 0x7E, 0x00, 0x7E]).unwrapErr().kind(), ErrorKind.Protocol)  // 126-byte ping
    let huge: [uint8; 10] = [0x82, 0x7F, 0x80, 0, 0, 0, 0, 0, 0, 0]
    assertEq(parseFrameHeader(&huge).unwrapErr().kind(), ErrorKind.Protocol)                // top length bit
}

@test
func maskingMatchesTheBytewiseDefinition() {
    let key: [uint8; 4] = [0x37, 0xfa, 0x21, 0x3d]
    var n: uint = 0
    while n < 40 {
        var data: Vec<uint8> = Vec.new()
        var i: uint = 0
        while i < n { data.push((i * 7 + 3) as uint8); i += 1 }
        var fast = data.clone()
        applyMask(key, fast.asMutSlice())
        i = 0
        while i < n {
            assertEq(fast[i], data[i] ^ key[i % 4])
            i += 1
        }
        applyMask(key, fast.asMutSlice())
        assertEq(fast, data)
        n += 1
    }
}

// --- 2. The sans-I/O connection ---

/// A client frame: masked, as a server must receive it.
func clientFrame(opcode: Opcode, fin: bool, payload: &[uint8]) -> ByteBuffer {
    var h = FrameHeader.new(opcode, payload.len() as uint64)
    h.fin = fin
    h.mask = Some([9, 8, 7, 6])
    var out = ByteBuffer.new()
    encodeFrameHeader(&mut out, &h)
    let start = out.len()
    out.extendFromSlice(payload)
    applyMask([9, 8, 7, 6], &mut out.asMutSlice()[start..])
    out
}

@test
func connectionReassemblesFragmentsAndChecksUtf8AsItGoes() {
    var conn = Connection.new(Role.Server, DEFAULT_MAX_MESSAGE_BYTES)
    // "héllo" with the two bytes of é split across frames, a ping in between.
    let text = "héllo".asBytes()
    var input = clientFrame(Opcode.Text, false, &text[..2])
    input.extendFromSlice(clientFrame(Opcode.Ping, true, "p".asBytes()).asSlice())
    input.extendFromSlice(clientFrame(Opcode.Continuation, true, &text[2..]).asSlice())
    // Feed one byte at a time: frames are only consumed whole.
    var buf = ByteBuffer.new()
    for b in input.asSlice().iter() {
        buf.push(*b)
        conn.receive(&mut buf).unwrap()
    }
    match conn.nextEvent() {
        Some(Event.Ping(p)) => assertEq(p.asSlice(), "p".asBytes())
        _ => panic("expected the ping first")
    }
    match conn.nextEvent() {
        Some(Event.Message(m)) => assertEq(m, Message.text("héllo"))
        _ => panic("expected the message")
    }
    assert(conn.hasOutput())   // the pong

    // Bad UTF-8 fails on the first fragment, without waiting for the end.
    var bad = Connection.new(Role.Server, DEFAULT_MAX_MESSAGE_BYTES)
    var badInput = clientFrame(Opcode.Text, false, &[0x61, 0xff])
    assertEq(bad.receive(&mut badInput).unwrapErr().kind(), ErrorKind.InvalidUtf8)
    assertEq(bad.closeInfo().unwrap().code(), CloseCode.INVALID_PAYLOAD)
    assert(bad.hasOutput())    // the close frame with 1007
}

@test
func connectionEnforcesRolesLimitsAndTheCloseHandshake() {
    // An unmasked frame from a client.
    var server = Connection.new(Role.Server, DEFAULT_MAX_MESSAGE_BYTES)
    var unmasked = ByteBuffer.new()
    encodeFrameHeader(&mut unmasked, &FrameHeader.new(Opcode.Text, 0))
    assertEq(server.receive(&mut unmasked).unwrapErr().kind(), ErrorKind.Protocol)

    // Over the limit: refused from the header, before the payload arrives.
    var small = Connection.new(Role.Server, 10)
    var big = ByteBuffer.new()
    var h = FrameHeader.new(Opcode.Binary, 11)
    h.mask = Some([0, 0, 0, 0])
    encodeFrameHeader(&mut big, &h)
    assertEq(small.receive(&mut big).unwrapErr().kind(), ErrorKind.MessageTooBig)
    assertEq(small.closeInfo().unwrap().code(), CloseCode.MESSAGE_TOO_BIG)

    // The peer closes: we echo its code, and sending is over.
    var conn = Connection.new(Role.Server, DEFAULT_MAX_MESSAGE_BYTES)
    var close = clientFrame(Opcode.Close, true, &[0x0F, 0xA0, 0x62, 0x79, 0x65])   // 4000 "bye"
    conn.receive(&mut close).unwrap()
    match conn.nextEvent() {
        Some(Event.Close(info)) => {
            assertEq(info.code().asUint16(), 4000)
            assertEq(info.reason(), "bye")
            assert(info.byPeer())
        }
        _ => panic("expected the close")
    }
    let out = conn.takeOutput()
    let expected: [uint8; 7] = [0x88, 0x05, 0x0F, 0xA0, 0x62, 0x79, 0x65]
    assertEq(out.asSlice(), &expected[..])
    assert(conn.isClosed())
    assertEq(conn.send(&Message.text("late")).unwrapErr().kind(), ErrorKind.Closed)

    // A close code that may not be sent.
    var c2 = Connection.new(Role.Server, DEFAULT_MAX_MESSAGE_BYTES)
    var bad = clientFrame(Opcode.Close, true, &[0x03, 0xED])   // 1005
    assertEq(c2.receive(&mut bad).unwrapErr().kind(), ErrorKind.Protocol)

    // A client masks what it sends.
    var client = Connection.new(Role.Client, DEFAULT_MAX_MESSAGE_BYTES)
    client.send(&Message.text("hi")).unwrap()
    let sent = client.takeOutput()
    assertEq(sent.asSlice()[0], 0x81)
    assertEq(sent.asSlice()[1], 0x82)   // mask bit, length 2
}

// --- 3. WebSockets over in-memory streams ---

@test
async func pairSendsBothKindsAndClosesCleanly() {
    let (client, server) = testing.pair()
    let echo = task.spawn(async {
        var ws = server
        while let Some(msg) = ws.recv().await.unwrap() {
            ws.send(msg).await.unwrap()
        }
        ws.closeInfo()
    })
    var ws = client
    ws.sendText("hello").await.unwrap()
    assertEq(ws.recv().await.unwrap(), Some(Message.text("hello")))
    var big: Vec<uint8> = Vec.new()
    big.resize(200000, 7)
    ws.sendBinary(Bytes.fromVec(big.clone())).await.unwrap()
    match ws.recv().await.unwrap() {
        Some(Message.Binary(b)) => assertEq(b.asSlice(), big.asSlice())
        other => panic("expected binary, got {:?}", other)
    }
    ws.close(CloseCode.NORMAL, "done").await.unwrap()
    let info = ws.closeInfo().unwrap()
    assertEq(info.code(), CloseCode.NORMAL)
    assert(info.wasClean())
    assert(!info.byPeer())
    let serverSide = echo.await.unwrap()
    assertEq(serverSide.reason(), "done")
    assert(serverSide.byPeer())
    assertEq(ws.sendText("late").await.unwrapErr().kind(), ErrorKind.Closed)
    assertEq(ws.recv().await.unwrap(), None)
}

@test
async func splitSendersShareOneConnection() {
    let (client, server) = testing.pair()
    // The server sends from 4 tasks at once while its receiver echoes.
    let srv = task.spawn(async {
        let (sender, receiver) = server.intoSplit()
        var receiver = receiver
        var handles = Vec.new()
        var t: uint = 0
        while t < 4 {
            let s = sender.clone()
            handles.push(task.spawn(async {
                var i: uint = 0
                while i < 25 {
                    s.sendText(format("task {t} message {i}").asStr()).await.unwrap()
                    i += 1
                }
            }))
            t += 1
        }
        for h in handles { h.await }
        sender.sendText("end").await.unwrap()
        while let Some(_) = receiver.recv().await.unwrap() {}
    })
    var ws = client
    var count: uint = 0
    loop {
        let msg = ws.recv().await.unwrap().unwrap()
        if msg.asText() == Some("end") { break }
        assert(msg.asText().unwrap().startsWith("task "))
        count += 1
    }
    assertEq(count, 100)
    ws.close(CloseCode.NORMAL, "").await.unwrap()
    srv.await
}

async func chatApp(req: Request) -> Response {
    if req.path() == "/echo" {
        return ServerConfig.new()
            .withProtocols(&["v2", "v1"])
            .upgrade(&req, async func(var ws: WebSocket) -> websocket.Result<()> {
                let proto = String.from(ws.protocol().unwrapOr("none"))
                ws.sendText(format("protocol {proto}").asStr()).await?
                while let Some(msg) = ws.recv().await? {
                    ws.send(msg).await?
                }
                Ok(())
            })
    }
    if req.path() == "/fail" {
        return websocket.upgrade(&req, async func(ws: WebSocket) -> websocket.Result<()> {
            Err(websocket.Error.new(ErrorKind.Protocol, "the session failed"))
        })
    }
    if req.path() == "/strict" {
        return ServerConfig.new()
            .withAllowedOrigins(&["https://*.example.com"])
            .upgrade(&req, async func(ws: WebSocket) -> websocket.Result<()> { Ok(()) })
    }
    Response.notFound()
}

@test
async func upgradeThroughHttpNegotiatesAndRefuses() {
    // Subprotocols: the server's preference among what the client offered.
    var ws = testing.connectWith(chatApp, "/echo", ClientConfig.new().withProtocols(&["v1", "v2"])).await.unwrap()
    assertEq(ws.protocol(), Some("v2"))
    assertEq(ws.recv().await.unwrap(), Some(Message.text("protocol v2")))
    ws.sendText("ping?").await.unwrap()
    assertEq(ws.recv().await.unwrap(), Some(Message.text("ping?")))
    ws.close(CloseCode.NORMAL, "").await.unwrap()

    // No protocol in common: the connection opens without one.
    var plain = testing.connect(chatApp, "/echo").await.unwrap()
    assertEq(plain.protocol(), None)
    assertEq(plain.recv().await.unwrap(), Some(Message.text("protocol none")))
    plain.close(CloseCode.NORMAL, "").await.unwrap()

    // A session that returns an error closes with 1011.
    var failing = testing.connect(chatApp, "/fail").await.unwrap()
    assertEq(failing.recv().await.unwrap(), None)
    assertEq(failing.closeInfo().unwrap().code(), CloseCode.INTERNAL_ERROR)

    // Not a WebSocket route: the server's response comes back in the error.
    let missing = testing.connect(chatApp, "/nowhere").await.unwrapErr()
    assertEq(missing.kind(), ErrorKind.Rejected)
    assertEq(missing.response().unwrap().status(), StatusCode.NOT_FOUND)

    // Origins: other sites are refused with 403; matching ones and
    // non-browsers get in.
    let evil = testing.connectWith(chatApp, "/strict", ClientConfig.new().withOrigin("https://evil.test")).await.unwrapErr()
    assertEq(evil.response().unwrap().status(), StatusCode.FORBIDDEN)
    var good = testing.connectWith(chatApp, "/strict", ClientConfig.new().withOrigin("https://app.example.com")).await.unwrap()
    assertEq(good.recv().await.unwrap(), None)
    var noOrigin = testing.connect(chatApp, "/strict").await.unwrap()
    assertEq(noOrigin.recv().await.unwrap(), None)
}

@test
func upgradeRefusesPlainRequests() {
    let plain = Request.get("http://h/echo").unwrap()
    assert(!isUpgrade(&plain))
    let res = websocket.upgrade(&plain, async func(ws: WebSocket) -> websocket.Result<()> { Ok(()) })
    assertEq(res.status(), StatusCode.UPGRADE_REQUIRED)
    assertEq(res.header("sec-websocket-version"), Some("13"))

    let noKey = Request.get("http://h/echo").unwrap()
        .withHeader("connection", "keep-alive, Upgrade")
        .withHeader("upgrade", "WebSocket")
        .withHeader("sec-websocket-version", "13")
    assert(isUpgrade(&noKey))
    assertEq(websocket.upgrade(&noKey, async func(ws: WebSocket) -> websocket.Result<()> { Ok(()) }).status(), StatusCode.BAD_REQUEST)

    let ok = noKey.withHeader("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
    let accepted = websocket.upgrade(&ok, async func(ws: WebSocket) -> websocket.Result<()> { Ok(()) })
    assertEq(accepted.status(), StatusCode.SWITCHING_PROTOCOLS)
    assertEq(accepted.header("sec-websocket-accept"), Some("s3pPLMBiTxaQ9kYGzzhZRbK+xOo="))
    assert(accepted.hasUpgrade())
}

@test
async func keepAliveFindsADeadPeer() {
    // The client never reads, so it never answers pings.
    let fast = KeepAlive.new().withIdle(Duration.fromMillis(30)).withInterval(Duration.fromMillis(20)).withCount(2)
    let (client, server) = testing.pairWith(ClientConfig.new().withKeepAlive(None), ServerConfig.new().withKeepAlive(Some(fast)))
    var ws = server
    let err = ws.recv().await.unwrapErr()
    assertEq(err.kind(), ErrorKind.TimedOut)
    assertEq(ws.closeInfo().unwrap().code(), CloseCode.ABNORMAL)
    let _ = client
}

@test
async func droppedTransportIsAbnormal() {
    let (client, server) = testing.pair()
    var ws = server
    drop(client)
    let err = ws.recv().await.unwrapErr()
    assertEq(err.kind(), ErrorKind.ClosedAbnormally)
}

// --- 4. Real sockets ---

/// Relays every message to every connected client.
struct Room {
    members: Mutex<Vec<websocket.Sender>>
}

async func roomHandler(req: Request, room: Arc<Room>) -> Response {
    websocket.upgrade(&req, async func(ws: WebSocket) -> websocket.Result<()> {
        let (sender, receiver) = ws.intoSplit()
        var receiver = receiver
        room.members.lock().push(sender.clone())
        sender.sendText("joined").await?
        while let Some(msg) = receiver.recv().await? {
            let members = room.members.lock().clone()
            for m in members.iter() {
                let _ = m.send(msg.clone()).await
            }
        }
        Ok(())
    })
}

@test
async func chatOverTcpBroadcastsThroughClonedSenders() {
    let room = Arc.new(Room { members: Mutex.new(Vec.new()) })
    let listener = TcpListener.bind("127.0.0.1:0").await.unwrap()
    let port = listener.localAddress().unwrap().port()
    let r = room.clone()
    task.spawn(async {
        let _ = http.serveListener(listener, func(req: Request) { roomHandler(req, r.clone()) }).await
    })

    let url = format("ws://127.0.0.1:{port}/chat")
    var alice = websocket.connect(url.asStr()).await.unwrap()
    var bob = websocket.connect(url.asStr()).await.unwrap()
    // Both are in the room once each has had its "joined" back.
    assertEq(alice.recv().await.unwrap(), Some(Message.text("joined")))
    assertEq(bob.recv().await.unwrap(), Some(Message.text("joined")))
    alice.sendText("hi bob").await.unwrap()
    assertEq(bob.recv().await.unwrap(), Some(Message.text("hi bob")))
    assertEq(alice.recv().await.unwrap(), Some(Message.text("hi bob")))
    alice.close(CloseCode.GOING_AWAY, "").await.unwrap()
    bob.close(CloseCode.NORMAL, "").await.unwrap()
    assert(alice.closeInfo().unwrap().wasClean())
}

@test
async func wssOverTls() {
    let ca = tlstesting.Authority.new()
    let listener = TcpListener.bind("127.0.0.1:0").await.unwrap()
    let port = listener.localAddress().unwrap().port()
    let config = tls.ServerConfig.new(ca.issue(&["localhost"]))
    task.spawn(async {
        let _ = http.serveTlsListener(listener, config, chatApp).await
    })
    let client = ClientConfig.new().withTls(tls.ClientConfig.new().withRoots(ca.roots()))
    var ws = websocket.connectWith(format("wss://localhost:{port}/echo").asStr(), client).await.unwrap()
    assert(ws.tls().isSome())
    assertEq(ws.recv().await.unwrap(), Some(Message.text("protocol none")))
    ws.sendText("secret").await.unwrap()
    assertEq(ws.recv().await.unwrap(), Some(Message.text("secret")))
    ws.close(CloseCode.NORMAL, "").await.unwrap()

    // The OS doesn't trust the test CA.
    let untrusted = websocket.connect(format("wss://localhost:{port}/echo").asStr()).await.unwrapErr()
    assertEq(untrusted.kind(), ErrorKind.Tls)
}

@test
func badUrlsAreRefusedBeforeConnecting() {
    assertEq(websocket.connectBlocking("ftp://example.com/").unwrapErr().kind(), ErrorKind.InvalidUrl)
    assertEq(websocket.connectBlocking("ws://example.com/#frag").unwrapErr().kind(), ErrorKind.InvalidUrl)
    assertEq(websocket.connectBlocking("not a url").unwrapErr().kind(), ErrorKind.InvalidUrl)
}

# websocket

Official WebSocket package for [Vertex](https://github.com/vertex-language/vertex): RFC 6455 client and server on top of [`http`](https://github.com/vertex-language/http) and [`tls`](https://github.com/vertex-language/tls).

- **A route in your `http` server.** `websocket.upgrade(&req, session)` returns a `Response`, so routing, auth and TLS stay where they are. Sessions run in the connection's own task, on the same core under `http.serve`'s thread-per-core server.
- **Messages, not frames.** `while let Some(msg) = ws.recv().await?` is the whole read loop. Pings, pongs, fragments and the close handshake are handled for you.
- **Safe by default.** A 16 MiB message limit checked before buffering, an `Origin` check against cross-site hijacking, keepalive pings, and UTF-8 validation as fragments arrive.
- **Full duplex without a background task.** `intoSplit()` gives a `Sender` any number of tasks can clone and a `Receiver`; each message goes out whole.
- **Sans-I/O core.** `Connection` turns bytes into events and messages into bytes with no sockets, for tests, fuzzing and your own transports. Masking runs 8 bytes at a time.

---

## Installation

Install Vertex, if you haven't yet:

```bash
curl -fsSL https://vertex-language.github.io/install.sh | sh
```

On Windows, run it in [WSL](https://learn.microsoft.com/windows/wsl/install) for now: Vertex can't link programs on Windows yet.

Then add `websocket` to your module:

```bash
vertex add websocket --git https://github.com/vertex-language/websocket
```

---

## Run the examples

The programs in [`examples/`](examples) build against this checkout. From the repo root:

```bash
vertex run ./examples/chat               # a chat server and its clients in one program
vertex run ./examples/echo-server        # serves ws://127.0.0.1:8080/ws until Ctrl-C
vertex run ./examples/client -- ws://127.0.0.1:8080/ws hello world
vertex run ./examples/blocking-client -- ws://127.0.0.1:8080/ws
```

| Example | Shows |
| --- | --- |
| `chat` | `intoSplit`, cloned `Sender`s in a shared room, shared state in an `http` handler |
| `echo-server` | `websocket.upgrade` in a router on `http.serve` |
| `client` | `websocket.connect`, sending and receiving, `close` and `closeInfo` |
| `blocking-client` | the same without async |

---

## Examples

### Echo server

```vertex
package main

import "http"
import "websocket"
import { Request, Response } from "http"
import { WebSocket } from "websocket"

async func echo(var ws: WebSocket) -> websocket.Result<()> {
    while let Some(msg) = ws.recv().await? {
        ws.send(msg).await?
    }
    Ok(())   // the client closed cleanly
}

async func app(req: Request) -> Response {
    match req.path() {
        "/ws" => websocket.upgrade(&req, echo)
        _ => Response.notFound()
    }
}

async func main() -> Result<(), http.Error> {
    http.serve(":8080", app).await
}
```

`upgrade` always returns a `Response`: a `101` that runs the session, `426 Upgrade Required` for a plain GET, `400` for a bad handshake, or `403` for a forbidden `Origin`. When the session returns, the connection closes with code 1000, or 1011 if it returned an error.

### Settings, subprotocols and the request

`upgrade` borrows the request, so read what the session needs first:

```vertex
async func app(req: Request) -> Response {
    let Some(user) = auth.userFrom(&req) else {
        return Response.new(StatusCode.UNAUTHORIZED)
    }
    ServerConfig.new()
        .withProtocols(&["chat.v2", "chat.v1"])    // the server's order wins
        .withAllowedOrigins(&["https://app.example.com"])
        .withMaxMessageBytes(64 * 1024)
        .upgrade(&req, async func(ws: WebSocket) -> websocket.Result<()> {
            session(ws, user).await
        })
}
```

`ws.protocol()` says which subprotocol was agreed. Build the `ServerConfig` once and share it: it's an `Arc` inside.

### Client

```vertex
import "websocket"
import { CloseCode, Message } from "websocket"

var ws = websocket.connect("wss://echo.example.com/ws").await?
ws.sendText("hello").await?
match ws.recv().await? {
    Some(Message.Text(text)) => println("got {text}")
    Some(Message.Binary(bytes)) => println("{} bytes", bytes.len())
    None => println("server closed: {:?}", ws.closeInfo())
}
ws.close(CloseCode.NORMAL, "done").await?   // Ok if the server already closed
```

`connect` takes `ws://` and `wss://` URLs, and `http://` and `https://` as browsers do. Settings go through `connectWith`:

```vertex
let config = ClientConfig.new()
    .withProtocols(&["graphql-transport-ws"])
    .withHeader("authorization", format("Bearer {token}").asStr())
    .withTls(tls.ClientConfig.new().withRoots(internalRoots))
    .withTimeout(Duration.fromSecs(10))
match websocket.connectWith("wss://api.internal/graphql", config).await {
    Ok(ws) => { /* … */ }
    Err(e) if e.kind() == ErrorKind.Rejected => println("refused: {}", e.response().unwrap().status())
    Err(e) => println("{e}")
}
```

### Reading and writing at once: `intoSplit`

```vertex
async func session(ws: WebSocket, room: Arc<Room>) -> websocket.Result<()> {
    let (sender, receiver) = ws.intoSplit()
    var receiver = receiver
    room.join(sender.clone())                 // `Sender` is `Clone + Send`
    while let Some(msg) = receiver.recv().await? {
        room.broadcast(msg).await
    }
    Ok(())
}
```

Share state with an `http` handler by cloning it in a plain function literal, which can be called any number of times:

```vertex
let room = Arc.new(Room.new())
http.serve(":8080", func(req: Request) { app(req, room.clone()) }).await
```

### Blocking client

Every client call has a `…Blocking` form: `websocket.connectBlocking`, `ws.sendTextBlocking`, `ws.recvBlocking`, `ws.closeBlocking`.

### Tests with no sockets

```vertex
import testing from "websocket/testing"

@test
async func echoesText() {
    // A real handshake through `app`, over an `io.duplex`.
    var ws = testing.connect(app, "/ws").await.unwrap()
    ws.sendText("hi").await.unwrap()
    assertEq(ws.recv().await.unwrap(), Some(Message.text("hi")))
}

@test
async func sessionAlone() {
    let (client, server) = testing.pair()     // two connected WebSockets
    task.spawn(async { let _ = echo(server).await })
    // …
}
```

### The sans-I/O core

```vertex
import { Connection, Event, Role, DEFAULT_MAX_MESSAGE_BYTES } from "websocket"

var conn = Connection.new(Role.Server, DEFAULT_MAX_MESSAGE_BYTES)
conn.receive(&mut fromPeer)?            // consumes whole frames, leaves the rest
while let Some(event) = conn.nextEvent() {
    match event {
        Event.Message(msg) => { /* … */ }
        Event.Ping(_) => {}             // the pong is already queued
        Event.Pong(_) => {}
        Event.Close(info) => {}         // the reply is already queued
    }
}
conn.send(&Message.text("hi"))?
conn.transmit(&mut toPeer)              // the bytes to write
```

---

## API reference

### Functions

| Function | Description |
| --- | --- |
| `websocket.upgrade(&req, session)` | Answers a handshake from an `http` handler with `ServerConfig.new()`. |
| `websocket.isUpgrade(&req)` | Whether a request asks for a WebSocket. |
| `websocket.connect(url)`, `connectWith(url, config)` | Connects; `…Blocking` forms too. |
| `acceptKey(clientKey)`, `generateKey()` | Handshake helpers. |

### Types

| Type | Methods |
| --- | --- |
| `WebSocket` | `.recv()`, `.send(msg)`, `.sendText(text)`, `.sendBinary(bytes)`, `.ping(payload)`, `.close(code, reason)`, `.protocol()`, `.tls()`, `.closeInfo()`, `.role()`, `.intoSplit()`; `…Blocking` forms. |
| `Sender` | `Clone + Send`: `.send`, `.sendText`, `.sendBinary`, `.ping`, `.close` (doesn't wait), `.closeInfo()`. |
| `Receiver` | `.recv()`, `.closeInfo()`. |
| `Message` | `Text(Text)`, `Binary(Bytes)`; `Message.text(s)`, `Message.binary(b)`, `.isText()`, `.asText()`, `.asBytes()`, `.intoBytes()`, `.len()`. |
| `Text` | UTF-8 over `Bytes`: `.asStr()`, `.asBytes()`, `.intoBytes()`, `Text.fromBytes(b)`. |
| `CloseCode` | `NORMAL`, `GOING_AWAY`, `PROTOCOL_ERROR`, `UNSUPPORTED_DATA`, `NO_STATUS`, `ABNORMAL`, `INVALID_PAYLOAD`, `POLICY_VIOLATION`, `MESSAGE_TOO_BIG`, `MANDATORY_EXTENSION`, `INTERNAL_ERROR`, `SERVICE_RESTART`, `TRY_AGAIN_LATER`, `BAD_GATEWAY`; `CloseCode.fromUint16(n)`, `.asUint16()`, `.isApplication()`. |
| `CloseInfo` | `.code()`, `.reason()`, `.wasClean()`, `.byPeer()`. |
| `ServerConfig` | `.withProtocols`, `.withAllowedOrigins`, `.withMaxMessageBytes`, `.withKeepAlive`, `.withCloseTimeout`, `.upgrade(&req, session)`, `.accept(io)` (reads the request itself), `.wrap(upgraded, protocol)`. |
| `ClientConfig` | `.withProtocols`, `.withHeader`, `.withOrigin`, `.withTls`, `.withTimeout`, `.withMaxMessageBytes`, `.withKeepAlive`, `.withCloseTimeout`, `.connect(url, io)` (over your own stream), `.wrap(upgraded, protocol)`. |
| `KeepAlive` | `KeepAlive.new()` (idle 30 s, interval 10 s, count 3), `.withIdle`, `.withInterval`, `.withCount`. |
| `Connection`, `Event`, `Role` | The sans-I/O core. |
| `Opcode`, `FrameHeader`, `parseFrameHeader`, `encodeFrameHeader`, `applyMask` | The frame codec. |

### Errors

`websocket.Result<T>` is `Result<T, websocket.Error>`. `Error` has `.kind()`, `.message()`, `.ioError()`, `.httpError()`, `.tlsError()` and `.response()` (for `Rejected`). `ErrorKind`: `Io`, `Http`, `Tls`, `InvalidUrl`, `Rejected`, `Handshake`, `Protocol`, `InvalidUtf8`, `MessageTooBig`, `TimedOut`, `ClosedAbnormally`, `Closed`.

---

## Defaults

- 16 MiB per message, fragments counted together, refused from the frame header before the payload is buffered.
- Keepalive on for both sides: after 30 s with nothing read, ping every 10 s; three unanswered pings close the connection with `TimedOut`. Pings go out while a task waits in `recv`.
- Browsers (which send `Origin`) must come from the request's `Host` unless `withAllowedOrigins` says otherwise; clients without `Origin` are allowed.
- The close handshake waits 5 s for the peer, then drops the connection. The peer's close frame is echoed, code and reason.
- Never: unmasked client frames, masked server frames, reserved bits or opcodes, control frames over 125 bytes, bad UTF-8, redirects on the handshake.

Not yet: `permessage-deflate`, `AsyncIterator` on `WebSocket`, streaming a single huge message, and WebSockets over HTTP/2.

---

## Testing

```bash
vertex test
```

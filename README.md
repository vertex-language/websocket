# websocket

RFC 6455 WebSocket client, server, and sans-I/O frame engine for [Vertex](https://github.com/vertex-language/vertex), built on [`http`](https://github.com/vertex-language/http) and [`tls`](https://github.com/vertex-language/tls).

## Installation

Install [Vertex](https://github.com/vertex-language/vertex) if you haven't yet:

```bash
# Linux and macOS
curl -fsSL https://vertex-language.github.io/install.sh | sh
```

```powershell
# Windows (PowerShell)
irm https://vertex-language.github.io/install.ps1 | iex
```

Then add `websocket` to your module:

```bash
vertex add websocket
```

## Usage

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
    Ok(())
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

Or add `websocket` manually in `vs.mod`:

```pkl
deps {
    websocket = "*"
}
```

### Client

Connect to `ws://` or `wss://` endpoints with `websocket.connect` (or `connectWith` for custom subprotocols, headers, TLS roots, and timeouts; every client call also has a `…Blocking` counterpart):

```vertex
import "websocket"
import { CloseCode, Message } from "websocket"

async func main() -> websocket.Result<()> {
    var ws = websocket.connect("wss://echo.example.com/ws").await?
    ws.sendText("hello").await?
    match ws.recv().await? {
        Some(Message.Text(text)) => println("got {text}")
        Some(Message.Binary(bytes)) => println("{} bytes", bytes.len())
        None => println("server closed: {:?}", ws.closeInfo())
    }
    ws.close(CloseCode.NORMAL, "done").await?
    Ok(())
}
```

### Full Duplex with `intoSplit` and Socketless Tests

Split a `WebSocket` into a cloneable `Sender` and a `Receiver` for broadcast rooms, and test handlers over `io.duplex` with `websocket/testing`:

```vertex
import testing from "websocket/testing"
import { Message } from "websocket"

@test
async func echoesText() {
    var ws = testing.connect(app, "/ws").await.unwrap()
    ws.sendText("hi").await.unwrap()
    assertEq(ws.recv().await.unwrap(), Some(Message.text("hi")))
}
```

## Packages

- `websocket` — `upgrade`, `connect`, `connectWith`, `WebSocket`, `Sender`, `Receiver`, `Message`, `ServerConfig`, `ClientConfig`, and sans-I/O `Connection`.
- `websocket/testing` — in-memory `connect` and `pair` helpers for testing WebSocket routes without sockets.

## Examples

```bash
vertex run ./examples/chat               # a chat server and its clients in one program
vertex run ./examples/echo-server        # serves ws://127.0.0.1:8080/ws until Ctrl-C
vertex run ./examples/client -- ws://127.0.0.1:8080/ws hello world
vertex run ./examples/blocking-client -- ws://127.0.0.1:8080/ws
```

## Testing

```bash
vertex test
```

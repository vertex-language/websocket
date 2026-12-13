// Serves WebSocket echo on ws://127.0.0.1:8080/ws until Ctrl-C, on `http`'s
// thread-per-core server. Try it with `examples/client`, or from a browser
// console: `new WebSocket("ws://127.0.0.1:8080/ws")`.
//
//     vertex run ./examples/echo-server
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
        "/" => Response.fromText("WebSocket echo at /ws\n".toString())
        _ => Response.notFound()
    }
}

async func main() -> Result<(), http.Error> {
    println("echo on ws://127.0.0.1:8080/ws")
    http.serve("127.0.0.1:8080", app).await
}

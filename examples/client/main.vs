// Connects to a WebSocket URL, sends each argument after it as a text
// message, prints the replies, and closes. Start `examples/echo-server`
// first, or pass any ws:// or wss:// URL.
//
//     vertex run ./examples/client -- ws://127.0.0.1:8080/ws hello world
package main

import "env"
import "websocket"
import { CloseCode, Message } from "websocket"

async func main() -> websocket.Result<()> {
    let args = env.args()
    let url = if args.len() > 1 { args[1].clone() } else { "ws://127.0.0.1:8080/ws".toString() }

    var ws = websocket.connect(url.asStr()).await?
    println("connected to {url}")
    var i: uint = 2
    while i < args.len() {
        ws.sendText(args[i].asStr()).await?
        match ws.recv().await? {
            Some(Message.Text(text)) => println("< {text}")
            Some(Message.Binary(bytes)) => println("< {} bytes", bytes.len())
            None => {
                println("the server closed: {:?}", ws.closeInfo())
                return Ok(())
            }
        }
        i += 1
    }
    ws.close(CloseCode.NORMAL, "bye").await?
    println("closed: {:?}", ws.closeInfo().unwrap().code())
    Ok(())
}

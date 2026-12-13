// The client without async: every call has a `…Blocking` form. Start
// `examples/echo-server` first.
//
//     vertex run ./examples/blocking-client -- ws://127.0.0.1:8080/ws
package main

import "env"
import "websocket"
import { CloseCode } from "websocket"

func main() -> websocket.Result<()> {
    let args = env.args()
    let url = if args.len() > 1 { args[1].clone() } else { "ws://127.0.0.1:8080/ws".toString() }

    var ws = websocket.connectBlocking(url.asStr())?
    for word in ["one", "two", "three"].iter() {
        ws.sendTextBlocking(*word)?
        let reply = ws.recvBlocking()?
        println("{word} -> {:?}", reply)
    }
    ws.closeBlocking(CloseCode.NORMAL, "")?
    Ok(())
}

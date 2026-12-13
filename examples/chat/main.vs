// A chat room: every message goes to everyone. The server and three clients
// run in one program, on a free port, then everything shuts down.
//
// Each session splits its WebSocket: the room keeps a clone of the
// `Sender`, and the session loops on its `Receiver`.
//
//     vertex run ./examples/chat
package main

import "http"
import "websocket"
import { Request, Response } from "http"
import { WebSocket, Sender, CloseCode, Message } from "websocket"
import { TcpListener } from "net"
import { Arc, Mutex } from "sync"
import "task"

struct Room {
    members: Mutex<Vec<(string, Sender)>>
}

implement Room {
    func join(&self, name: &string, sender: Sender) {
        self.members.lock().push((String.from(name), sender))
    }

    func leave(&self, name: &string) {
        self.members.lock().retain(func(m: &(string, Sender)) -> bool { m.0.asStr() != name })
    }

    async func broadcast(&self, text: &string) {
        // Copy the list out, so the lock isn't held across sends.
        let members = self.members.lock().clone()
        for (_, sender) in members.iter() {
            let _ = sender.sendText(text).await
        }
    }
}

async func session(ws: WebSocket, name: string, room: Arc<Room>) -> websocket.Result<()> {
    let (sender, receiver) = ws.intoSplit()
    var receiver = receiver
    room.join(name.asStr(), sender)
    room.broadcast(format("* {name} joined").asStr()).await
    while let Some(msg) = receiver.recv().await? {
        if let Some(text) = msg.asText() {
            room.broadcast(format("{name}: {text}").asStr()).await
        }
    }
    room.leave(name.asStr())
    room.broadcast(format("* {name} left").asStr()).await
    Ok(())
}

async func app(req: Request, room: Arc<Room>) -> Response {
    let name = String.from(req.url().query().unwrapOr("anonymous"))
    websocket.upgrade(&req, async func(ws: WebSocket) -> websocket.Result<()> {
        session(ws, name, room).await
    })
}

async func main() -> websocket.Result<()> {
    let room = Arc.new(Room { members: Mutex.new(Vec.new()) })
    let listener = TcpListener.bind("127.0.0.1:0").await?
    let port = listener.localAddress()?.port()
    let r = room.clone()
    task.spawn(async {
        let _ = http.serveListener(listener, func(req: Request) { app(req, r.clone()) }).await
    })

    var ada = websocket.connect(format("ws://127.0.0.1:{port}/?ada").asStr()).await?
    expect(&mut ada, "ada", "* ada joined").await?
    var bob = websocket.connect(format("ws://127.0.0.1:{port}/?bob").asStr()).await?
    expect(&mut bob, "bob", "* bob joined").await?
    expect(&mut ada, "ada", "* bob joined").await?

    ada.sendText("hi bob").await?
    expect(&mut bob, "bob", "ada: hi bob").await?
    bob.sendText("hi ada").await?
    expect(&mut ada, "ada", "bob: hi ada").await?

    bob.close(CloseCode.NORMAL, "").await?
    expect(&mut ada, "ada", "* bob left").await?
    ada.close(CloseCode.NORMAL, "").await?
    println("done")
    Ok(())
}

/// Prints what `who` receives until `line` arrives.
async func expect(ws: &mut WebSocket, who: &string, line: &string) -> websocket.Result<()> {
    loop {
        match ws.recv().await? {
            Some(Message.Text(t)) => {
                println("[{who}] {t}")
                if t.asStr() == line { return Ok(()) }
            }
            Some(_) => {}
            None => return Err(websocket.Error.new(websocket.ErrorKind.Closed, "closed early"))
        }
    }
}

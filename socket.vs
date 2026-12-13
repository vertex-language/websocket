// `WebSocket`, and its halves `Sender` and `Receiver`.
//
// All three are handles to one shared core: the connection (`http.Upgraded`)
// and its sans-I/O `Connection`, behind a `task.Mutex`. There's no
// background task, so a session stays on the core `http.serve` gave it.
//
// The reader holds the lock while it waits for data. A sender bumps
// `writers` and sends a token on `want`; the reader, racing its socket read
// against that token, drops the read (sockets and TLS streams lose nothing
// when a read that hasn't completed is dropped), releases the lock, and waits
// until `writers` is back to 0 before locking again. `task.Mutex` lets anyone
// take a released lock, so that wait is what lets senders in.

package websocket

import "http"
import { Upgraded } from "http"
import { Reader, Writer } from "io"
import "io"
import { Bytes, ByteBuffer } from "bytes"
import { Arc, Mutex as SyncMutex } from "sync"
import { AtomicUint, Ordering } from "sync/atomic"
import "task"
import "time"
import { Duration, Instant } from "time"
import "channel"
import { select2, Either } from "future"
import tls from "tls"
import { Debug, Formatter, Result as FmtResult } from "fmt"

struct Core {
    io: Upgraded
    conn: Connection
    readBuf: ByteBuffer
    /// When something last arrived, and when the last keepalive ping went
    /// out; `pings` counts pings since anything arrived.
    lastRead: Instant
    lastPing: Instant
    pings: uint32
    transportClosed: bool
}

struct Shared {
    core: task.Mutex<Core>
    writers: AtomicUint
    wantTx: channel.Sender<()>
    wantRx: channel.Receiver<()>
    role: Role
    protocol: Option<string>
    tlsInfo: Option<tls.ConnectionInfo>
    keepAlive: Option<KeepAlive>
    closeTimeout: Duration
    closed: SyncMutex<Option<CloseInfo>>
}

/// What one read step under the lock ended with.
enum Step {
    /// `recv` has its answer.
    Done(Result<Option<Message>>)
    /// A sender is waiting: release the lock.
    Yield
}

implement Shared {
    func new(io: Upgraded, role: Role, protocol: Option<string>, maxMessageBytes: uint64, keepAlive: Option<KeepAlive>, closeTimeout: Duration) -> Shared {
        let (wantTx, wantRx) = channel.bounded<()>(1)
        let tlsInfo = io.tls().map(func(i: &tls.ConnectionInfo) -> tls.ConnectionInfo { i.clone() })
        let now = Instant.now()
        Shared {
            core: task.Mutex.new(Core {
                io,
                conn: Connection.new(role, maxMessageBytes),
                readBuf: ByteBuffer.withCapacity(8192),
                lastRead: now,
                lastPing: now,
                pings: 0,
                transportClosed: false,
            }),
            writers: AtomicUint.new(0),
            wantTx,
            wantRx,
            role,
            protocol,
            tlsInfo,
            keepAlive,
            closeTimeout,
            closed: SyncMutex.new(None),
        }
    }

    func record(&self, info: CloseInfo) {
        var slot = self.closed.lock()
        if slot.isNone() {
            *slot = Some(info)
        }
    }

    func closeInfo(&self) -> Option<CloseInfo> { self.closed.lock().clone() }

    async func recv(&self) -> Result<Option<Message>> {
        loop {
            while self.writers.load(Ordering.Acquire) > 0 {
                task.yieldNow().await
            }
            var guard = self.core.lock().await
            match self.step(&mut *guard).await {
                Step.Done(r) => return r
                Step.Yield => {}
            }
        }
    }

    /// Reads and handles frames until a message arrives, the connection
    /// ends, or a sender is waiting.
    async func step(&self, c: &mut Core) -> Step {
        loop {
            while let Some(event) = c.conn.nextEvent() {
                match event {
                    Event.Message(m) => {
                        // Pongs queued with the message go out first.
                        if let Err(e) = self.flush(c).await {
                            return Step.Done(Err(e))
                        }
                        return Step.Done(Ok(Some(m)))
                    }
                    Event.Close(info) => self.record(info)
                    Event.Ping(_) | Event.Pong(_) => {}
                }
            }
            if let Err(e) = self.flush(c).await {
                return Step.Done(Err(e))
            }
            if c.conn.isCloseReceived() || c.conn.isFailed() {
                self.finishTransport(c).await
                return Step.Done(Ok(None))
            }
            if c.transportClosed {
                return Step.Done(Ok(None))
            }
            if self.writers.load(Ordering.Acquire) > 0 {
                return Step.Yield
            }

            let wait = self.keepAliveWait(c)
            let read = c.io.readBuf(&mut c.readBuf)
            let outcome = match wait {
                Some(d) => match select2(select2(read, self.wantRx.recv()), time.sleep(d)).await {
                    Either.Left(Either.Left(r)) => Wake.Read(r)
                    Either.Left(Either.Right(_)) => Wake.Writer
                    Either.Right(_) => Wake.Timer
                }
                None => match select2(read, self.wantRx.recv()).await {
                    Either.Left(r) => Wake.Read(r)
                    Either.Right(_) => Wake.Writer
                }
            }
            match outcome {
                Wake.Read(Ok(0)) => {
                    c.transportClosed = true
                    if c.conn.isCloseReceived() {
                        return Step.Done(Ok(None))
                    }
                    self.record(CloseInfo.new(CloseCode.ABNORMAL, String.new(), false, true))
                    return Step.Done(Err(Error.new(ErrorKind.ClosedAbnormally, "the connection ended without a close frame")))
                }
                Wake.Read(Ok(_)) => {
                    c.lastRead = Instant.now()
                    c.pings = 0
                    if let Err(e) = c.conn.receive(&mut c.readBuf) {
                        // The close frame for the error is queued: send it,
                        // then drop the connection.
                        let _ = self.flush(c).await
                        if let Some(info) = c.conn.closeInfo() {
                            self.record(info.clone())
                        }
                        self.finishTransport(c).await
                        return Step.Done(Err(e))
                    }
                }
                Wake.Read(Err(e)) => {
                    c.transportClosed = true
                    self.record(CloseInfo.new(CloseCode.ABNORMAL, String.new(), false, true))
                    return Step.Done(Err(Error.fromIo(e)))
                }
                Wake.Writer => return Step.Yield
                Wake.Timer => {
                    let Some(ka) = self.keepAlive else { continue }
                    if c.pings >= ka.count() {
                        c.transportClosed = true
                        let _ = c.io.close().await
                        self.record(CloseInfo.new(CloseCode.ABNORMAL, String.new(), false, false))
                        return Step.Done(Err(Error.new(ErrorKind.TimedOut, "no answer to keepalive pings")))
                    }
                    if !c.conn.isCloseSent() {
                        let _ = c.conn.ping(&[])
                    }
                    c.pings += 1
                    c.lastPing = Instant.now()
                }
            }
        }
    }

    /// How long to wait before the next keepalive ping, if keepalive is on.
    func keepAliveWait(&self, c: &Core) -> Option<Duration> {
        let ka = self.keepAlive?
        let due = if c.pings == 0 { ka.idle().saturatingSub(c.lastRead.elapsed()) } else { ka.interval().saturatingSub(c.lastPing.elapsed()) }
        Some(due)
    }

    /// Writes what the connection has queued.
    async func flush(&self, c: &mut Core) -> Result<()> {
        if !c.conn.hasOutput() || c.transportClosed {
            return Ok(())
        }
        let out = c.conn.takeOutput()
        if let Err(e) = c.io.writeAll(out.asSlice()).await {
            c.transportClosed = true
            return Err(Error.fromIo(e))
        }
        if let Err(e) = c.io.flush().await {
            c.transportClosed = true
            return Err(Error.fromIo(e))
        }
        Ok(())
    }

    /// Ends the transport after the close handshake or a failure. The server
    /// closes TCP first (RFC 6455 section 7.1.1); a client waits a little for
    /// the server to.
    async func finishTransport(&self, c: &mut Core) {
        if c.transportClosed {
            return
        }
        c.transportClosed = true
        if self.role == Role.Client && !c.conn.isFailed() {
            var scratch: [uint8; 256] = [0; 256]
            let _ = task.timeout(self.closeTimeout, async {
                loop {
                    match c.io.read(&mut scratch).await {
                        Ok(0) | Err(_) => break
                        Ok(_) => {}
                    }
                }
            }).await
        }
        let _ = c.io.close().await
    }

    /// Runs `op` with the lock, as a writer: the reader steps aside.
    async func write(&self, msg: Option<&Message>, ping: Option<&[uint8]>, close: Option<(CloseCode, &string)>) -> Result<()> {
        self.writers.fetchAdd(1, Ordering.AcqRel)
        let _ = self.wantTx.trySend(())
        let result = {
            var guard = self.core.lock().await
            let c = &mut *guard
            if c.transportClosed && close.isNone() {
                Err(Error.new(ErrorKind.Closed, "the WebSocket is closed"))
            } else {
                let queued = match (msg, ping, close) {
                    (Some(m), _, _) => c.conn.send(m)
                    (_, Some(p), _) => c.conn.ping(p)
                    (_, _, Some((code, reason))) => c.conn.close(code, reason)
                    _ => Ok(())
                }
                match queued {
                    Ok(()) => self.flush(c).await
                    Err(e) => Err(e)
                }
            }
        }
        self.writers.fetchSub(1, Ordering.AcqRel)
        result
    }

    /// Starts the close handshake and waits for the reply, discarding
    /// messages that arrive meanwhile, up to the close timeout.
    async func closeAndWait(&self, code: CloseCode, reason: &string) -> Result<()> {
        self.write(None, None, Some((code, reason))).await?
        let finished = task.timeout(self.closeTimeout, async {
            loop {
                match self.recv().await {
                    Ok(Some(_)) => {}
                    Ok(None) => break
                    Err(_) => break
                }
            }
        }).await
        if finished.isErr() {
            var guard = self.core.lock().await
            let c = &mut *guard
            if !c.transportClosed {
                c.transportClosed = true
                let _ = c.io.close().await
            }
            self.record(CloseInfo.new(code, String.from(reason), false, false))
        }
        Ok(())
    }
}

enum Wake {
    Read(io.Result<uint>)
    Writer
    Timer
}

/// A WebSocket connection, client or server: send and receive whole
/// messages. Pings are answered, keepalive pings sent and the close handshake
/// done for you.
///
/// ```vertex
/// while let Some(msg) = ws.recv().await? {
///     ws.send(msg).await?
/// }
/// ```
public struct WebSocket {
    shared: Arc<Shared>
}

implement WebSocket {
    internal func new(io: Upgraded, role: Role, protocol: Option<string>, maxMessageBytes: uint64, keepAlive: Option<KeepAlive>, closeTimeout: Duration) -> WebSocket {
        WebSocket { shared: Arc.new(Shared.new(io, role, protocol, maxMessageBytes, keepAlive, closeTimeout)) }
    }

    /// The next message. `Ok(None)` once the connection has closed cleanly,
    /// so `while let Some(msg) = ws.recv().await?` is the whole read loop. A
    /// connection that drops without a close frame is
    /// `ErrorKind.ClosedAbnormally`.
    public async func recv(&mut self) -> Result<Option<Message>> { self.shared.recv().await }

    /// Sends `msg` as one frame, waiting until the socket takes it.
    public async func send(&mut self, msg: Message) -> Result<()> { self.shared.write(Some(&msg), None, None).await }

    public async func sendText(&mut self, text: &string) -> Result<()> {
        let msg = Message.text(text)
        self.shared.write(Some(&msg), None, None).await
    }

    public async func sendBinary(&mut self, bytes: Bytes) -> Result<()> {
        let msg = Message.Binary(bytes)
        self.shared.write(Some(&msg), None, None).await
    }

    /// Sends a ping (at most 125 bytes). The pong is handled by `recv`.
    public async func ping(&mut self, payload: &[uint8]) -> Result<()> { self.shared.write(None, Some(payload), None).await }

    /// Starts the close handshake and waits for the peer's reply, up to the
    /// close timeout. `Ok` if the connection is already closed.
    public async func close(&mut self, code: CloseCode, reason: &string) -> Result<()> {
        self.shared.closeAndWait(code, reason).await
    }

    /// The subprotocol both sides agreed on.
    public func protocol(&self) -> Option<&string> {
        match &self.shared.protocol {
            Some(p) => Some(p.asStr())
            None => None
        }
    }

    public func role(&self) -> Role { self.shared.role }

    /// The TLS details for `wss://` and HTTPS connections.
    public func tls(&self) -> Option<&tls.ConnectionInfo> { self.shared.tlsInfo.asRef() }

    /// How the connection ended, once it has, by either side.
    public func closeInfo(&self) -> Option<CloseInfo> { self.shared.closeInfo() }

    /// Splits into a `Sender`, which any number of tasks can clone and send
    /// through, and the `Receiver`. Each message goes out whole.
    public func intoSplit(self) -> (Sender, Receiver) {
        (Sender { shared: self.shared.clone() }, Receiver { shared: self.shared })
    }

    /// Another handle to the same connection, for the upgrade wrapper.
    internal func handle(&self) -> WebSocket { WebSocket { shared: self.shared.clone() } }

    // Blocking forms, for programs with no async runtime.

    public func recvBlocking(&mut self) -> Result<Option<Message>> { task.blockOn(self.recv()) }
    public func sendBlocking(&mut self, msg: Message) -> Result<()> { task.blockOn(self.send(msg)) }
    public func sendTextBlocking(&mut self, text: &string) -> Result<()> { task.blockOn(self.sendText(text)) }
    public func closeBlocking(&mut self, code: CloseCode, reason: &string) -> Result<()> { task.blockOn(self.close(code, reason)) }
}

/// The sending half of a WebSocket: `Clone + Send`, so many tasks can send.
/// Each message goes out whole, never interleaved with another.
public struct Sender {
    shared: Arc<Shared>
}

implement Sender {
    public async func send(&self, msg: Message) -> Result<()> { self.shared.write(Some(&msg), None, None).await }

    public async func sendText(&self, text: &string) -> Result<()> {
        let msg = Message.text(text)
        self.shared.write(Some(&msg), None, None).await
    }

    public async func sendBinary(&self, bytes: Bytes) -> Result<()> {
        let msg = Message.Binary(bytes)
        self.shared.write(Some(&msg), None, None).await
    }

    public async func ping(&self, payload: &[uint8]) -> Result<()> { self.shared.write(None, Some(payload), None).await }

    /// Sends a close frame without waiting; the `Receiver`'s `recv` returns
    /// `Ok(None)` once the peer replies.
    public async func close(&self, code: CloseCode, reason: &string) -> Result<()> {
        self.shared.write(None, None, Some((code, reason))).await
    }

    public func closeInfo(&self) -> Option<CloseInfo> { self.shared.closeInfo() }
}

implement Clone for Sender {
    func clone(&self) -> Sender { Sender { shared: self.shared.clone() } }
}

/// The receiving half of a WebSocket. It also answers pings and sends
/// keepalive pings, through the shared writer.
public struct Receiver {
    shared: Arc<Shared>
}

implement Receiver {
    public async func recv(&mut self) -> Result<Option<Message>> { self.shared.recv().await }
    public func closeInfo(&self) -> Option<CloseInfo> { self.shared.closeInfo() }
}

implement Debug for WebSocket {
    func fmt(&self, f: &mut Formatter) -> FmtResult {
        f.debugStruct("WebSocket")
            .field("role", &self.shared.role)
            .field("protocol", &self.shared.protocol)
            .field("closeInfo", &self.shared.closeInfo())
            .finish()
    }
}

implement Debug for Sender {
    func fmt(&self, f: &mut Formatter) -> FmtResult {
        f.debugStruct("Sender").field("role", &self.shared.role).finish()
    }
}

implement Debug for Receiver {
    func fmt(&self, f: &mut Formatter) -> FmtResult {
        f.debugStruct("Receiver").field("role", &self.shared.role).finish()
    }
}

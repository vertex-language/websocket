// The sans-I/O WebSocket: `Connection` turns bytes from the peer into
// `Event`s and messages into bytes for the peer, with no sockets. `WebSocket`,
// the tests and fuzzing all drive it.

package websocket

import { Bytes, ByteBuffer } from "bytes"
import { Deque } from "collections"
import { fromUtf8 } from "str"
import "random"

/// Which end of the connection this is. Clients mask what they send;
/// servers must not.
@derive(Clone, Copy, PartialEq, Eq, Debug)
public enum Role {
    Client
    Server
}

/// What arrived from the peer.
public enum Event {
    Message(Message)
    /// A pong is already queued in reply.
    Ping(Bytes)
    Pong(Bytes)
    /// The close handshake: the peer's close frame, or its reply to ours. A
    /// reply to the peer's close is already queued.
    Close(CloseInfo)
}

/// A WebSocket connection after the handshake, without I/O.
///
/// ```vertex
/// var conn = Connection.new(Role.Server, DEFAULT_MAX_MESSAGE_BYTES)
/// conn.receive(&mut fromPeer)?            // consumes whole frames, leaves the rest
/// while let Some(event) = conn.nextEvent() { … }
/// conn.send(&Message.text("hi"))?
/// conn.transmit(&mut toPeer)              // the bytes to write
/// ```
public struct Connection {
    role: Role
    maxMessageBytes: uint64
    events: Deque<Event>
    output: ByteBuffer
    /// The message being reassembled from fragments, and its kind.
    partial: ByteBuffer
    partialKind: Option<Opcode>
    /// How much of `partial` is known to be UTF-8 (text messages).
    utf8Checked: uint
    closeSent: bool
    closeReceived: bool
    closeStartedByUs: bool
    closeInfo: Option<CloseInfo>
    failed: bool
}

implement Connection {
    public func new(role: Role, maxMessageBytes: uint64) -> Connection {
        Connection {
            role,
            maxMessageBytes,
            events: Deque.new(),
            output: ByteBuffer.new(),
            partial: ByteBuffer.new(),
            partialKind: None,
            utf8Checked: 0,
            closeSent: false,
            closeReceived: false,
            closeStartedByUs: false,
            closeInfo: None,
            failed: false,
        }
    }

    public func role(&self) -> Role { self.role }

    /// Consumes every whole frame at the front of `input`, leaving a partial
    /// one for the next call. A frame that breaks the protocol queues a close
    /// frame with the right code (1002, 1007 or 1009) and returns the error;
    /// after that, and after the peer's close frame, input is ignored.
    public func receive(&mut self, input: &mut ByteBuffer) -> Result<()> {
        loop {
            if self.failed || self.closeReceived {
                input.clear()
                return Ok(())
            }
            let (header, headerLen) = match parseFrameHeader(input.asSlice()) {
                Ok(Some(h)) => h
                Ok(None) => return Ok(())
                Err(e) => return self.fail(CloseCode.PROTOCOL_ERROR, e)
            }
            if header.rsv != 0 {
                return self.fail(CloseCode.PROTOCOL_ERROR, Error.new(ErrorKind.Protocol, "reserved bits set with no extension agreed"))
            }
            match (self.role, header.mask.isSome()) {
                (Role.Server, false) => return self.fail(CloseCode.PROTOCOL_ERROR, Error.new(ErrorKind.Protocol, "unmasked frame from the client"))
                (Role.Client, true) => return self.fail(CloseCode.PROTOCOL_ERROR, Error.new(ErrorKind.Protocol, "masked frame from the server"))
                _ => {}
            }
            // Check the size before waiting for the payload, so a peer can't
            // make us buffer more than the limit.
            if !header.opcode.isControl() {
                let soFar = if header.opcode == Opcode.Continuation { self.partial.len() as uint64 } else { 0 }
                if header.payloadLen > self.maxMessageBytes || soFar + header.payloadLen > self.maxMessageBytes {
                    return self.fail(CloseCode.MESSAGE_TOO_BIG, Error.fromString(
                        ErrorKind.MessageTooBig,
                        format("message over the {}-byte limit", self.maxMessageBytes),
                    ))
                }
            }
            let payloadLen = header.payloadLen as uint
            if input.len() < headerLen + payloadLen {
                if input.capacity() < headerLen + payloadLen {
                    input.reserve(headerLen + payloadLen - input.len())
                }
                return Ok(())
            }
            input.advance(headerLen)
            var payload = input.splitTo(payloadLen)
            if let Some(key) = header.mask {
                applyMask(key, payload.asMutSlice())
            }
            self.frame(header, payload)?
        }
    }

    func frame(&mut self, header: FrameHeader, payload: ByteBuffer) -> Result<()> {
        match header.opcode {
            Opcode.Text | Opcode.Binary => {
                if self.partialKind.isSome() {
                    return self.fail(CloseCode.PROTOCOL_ERROR, Error.new(ErrorKind.Protocol, "a new message started before the last one finished"))
                }
                if header.fin {
                    if header.opcode == Opcode.Text {
                        if fromUtf8(payload.asSlice()).isErr() {
                            return self.fail(CloseCode.INVALID_PAYLOAD, Error.new(ErrorKind.InvalidUtf8, "text message isn't UTF-8"))
                        }
                        self.events.pushBack(Event.Message(Message.Text(Text.fromCheckedBytes(payload.freeze()))))
                    } else {
                        self.events.pushBack(Event.Message(Message.Binary(payload.freeze())))
                    }
                    return Ok(())
                }
                self.partialKind = Some(header.opcode)
                self.partial = payload
                self.utf8Checked = 0
                self.checkPartialUtf8()?
            }
            Opcode.Continuation => {
                let Some(kind) = self.partialKind else {
                    return self.fail(CloseCode.PROTOCOL_ERROR, Error.new(ErrorKind.Protocol, "continuation frame with no message to continue"))
                }
                self.partial.extendFromSlice(payload.asSlice())
                self.checkPartialUtf8()?
                if header.fin {
                    // Everything but an unfinished last character was
                    // checked as it arrived.
                    if kind == Opcode.Text && self.utf8Checked != self.partial.len() {
                        return self.fail(CloseCode.INVALID_PAYLOAD, Error.new(ErrorKind.InvalidUtf8, "text message ends inside a character"))
                    }
                    let whole = self.partial.split().freeze()
                    self.partialKind = None
                    self.utf8Checked = 0
                    if kind == Opcode.Text {
                        self.events.pushBack(Event.Message(Message.Text(Text.fromCheckedBytes(whole))))
                    } else {
                        self.events.pushBack(Event.Message(Message.Binary(whole)))
                    }
                }
            }
            Opcode.Ping => {
                let data = payload.freeze()
                if !self.closeSent {
                    self.writeFrame(Opcode.Pong, data.asSlice())
                }
                self.events.pushBack(Event.Ping(data))
            }
            Opcode.Pong => {
                self.events.pushBack(Event.Pong(payload.freeze()))
            }
            Opcode.Close => {
                let body = payload.asSlice()
                let (code, reason) = if body.len() == 0 {
                    (CloseCode.NO_STATUS, String.new())
                } else if body.len() == 1 {
                    return self.fail(CloseCode.PROTOCOL_ERROR, Error.new(ErrorKind.Protocol, "close frame with a 1-byte payload"))
                } else {
                    let code = CloseCode { code: ((body[0] as uint16) << 8) | (body[1] as uint16) }
                    if !code.isSendable() {
                        return self.fail(CloseCode.PROTOCOL_ERROR, Error.fromString(ErrorKind.Protocol, format("invalid close code {}", code.asUint16())))
                    }
                    match fromUtf8(&body[2..]) {
                        Ok(r) => (code, String.from(r))
                        Err(_) => return self.fail(CloseCode.INVALID_PAYLOAD, Error.new(ErrorKind.InvalidUtf8, "close reason isn't UTF-8"))
                    }
                }
                self.closeReceived = true
                if !self.closeSent {
                    // Echo the peer's close frame, code and reason, as
                    // tungstenite and Node's `ws` do.
                    self.writeClose(code, reason.asStr())
                    self.closeSent = true
                }
                let info = CloseInfo.new(code, reason, true, !self.closeStartedByUs)
                self.closeInfo = Some(info.clone())
                self.events.pushBack(Event.Close(info))
            }
        }
        Ok(())
    }

    /// Checks the text reassembled so far, allowing an incomplete character
    /// at the end, so bad UTF-8 fails as soon as it arrives.
    func checkPartialUtf8(&mut self) -> Result<()> {
        if self.partialKind != Some(Opcode.Text) {
            return Ok(())
        }
        let rest = &self.partial.asSlice()[self.utf8Checked..]
        match fromUtf8(rest) {
            Ok(_) => self.utf8Checked = self.partial.len()
            Err(e) => {
                if e.errorLen().isSome() {
                    return self.fail(CloseCode.INVALID_PAYLOAD, Error.new(ErrorKind.InvalidUtf8, "text message isn't UTF-8"))
                }
                self.utf8Checked += e.validUpTo()
            }
        }
        Ok(())
    }

    /// Queues a close frame with `code` and fails the connection with `err`.
    func fail(&mut self, code: CloseCode, err: Error) -> Result<()> {
        if !self.closeSent {
            self.writeClose(code, "")
            self.closeSent = true
            self.closeStartedByUs = true
        }
        self.failed = true
        self.partial.clear()
        self.partialKind = None
        if self.closeInfo.isNone() {
            self.closeInfo = Some(CloseInfo.new(code, String.new(), false, false))
        }
        Err(err)
    }

    /// The next event from `receive`.
    public func nextEvent(&mut self) -> Option<Event> { self.events.popFront() }

    /// Whether events are waiting.
    public func hasEvents(&self) -> bool { !self.events.isEmpty() }

    /// Queues `msg` as one frame.
    public func send(&mut self, msg: &Message) -> Result<()> {
        self.checkOpen()?
        match msg {
            Message.Text(t) => self.writeFrame(Opcode.Text, t.asBytes())
            Message.Binary(b) => self.writeFrame(Opcode.Binary, b.asSlice())
        }
        Ok(())
    }

    /// Queues a ping. The payload is at most 125 bytes.
    public func ping(&mut self, payload: &[uint8]) -> Result<()> {
        self.checkOpen()?
        if payload.len() > MAX_CONTROL_PAYLOAD_BYTES {
            return Err(Error.new(ErrorKind.Protocol, "ping payload over 125 bytes"))
        }
        self.writeFrame(Opcode.Ping, payload)
        Ok(())
    }

    /// Queues an unsolicited pong (RFC 6455 allows them as a heartbeat).
    public func pong(&mut self, payload: &[uint8]) -> Result<()> {
        self.checkOpen()?
        if payload.len() > MAX_CONTROL_PAYLOAD_BYTES {
            return Err(Error.new(ErrorKind.Protocol, "pong payload over 125 bytes"))
        }
        self.writeFrame(Opcode.Pong, payload)
        Ok(())
    }

    /// Starts the close handshake. Does nothing if a close frame was already
    /// sent. `CloseCode.NO_STATUS` sends a close frame with no code; the
    /// reason is at most 123 bytes.
    public func close(&mut self, code: CloseCode, reason: &string) -> Result<()> {
        if self.closeSent {
            return Ok(())
        }
        if code != CloseCode.NO_STATUS && !code.isSendable() {
            return Err(Error.fromString(ErrorKind.Protocol, format("close code {} can't be sent", code.asUint16())))
        }
        if reason.len() > MAX_CONTROL_PAYLOAD_BYTES - 2 {
            return Err(Error.new(ErrorKind.Protocol, "close reason over 123 bytes"))
        }
        self.writeClose(code, reason)
        self.closeSent = true
        self.closeStartedByUs = !self.closeReceived
        Ok(())
    }

    func checkOpen(&self) -> Result<()> {
        if self.closeSent || self.failed {
            return Err(Error.new(ErrorKind.Closed, "the WebSocket is closed"))
        }
        Ok(())
    }

    func writeClose(&mut self, code: CloseCode, reason: &string) {
        if code == CloseCode.NO_STATUS {
            self.writeFrame(Opcode.Close, &[])
            return
        }
        var body: [uint8; 125] = [0; 125]
        body[0] = (code.asUint16() >> 8) as uint8
        body[1] = code.asUint16() as uint8
        let r = reason.asBytes()
        body[2..2 + r.len()].copyFromSlice(r)
        self.writeFrame(Opcode.Close, &body[..2 + r.len()])
    }

    func writeFrame(&mut self, opcode: Opcode, payload: &[uint8]) {
        var header = FrameHeader.new(opcode, payload.len() as uint64)
        if self.role == Role.Client {
            let k = random.u32()
            header.mask = Some([k as uint8, (k >> 8) as uint8, (k >> 16) as uint8, (k >> 24) as uint8])
        }
        self.output.reserve(header.encodedLen() + payload.len())
        encodeFrameHeader(&mut self.output, &header)
        let start = self.output.len()
        self.output.extendFromSlice(payload)
        if let Some(key) = header.mask {
            applyMask(key, &mut self.output.asMutSlice()[start..])
        }
    }

    /// Whether bytes are waiting to be sent.
    public func hasOutput(&self) -> bool { !self.output.isEmpty() }

    /// Appends the bytes waiting to be sent to `out`.
    public func transmit(&mut self, out: &mut ByteBuffer) {
        out.extendFromSlice(self.output.asSlice())
        self.output.clear()
    }

    /// Takes the bytes waiting to be sent, without copying.
    public func takeOutput(&mut self) -> ByteBuffer { self.output.split() }

    public func isCloseSent(&self) -> bool { self.closeSent }
    public func isCloseReceived(&self) -> bool { self.closeReceived }

    /// The close handshake finished, or the connection failed.
    public func isClosed(&self) -> bool { (self.closeSent && self.closeReceived) || self.failed }

    /// The connection failed on a protocol error.
    public func isFailed(&self) -> bool { self.failed }

    /// How the connection ended, once it has.
    public func closeInfo(&self) -> Option<&CloseInfo> { self.closeInfo.asRef() }

    internal func setCloseInfo(&mut self, info: CloseInfo) { self.closeInfo = Some(info) }
}

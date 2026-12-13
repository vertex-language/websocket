// The RFC 6455 frame codec: `Opcode`, `FrameHeader`, `parseFrameHeader`,
// `encodeFrameHeader` and `applyMask`. No I/O; `Connection` builds on it.

package websocket

import { ByteBuffer } from "bytes"
import { readUnaligned, writeUnaligned } from "ptr"

/// The longest frame header: 2 bytes, an 8-byte length and a 4-byte mask.
public const MAX_FRAME_HEADER_BYTES: uint = 14

/// The longest payload of a ping, pong or close frame.
public const MAX_CONTROL_PAYLOAD_BYTES: uint = 125

/// What a frame holds (RFC 6455 section 5.2).
@derive(Clone, Copy, PartialEq, Eq, Debug)
public enum Opcode {
    Continuation
    Text
    Binary
    Close
    Ping
    Pong
}

implement Opcode {
    /// `None` for the reserved opcodes 3–7 and 0xB–0xF.
    public func fromUint8(value: uint8) -> Option<Opcode> {
        match value {
            0x0 => Some(Opcode.Continuation)
            0x1 => Some(Opcode.Text)
            0x2 => Some(Opcode.Binary)
            0x8 => Some(Opcode.Close)
            0x9 => Some(Opcode.Ping)
            0xA => Some(Opcode.Pong)
            _ => None
        }
    }

    public func asUint8(&self) -> uint8 {
        match self {
            Opcode.Continuation => 0x0
            Opcode.Text => 0x1
            Opcode.Binary => 0x2
            Opcode.Close => 0x8
            Opcode.Ping => 0x9
            Opcode.Pong => 0xA
        }
    }

    /// Ping, pong and close.
    public func isControl(&self) -> bool { self.asUint8() >= 0x8 }
}

/// A parsed frame header.
@derive(Clone, Copy, PartialEq, Eq, Debug)
public struct FrameHeader {
    /// The last frame of its message.
    public fin: bool
    /// RSV1–RSV3 as the low three bits; 0 unless an extension is in use.
    public rsv: uint8
    public opcode: Opcode
    /// The masking key: always set from a client, never from a server.
    public mask: Option<[uint8; 4]>
    public payloadLen: uint64
}

implement FrameHeader {
    /// A final, unmasked frame.
    public func new(opcode: Opcode, payloadLen: uint64) -> FrameHeader {
        FrameHeader { fin: true, rsv: 0, opcode, mask: None, payloadLen }
    }

    /// How many bytes `encodeFrameHeader` writes for this header.
    public func encodedLen(&self) -> uint {
        let lenBytes: uint = if self.payloadLen < 126 { 0 } else if self.payloadLen <= 0xFFFF { 2 } else { 8 }
        let maskBytes: uint = if self.mask.isSome() { 4 } else { 0 }
        2 + lenBytes + maskBytes
    }
}

/// Parses the frame header at the front of `buf`. `Ok(None)` until the whole
/// header has arrived; otherwise the header and its length in bytes.
///
/// Rejects reserved opcodes, fragmented or long control frames, and lengths
/// with the top bit set. RSV bits and masking are left to the caller, which
/// knows the extensions and the role.
///
/// ```vertex
/// if let Some((header, used)) = parseFrameHeader(buf.asSlice())? {
///     // the payload is the next `header.payloadLen` bytes after `used`
/// }
/// ```
public func parseFrameHeader(buf: &[uint8]) -> Result<Option<(FrameHeader, uint)>> {
    if buf.len() < 2 {
        return Ok(None)
    }
    let b0 = buf[0]
    let b1 = buf[1]
    let fin = (b0 & 0x80) != 0
    let rsv = (b0 >> 4) & 0x7
    let Some(opcode) = Opcode.fromUint8(b0 & 0x0F) else {
        return Err(Error.fromString(ErrorKind.Protocol, format("reserved opcode {:#x}", b0 & 0x0F)))
    }
    let masked = (b1 & 0x80) != 0
    let len7 = (b1 & 0x7F) as uint64
    var pos: uint = 2
    let payloadLen = if len7 == 126 {
        if buf.len() < pos + 2 {
            return Ok(None)
        }
        let n = ((buf[2] as uint64) << 8) | (buf[3] as uint64)
        pos += 2
        n
    } else if len7 == 127 {
        if buf.len() < pos + 8 {
            return Ok(None)
        }
        var n: uint64 = 0
        var i: uint = 0
        while i < 8 {
            n = (n << 8) | (buf[2 + i] as uint64)
            i += 1
        }
        if (n >> 63) != 0 {
            return Err(Error.new(ErrorKind.Protocol, "frame length has the most significant bit set"))
        }
        pos += 8
        n
    } else {
        len7
    }
    if opcode.isControl() {
        if !fin {
            return Err(Error.new(ErrorKind.Protocol, "fragmented control frame"))
        }
        if payloadLen > MAX_CONTROL_PAYLOAD_BYTES as uint64 {
            return Err(Error.new(ErrorKind.Protocol, "control frame payload over 125 bytes"))
        }
    }
    let mask = if masked {
        if buf.len() < pos + 4 {
            return Ok(None)
        }
        let key: [uint8; 4] = [buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]]
        pos += 4
        Some(key)
    } else {
        None
    }
    Ok(Some((FrameHeader { fin, rsv, opcode, mask, payloadLen }, pos)))
}

/// Appends `header` to `out`, using the shortest length encoding.
public func encodeFrameHeader(out: &mut ByteBuffer, header: &FrameHeader) {
    var b0: uint8 = header.opcode.asUint8() | ((header.rsv & 0x7) << 4)
    if header.fin {
        b0 |= 0x80
    }
    out.push(b0)
    let maskBit: uint8 = if header.mask.isSome() { 0x80 } else { 0 }
    let len = header.payloadLen
    if len < 126 {
        out.push(maskBit | (len as uint8))
    } else if len <= 0xFFFF {
        out.push(maskBit | 126)
        out.push((len >> 8) as uint8)
        out.push(len as uint8)
    } else {
        out.push(maskBit | 127)
        var shift: uint64 = 56
        loop {
            out.push((len >> shift) as uint8)
            if shift == 0 { break }
            shift -= 8
        }
    }
    if let Some(key) = header.mask {
        out.extendFromSlice(&key)
    }
}

/// XORs `bytes` with the masking key, in place; masking and unmasking are the
/// same operation. Works 8 bytes at a time.
public func applyMask(key: [uint8; 4], bytes: &mut [uint8]) {
    let n = bytes.len()
    var i: uint = 0
    if n >= 8 {
        // The key repeated in memory order, as one little-endian word.
        let k32 = (key[0] as uint64) | ((key[1] as uint64) << 8) | ((key[2] as uint64) << 16) | ((key[3] as uint64) << 24)
        let k64 = k32 | (k32 << 32)
        let p = bytes.asMutPtr()
        while i + 8 <= n {
            unsafe {
                let w = p.add(i) as *mut uint64
                writeUnaligned(w, readUnaligned(w as *const uint64) ^ k64)
            }
            i += 8
        }
    }
    while i < n {
        bytes[i] ^= key[i & 3]
        i += 1
    }
}

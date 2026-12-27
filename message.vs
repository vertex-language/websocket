// What a WebSocket carries: `Message` (text or binary), `Text`, and how a
// connection ended: `CloseCode` and `CloseInfo`.

package websocket

import { Bytes } from "bytes"
import { fromUtf8, fromUtf8Unchecked } from "str"
import { Debug, Display, Formatter, Error as FmtError } from "fmt"
import { Result as CoreResult } from "result"

/// UTF-8 text over `Bytes`: checked once when it arrives, then read with no
/// copy. tungstenite's `Utf8Bytes`.
public struct Text {
    bytes: Bytes
}

implement Text {
    /// Checks `bytes` is UTF-8, and gives them back if not.
    public func fromBytes(bytes: Bytes) -> CoreResult<Text, Bytes> {
        if fromUtf8(bytes.asSlice()).isOk() {
            Ok(Text { bytes })
        } else {
            Err(bytes)
        }
    }

    /// `bytes` must be UTF-8.
    internal func fromCheckedBytes(bytes: Bytes) -> Text {
        Text { bytes }
    }

    public func fromStatic(text: &static string) -> Text {
        Text { bytes: Bytes.fromStatic(text.asBytes()) }
    }

    public func asStr(&self) -> &string {
        unsafe { fromUtf8Unchecked(self.bytes.asSlice()) }
    }

    public func asBytes(&self) -> &[uint8] { self.bytes.asSlice() }
    public func intoBytes(self) -> Bytes { self.bytes }
    public func len(&self) -> uint { self.bytes.len() }
    public func isEmpty(&self) -> bool { self.bytes.isEmpty() }
}

implement From<string> for Text {
    func from(s: string) -> Text { Text { bytes: Bytes.from(s) } }
}

implement<a> From<&a string> for Text {
    func from(s: &a string) -> Text { Text { bytes: Bytes.copyFromSlice(s.asBytes()) } }
}

implement Clone for Text {
    func clone(&self) -> Text { Text { bytes: self.bytes.clone() } }
}

implement PartialEq for Text {
    func eq(&self, other: &Text) -> bool { self.asBytes() == other.asBytes() }
}

implement Eq for Text {}

implement Display for Text {
    func fmt(&self, f: &mut Formatter) -> error<FmtError> { f.writeStr(self.asStr())? }
}

implement Debug for Text {
    func fmt(&self, f: &mut Formatter) -> error<FmtError> { Debug.fmt(self.asStr(), f)? }
}

/// One WebSocket message. Pings, pongs and close frames are handled by the
/// connection and never appear here; the sans-I/O `Event` has them.
public enum Message {
    Text(Text)
    Binary(Bytes)
}

implement Message {
    /// A text message, copying `text`.
    public func text(text: &string) -> Message { Message.Text(Text.from(text)) }

    public func binary(bytes: Bytes) -> Message { Message.Binary(bytes) }

    public func isText(&self) -> bool {
        match self {
            Message.Text(_) => true
            Message.Binary(_) => false
        }
    }

    public func isBinary(&self) -> bool { !self.isText() }

    /// The text of a text message.
    public func asText(&self) -> Option<&string> {
        match self {
            Message.Text(t) => Some(t.asStr())
            Message.Binary(_) => None
        }
    }

    /// The payload of either kind.
    public func asBytes(&self) -> &[uint8] {
        match self {
            Message.Text(t) => t.asBytes()
            Message.Binary(b) => b.asSlice()
        }
    }

    public func intoBytes(self) -> Bytes {
        match self {
            Message.Text(t) => t.intoBytes()
            Message.Binary(b) => b
        }
    }

    public func len(&self) -> uint { self.asBytes().len() }
}

implement Clone for Message {
    func clone(&self) -> Message {
        match self {
            Message.Text(t) => Message.Text(t.clone())
            Message.Binary(b) => Message.Binary(b.clone())
        }
    }
}

implement PartialEq for Message {
    func eq(&self, other: &Message) -> bool {
        self.isText() == other.isText() && self.asBytes() == other.asBytes()
    }
}

implement Eq for Message {}

implement Debug for Message {
    func fmt(&self, f: &mut Formatter) -> error<FmtError> {
        match self {
            Message.Text(t) => f.debugTuple("Text").field(t).finish()?
            Message.Binary(b) => f.debugTuple("Binary").field(&b.len()).finish()?
        }
    }
}

/// A close status code (RFC 6455 section 7.4). Applications use 4000–4999.
@derive(Clone, Copy, PartialEq, Eq, Hash)
public struct CloseCode {
    code: uint16
}

implement CloseCode {
    public const NORMAL: CloseCode = CloseCode { code: 1000 }
    public const GOING_AWAY: CloseCode = CloseCode { code: 1001 }
    public const PROTOCOL_ERROR: CloseCode = CloseCode { code: 1002 }
    public const UNSUPPORTED_DATA: CloseCode = CloseCode { code: 1003 }
    /// Never sent: the close frame had no code.
    public const NO_STATUS: CloseCode = CloseCode { code: 1005 }
    /// Never sent: the transport ended with no close frame.
    public const ABNORMAL: CloseCode = CloseCode { code: 1006 }
    public const INVALID_PAYLOAD: CloseCode = CloseCode { code: 1007 }
    public const POLICY_VIOLATION: CloseCode = CloseCode { code: 1008 }
    public const MESSAGE_TOO_BIG: CloseCode = CloseCode { code: 1009 }
    public const MANDATORY_EXTENSION: CloseCode = CloseCode { code: 1010 }
    public const INTERNAL_ERROR: CloseCode = CloseCode { code: 1011 }
    public const SERVICE_RESTART: CloseCode = CloseCode { code: 1012 }
    public const TRY_AGAIN_LATER: CloseCode = CloseCode { code: 1013 }
    public const BAD_GATEWAY: CloseCode = CloseCode { code: 1014 }

    /// A code that may be sent in a close frame: 1000–1003, 1007–1014 and
    /// 3000–4999.
    public func fromUint16(code: uint16) -> (CloseCode, error<Error>) {
        let c = CloseCode { code }
        if c.isSendable() {
            c
        } else {
            return (nil, Error.fromString(ErrorKind.Protocol, format("{code} isn't a close code that can be sent")))
        }
    }

    public func asUint16(&self) -> uint16 { self.code }

    /// 4000–4999, the range for applications.
    public func isApplication(&self) -> bool { self.code >= 4000 && self.code <= 4999 }

    internal func isSendable(&self) -> bool {
        let c = self.code
        (c >= 1000 && c <= 1003) || (c >= 1007 && c <= 1014) || (c >= 3000 && c <= 4999)
    }

    /// The constant's name for codes RFC 6455 and IANA name, such as
    /// `"NORMAL"`.
    public func name(&self) -> Option<&static string> {
        match self.code {
            1000 => Some("NORMAL")
            1001 => Some("GOING_AWAY")
            1002 => Some("PROTOCOL_ERROR")
            1003 => Some("UNSUPPORTED_DATA")
            1005 => Some("NO_STATUS")
            1006 => Some("ABNORMAL")
            1007 => Some("INVALID_PAYLOAD")
            1008 => Some("POLICY_VIOLATION")
            1009 => Some("MESSAGE_TOO_BIG")
            1010 => Some("MANDATORY_EXTENSION")
            1011 => Some("INTERNAL_ERROR")
            1012 => Some("SERVICE_RESTART")
            1013 => Some("TRY_AGAIN_LATER")
            1014 => Some("BAD_GATEWAY")
            _ => None
        }
    }
}

implement Display for CloseCode {
    func fmt(&self, f: &mut Formatter) -> error<FmtError> {
        match self.name() {
            Some(n) => f.writeStr(format("{} ({n})", self.code).asStr())?
            None => f.writeStr(format("{}", self.code).asStr())?
        }
    }
}

implement Debug for CloseCode {
    func fmt(&self, f: &mut Formatter) -> error<FmtError> { Display.fmt(self, f)? }
}

/// How a connection ended: the browser's `CloseEvent`.
@derive(Clone, PartialEq, Eq, Debug)
public struct CloseInfo {
    code: CloseCode
    reason: string
    wasClean: bool
    byPeer: bool
}

implement CloseInfo {
    internal func new(code: CloseCode, reason: string, wasClean: bool, byPeer: bool) -> CloseInfo {
        CloseInfo { code, reason, wasClean, byPeer }
    }

    /// The code from the close frame: `NO_STATUS` if it had none, `ABNORMAL`
    /// if there was no close frame.
    public func code(&self) -> CloseCode { self.code }
    public func reason(&self) -> &string { self.reason.asStr() }

    /// Both close frames were exchanged.
    public func wasClean(&self) -> bool { self.wasClean }

    /// The peer started the close.
    public func byPeer(&self) -> bool { self.byPeer }
}

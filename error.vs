// `websocket.Error`, `websocket.ErrorKind` and `websocket.Result<T>`.

package websocket

import { Debug, Display, Formatter, Error as FmtError } from "fmt"
import { Error as CoreError } from "error"
import { Result as CoreResult } from "result"
import { Error as IoError } from "io"
import "http"
import tls from "tls"

/// What went wrong.
@derive(Clone, Copy, PartialEq, Eq, Debug)
public enum ErrorKind {
    /// The transport failed; `ioError()` says how.
    Io
    /// The handshake request failed before a response; `httpError()` says how.
    Http
    /// The TLS handshake or connection failed; `tlsError()` says why.
    Tls
    /// The URL isn't a `ws://`, `wss://`, `http://` or `https://` URL.
    InvalidUrl
    /// The server answered something other than `101`; `response()` has it.
    Rejected
    /// A `101` with a wrong `Sec-WebSocket-Accept`, protocol or extension, or
    /// an upgrade request that isn't a WebSocket handshake.
    Handshake
    /// The peer broke RFC 6455; the connection was closed with 1002.
    Protocol
    /// A text message or close reason that isn't UTF-8; closed with 1007.
    InvalidUtf8
    /// A message over the size limit; closed with 1009.
    MessageTooBig
    /// The handshake, a keepalive or the close handshake took too long.
    TimedOut
    /// The transport ended without a close frame (close code 1006).
    ClosedAbnormally
    /// The connection is closed: sending after `close`, or after the peer
    /// closed.
    Closed
}

/// A WebSocket error.
public struct Error {
    kind: ErrorKind
    message: string
    ioError: Option<IoError>
    httpError: Option<http.Error>
    response: Option<http.Response>
}

/// `Result` with `websocket.Error`.
public type Result<T> = CoreResult<T, Error>

implement Error {
    public func new(kind: ErrorKind, message: &string) -> Error {
        Error { kind, message: String.from(message), ioError: None, httpError: None, response: None }
    }

    public func fromString(kind: ErrorKind, message: string) -> Error {
        Error { kind, message, ioError: None, httpError: None, response: None }
    }

    public func fromIo(err: IoError) -> Error {
        let msg = format("{err}")
        Error { kind: ErrorKind.Io, message: msg, ioError: Some(err), httpError: None, response: None }
    }

    /// Wraps an `http` error: a TLS failure becomes `Tls`, a timeout
    /// `TimedOut`, and anything else `Http`.
    public func fromHttp(err: http.Error) -> Error {
        let kind = match err.kind() {
            http.ErrorKind.Tls => ErrorKind.Tls
            http.ErrorKind.TimedOut => ErrorKind.TimedOut
            http.ErrorKind.InvalidUrl | http.ErrorKind.UnsupportedScheme => ErrorKind.InvalidUrl
            _ => ErrorKind.Http
        }
        let msg = format("{err}")
        Error { kind, message: msg, ioError: None, httpError: Some(err), response: None }
    }

    internal func rejected(res: http.Response) -> Error {
        let msg = format("the server refused the WebSocket handshake: {} {}", res.status().asUint16(), res.status().canonicalReason())
        Error { kind: ErrorKind.Rejected, message: msg, ioError: None, httpError: None, response: Some(res) }
    }

    public func kind(&self) -> ErrorKind { self.kind }
    public func message(&self) -> &string { self.message.asStr() }
    public func ioError(&self) -> Option<&IoError> { self.ioError.asRef() }
    public func httpError(&self) -> Option<&http.Error> { self.httpError.asRef() }

    /// For `Tls` errors, the TLS error.
    public func tlsError(&self) -> Option<&tls.Error> {
        match &self.httpError {
            Some(e) => e.tlsError()
            None => None
        }
    }

    /// For `Rejected` errors, the server's response: its status, headers and
    /// body.
    public func response(&self) -> Option<&http.Response> { self.response.asRef() }
}

implement From<IoError> for Error {
    func from(err: IoError) -> Error { Error.fromIo(err) }
}

implement From<http.Error> for Error {
    func from(err: http.Error) -> Error { Error.fromHttp(err) }
}

implement Display for Error {
    func fmt(&self, f: &mut Formatter) -> error<FmtError> {
        f.writeStr(self.message.asStr())?
    }
}

implement Debug for Error {
    func fmt(&self, f: &mut Formatter) -> error<FmtError> {
        f.debugStruct("Error")
            .field("kind", &self.kind)
            .field("message", &self.message)
            .finish()?
    }
}

implement CoreError for Error {}

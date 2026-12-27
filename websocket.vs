// Official WebSocket package for Vertex: RFC 6455 client and server on top
// of `http` and `tls`.
//
// A server upgrades from any `http` handler and gets a `WebSocket`:
//
//     async func echo(var ws: WebSocket) -> error<websocket.Error> {
//         while let Some(msg) = ws.recv().await? {
//             ws.send(msg).await?
//         }
//     }
//
//     async func app(req: Request) -> Response {
//         websocket.upgrade(&req, echo)
//     }
//
// A client connects with a URL:
//
//     var ws = websocket.connect("wss://echo.example.com/ws").await?

package websocket

import "http"
import { Request, Response, Upgraded } from "http"
import { Reader, Writer } from "io"
import { Bytes, ByteBuffer } from "bytes"
import { IntoUrl, Url } from "url"
import "task"

/// Answers a WebSocket handshake from inside any `http` handler, with
/// `ServerConfig.new()`. Always returns a `Response`: a `101` that runs
/// `session` on the connection, or the response that refuses the request
/// (`426` for a plain GET, `400` for a bad handshake, `403` for a forbidden
/// `Origin`).
///
/// When `session` returns, the connection is closed with code 1000, or 1011
/// if it returned an error.
public func upgrade<F: FnOnce(WebSocket) -> Fut + Send + static, Fut: Future<Output = Result<()>> + Send + static>(req: &Request, session: F) -> Response {
    ServerConfig.new().upgrade(req, session)
}

/// Connects to a `ws://` or `wss://` URL (`http://` and `https://` work too,
/// as in browsers) with `ClientConfig.new()`.
public async func connect<U: IntoUrl>(url: U) -> (WebSocket, error<Error>) {
    connectWith(url, ClientConfig.new()).await?
}

/// Connects with `config`: subprotocols, headers, TLS settings, limits.
/// A server that answers with anything other than `101` is
/// `ErrorKind.Rejected`, and `err.response()` has its response.
public async func connectWith<U: IntoUrl>(url: U, config: ClientConfig) -> (WebSocket, error<Error>) {
    let target = httpUrl(url)?
    let (req, key) = clientRequest(Request.get(target)?, &config)
    var client = http.Client.new().withMaxRedirects(0).withMaxBodyBytes(64 * 1024)
    if let Some(t) = config.timeout() {
        client = client.withTimeout(t)
    }
    if let Some(t) = config.tlsConfig() {
        client = client.withTls(t.clone())
    }
    let (res, io) = client.upgrade(req).await?
    finishConnect(res, io, &key, &config)?
}

public func connectBlocking<U: IntoUrl>(url: U) -> (WebSocket, error<Error>) {
    task.blockOn(connect(url))?
}

public func connectWithBlocking<U: IntoUrl>(url: U, config: ClientConfig) -> (WebSocket, error<Error>) {
    task.blockOn(connectWith(url, config))?
}

/// The `http://` or `https://` URL to send the handshake to.
func httpUrl<U: IntoUrl>(input: U) -> (Url, error<Error>) {
    let (parsed, err) = input.intoUrl()
    if err != nil {
        return (nil, Error.fromString(ErrorKind.InvalidUrl, format("invalid WebSocket URL: {err}")))
    }
    if parsed.fragment().isSome() {
        return (nil, Error.new(ErrorKind.InvalidUrl, "a WebSocket URL can't have a fragment"))
    }
    let scheme = String.from(parsed.scheme())
    let mapped = match scheme.asStr() {
        "ws" | "http" => "http"
        "wss" | "https" => "https"
        other => return (nil, Error.fromString(ErrorKind.InvalidUrl, format("unsupported WebSocket URL scheme `{other}`")))
    }
    if scheme.asStr() == mapped {
        return parsed
    }
    let (url, err) = parsed.withScheme(mapped)
    if err != nil {
        return (nil, Error.fromString(ErrorKind.InvalidUrl, format("invalid WebSocket URL: {err}")))
    }
    url
}

func finishConnect(res: Response, io: Option<Upgraded>, key: &string, config: &ClientConfig) -> (WebSocket, error<Error>) {
    let Some(io) = io else {
        return (nil, Error.rejected(res))
    }
    let protocol = checkResponse(&res, key, config)?
    WebSocket.new(io, Role.Client, protocol, config.maxMessageBytes(), config.keepAlive(), config.closeTimeout())
}

implement ServerConfig {
    /// Answers a WebSocket handshake from inside an `http` handler; see
    /// `websocket.upgrade`.
    public func upgrade<F: FnOnce(WebSocket) -> Fut + Send + static, Fut: Future<Output = Result<()>> + Send + static>(&self, req: &Request, session: F) -> Response {
        let (accepted, err) = acceptRequest(req, self)
        if err != nil { return err }
        let config = self.clone()
        let protocol = accepted.protocol
        accepted.response.withUpgrade(async func(io: Upgraded) {
            let ws = WebSocket.new(io, Role.Server, protocol, config.maxMessageBytes(), config.keepAlive(), config.closeTimeout())
            var handle = ws.handle()
            let code = if session(ws).await.isOk() { CloseCode.NORMAL } else { CloseCode.INTERNAL_ERROR }
            let _ = handle.close(code, "").await
        })
    }

    /// Reads the handshake request from `io` itself and answers it, for
    /// servers that don't use `http`. A refused handshake is
    /// `ErrorKind.Handshake`, after the refusal is sent.
    public async func accept<S: Reader + Writer + Send + static>(&self, var io: S) -> (WebSocket, error<Error>) {
        var buf = ByteBuffer.withCapacity(4096)
        let (head, used) = loop {
            if let Some(parsed) = http.parseRequestHead(buf.asSlice())? {
                break parsed
            }
            let n = io.readBuf(&mut buf).await?
            if n == 0 {
                return (nil, Error.new(ErrorKind.Handshake, "the connection closed before the handshake request"))
            }
        }
        buf.advance(used)
        let url = http.Url.fromTarget(head.target.asStr(), head.headers.get("host"))?
        var req = Request.new(head.method.clone(), url)
        for field in head.headers.entries().iter() {
            req = req.withAppendedHeader(field.name.asStr(), field.value.asStr())
        }
        let (accepted, err) = acceptRequest(&req, self)
        if err != nil {
            let out = http.encodeResponse(&err, false, false)?
            let _ = io.writeAll(out.asSlice()).await
            let _ = io.close().await
            return (nil, Error.fromString(ErrorKind.Handshake, format("refused the handshake with {}", err.status().asUint16())))
        }
        let out = http.encodeResponse(&accepted.response, true, true)?
        io.writeAll(out.asSlice()).await?
        io.flush().await?
        self.wrap(Upgraded.new(io, buf.split().freeze()), accepted.protocol.asDeref())
    }

    public func acceptBlocking<S: Reader + Writer + Send + static>(&self, io: S) -> (WebSocket, error<Error>) {
        task.blockOn(self.accept(io))?
    }

    /// A server `WebSocket` over a connection whose handshake is already
    /// done.
    public func wrap(&self, io: Upgraded, protocol: Option<&string>) -> WebSocket {
        WebSocket.new(io, Role.Server, protocol.map(func(p: &string) -> string { String.from(p) }), self.maxMessageBytes(), self.keepAlive(), self.closeTimeout())
    }
}

implement ClientConfig {
    /// Runs the client handshake over a stream you opened yourself (a
    /// proxy tunnel, a Unix socket, an `io.duplex` in tests).
    public async func connect<U: IntoUrl, S: Reader + Writer + Send + static>(&self, url: U, io: S) -> (WebSocket, error<Error>) {
        let target = httpUrl(url)?
        let (req, key) = clientRequest(Request.get(target)?, self)
        let handshake = http.upgradeOver(io, &req, 64 * 1024)
        let (res, upgraded) = match self.timeout() {
            Some(t) => {
                let (result, err) = task.timeout(t, handshake).await
                if err != nil {
                    return (nil, Error.new(ErrorKind.TimedOut, "the WebSocket handshake timed out"))
                }
                result?
            }
            None => handshake.await?
        }
        finishConnect(res, upgraded, &key, self)?
    }

    /// A client `WebSocket` over a connection whose handshake is already
    /// done.
    public func wrap(&self, io: Upgraded, protocol: Option<&string>) -> WebSocket {
        WebSocket.new(io, Role.Client, protocol.map(func(p: &string) -> string { String.from(p) }), self.maxMessageBytes(), self.keepAlive(), self.closeTimeout())
    }
}

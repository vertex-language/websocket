/// WebSockets in tests, with no sockets: two connected `WebSocket`s, or a
/// client connected to any `http` handler through a real handshake.
///
/// ```vertex
/// import testing from "websocket/testing"
///
/// let (client, server) = testing.pair()
/// var ws = testing.connect(app, "/ws").await?
/// ```
package testing

import "http"
import { Request, Response, Upgraded } from "http"
import { ClientConfig, ServerConfig, WebSocket, Error } from "websocket"
import { Bytes } from "bytes"
import "io"
import "task"

/// The buffer size of the in-memory streams: big enough for most test
/// messages to be written without waiting for the other end.
const DUPLEX_BYTES: uint = 256 * 1024

/// A client and a server `WebSocket` connected over an `io.duplex`, with the
/// handshake skipped and default settings.
public func pair() -> (WebSocket, WebSocket) {
    pairWith(ClientConfig.new(), ServerConfig.new())
}

/// `pair` with your own settings: limits, keepalive, close timeout.
public func pairWith(client: ClientConfig, server: ServerConfig) -> (WebSocket, WebSocket) {
    let (a, b) = io.duplex(DUPLEX_BYTES)
    (client.wrap(Upgraded.new(a, Bytes.new()), None), server.wrap(Upgraded.new(b, Bytes.new()), None))
}

/// Serves `app` (any `http` handler) on an `io.duplex` and connects a client
/// to `path` through a real handshake, so `websocket.upgrade` and everything
/// around it runs as in production.
public async func connect<F: Fn(Request) -> Fut + Send + Sync + static, Fut: Future<Output = Response> + Send>(app: F, path: &string) -> (WebSocket, error<Error>) {
    connectWith(app, path, ClientConfig.new()).await?
}

/// `connect` with your own client settings: subprotocols, headers, origin.
public async func connectWith<F: Fn(Request) -> Fut + Send + Sync + static, Fut: Future<Output = Response> + Send>(app: F, path: &string, config: ClientConfig) -> (WebSocket, error<Error>) {
    let (a, b) = io.duplex(DUPLEX_BYTES)
    task.spawn(async {
        let _ = http.serveConnection(b, &app).await
    })
    config.connect(format("ws://test.invalid{path}").asStr(), a).await?
}

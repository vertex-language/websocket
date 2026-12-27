// Settings: `ServerConfig`, `ClientConfig` and `KeepAlive`. Both configs are
// built once and shared by every connection: an `Arc` inside makes them cheap
// to clone, and the builders copy only while you build.

package websocket

import { Arc } from "sync"
import { Duration } from "time"
import { Debug, Formatter, Error as FmtError } from "fmt"
import tls from "tls"

/// The default message size limit: 16 MiB, the same as `http`'s body limit.
public const DEFAULT_MAX_MESSAGE_BYTES: uint64 = 16 * 1024 * 1024

/// How long `close` waits for the peer's close frame by default.
public const DEFAULT_CLOSE_TIMEOUT: Duration = Duration.fromSecs(5)

/// Keepalive pings, named like `net.KeepAlive`: after `idle` with nothing
/// read, ping every `interval`; `count` pings with nothing read in between
/// close the connection with `ErrorKind.TimedOut`. Any frame from the peer
/// counts as an answer.
///
/// Pings go out while a task waits in `recv`, which is where a WebSocket
/// spends its idle time.
@derive(Clone, Copy, PartialEq, Eq, Debug)
public struct KeepAlive {
    idle: Duration
    interval: Duration
    count: uint32
}

implement KeepAlive {
    /// Idle 30 s, interval 10 s, count 3: a dead peer is found within a
    /// minute, inside the 60 s idle timeouts of common proxies and load
    /// balancers.
    public func new() -> KeepAlive {
        KeepAlive { idle: Duration.fromSecs(30), interval: Duration.fromSecs(10), count: 3 }
    }

    public func withIdle(var self, idle: Duration) -> KeepAlive { self.idle = idle; self }
    public func withInterval(var self, interval: Duration) -> KeepAlive { self.interval = interval; self }
    public func withCount(var self, count: uint32) -> KeepAlive { self.count = count; self }

    public func idle(&self) -> Duration { self.idle }
    public func interval(&self) -> Duration { self.interval }
    public func count(&self) -> uint32 { self.count }
}

@derive(Clone)
struct ServerSettings {
    protocols: Vec<string>
    allowedOrigins: Vec<string>
    maxMessageBytes: uint64
    keepAlive: Option<KeepAlive>
    closeTimeout: Duration
}

/// Server settings, shared by every connection.
///
/// ```vertex
/// let config = ServerConfig.new()
///     .withProtocols(&["chat.v2", "chat.v1"])
///     .withAllowedOrigins(&["https://app.example.com"])
/// // in a handler:
/// config.upgrade(&req, session)
/// ```
@derive(Clone)
public struct ServerConfig {
    inner: Arc<ServerSettings>
}

implement ServerConfig {
    /// No subprotocols; browsers must come from the same host; 16 MiB
    /// messages; keepalive on; 5 s close timeout.
    public func new() -> ServerConfig {
        ServerConfig {
            inner: Arc.new(ServerSettings {
                protocols: Vec.new(),
                allowedOrigins: Vec.new(),
                maxMessageBytes: DEFAULT_MAX_MESSAGE_BYTES,
                keepAlive: Some(KeepAlive.new()),
                closeTimeout: DEFAULT_CLOSE_TIMEOUT,
            }),
        }
    }

    func settings(&self) -> ServerSettings { (*self.inner).clone() }

    /// The subprotocols this server speaks, in order of preference. The
    /// first one the client also offered is chosen.
    public func withProtocols(self, protocols: &[&string]) -> ServerConfig {
        let list = toStrings(protocols)
        var s = self.settings()
        s.protocols = list
        ServerConfig { inner: Arc.new(s) }
    }

    /// Origins browsers may connect from, such as `"https://app.example.com"`
    /// or `"https://*.example.com"`; `"*"` allows any. With none, a browser's
    /// `Origin` must match the request's `Host`. Clients that send no
    /// `Origin` (anything but a browser) are always allowed.
    public func withAllowedOrigins(self, origins: &[&string]) -> ServerConfig {
        let list = toStrings(origins)
        var s = self.settings()
        s.allowedOrigins = list
        ServerConfig { inner: Arc.new(s) }
    }

    public func withMaxMessageBytes(self, n: uint64) -> ServerConfig {
        var s = self.settings()
        s.maxMessageBytes = n
        ServerConfig { inner: Arc.new(s) }
    }

    /// `None` turns keepalive pings off.
    public func withKeepAlive(self, keepAlive: Option<KeepAlive>) -> ServerConfig {
        var s = self.settings()
        s.keepAlive = keepAlive
        ServerConfig { inner: Arc.new(s) }
    }

    /// How long `close` waits for the peer's close frame.
    public func withCloseTimeout(self, timeout: Duration) -> ServerConfig {
        var s = self.settings()
        s.closeTimeout = timeout
        ServerConfig { inner: Arc.new(s) }
    }

    public func protocols(&self) -> &[string] { self.inner.protocols.asSlice() }
    public func maxMessageBytes(&self) -> uint64 { self.inner.maxMessageBytes }
    public func keepAlive(&self) -> Option<KeepAlive> { self.inner.keepAlive }
    public func closeTimeout(&self) -> Duration { self.inner.closeTimeout }
    internal func allowedOrigins(&self) -> &[string] { self.inner.allowedOrigins.asSlice() }
}

implement Debug for ServerConfig {
    func fmt(&self, f: &mut Formatter) -> error<FmtError> {
        f.debugStruct("ServerConfig")
            .field("protocols", &self.inner.protocols)
            .field("allowedOrigins", &self.inner.allowedOrigins)
            .field("maxMessageBytes", &self.inner.maxMessageBytes)
            .field("keepAlive", &self.inner.keepAlive)
            .field("closeTimeout", &self.inner.closeTimeout)
            .finish()?
    }
}

@derive(Clone)
struct ClientSettings {
    protocols: Vec<string>
    headers: Vec<(string, string)>
    origin: Option<string>
    tls: Option<tls.ClientConfig>
    timeout: Option<Duration>
    maxMessageBytes: uint64
    keepAlive: Option<KeepAlive>
    closeTimeout: Duration
}

/// Client settings; keep one for reconnects.
///
/// ```vertex
/// let config = ClientConfig.new()
///     .withProtocols(&["graphql-transport-ws"])
///     .withHeader("authorization", format("Bearer {token}").asStr())
/// var ws = websocket.connectWith("wss://api.example.com/graphql", config).await?
/// ```
@derive(Clone)
public struct ClientConfig {
    inner: Arc<ClientSettings>
}

implement ClientConfig {
    /// No subprotocols or extra headers; the OS's trusted roots for `wss://`;
    /// a 30 s handshake timeout; 16 MiB messages; keepalive on.
    public func new() -> ClientConfig {
        ClientConfig {
            inner: Arc.new(ClientSettings {
                protocols: Vec.new(),
                headers: Vec.new(),
                origin: None,
                tls: None,
                timeout: Some(Duration.fromSecs(30)),
                maxMessageBytes: DEFAULT_MAX_MESSAGE_BYTES,
                keepAlive: Some(KeepAlive.new()),
                closeTimeout: DEFAULT_CLOSE_TIMEOUT,
            }),
        }
    }

    func settings(&self) -> ClientSettings { (*self.inner).clone() }

    /// Subprotocols to offer, in order of preference.
    public func withProtocols(self, protocols: &[&string]) -> ClientConfig {
        let list = toStrings(protocols)
        var s = self.settings()
        s.protocols = list
        ClientConfig { inner: Arc.new(s) }
    }

    /// Adds a header to the handshake request, such as `authorization` or
    /// `cookie`. The handshake's own headers can't be replaced.
    public func withHeader(self, name: &string, value: &string) -> ClientConfig {
        let pair = (String.from(name), String.from(value))
        var s = self.settings()
        s.headers.push(pair)
        ClientConfig { inner: Arc.new(s) }
    }

    /// Sends `Origin`, as a browser would.
    public func withOrigin(self, origin: &string) -> ClientConfig {
        let o = String.from(origin)
        var s = self.settings()
        s.origin = Some(o)
        ClientConfig { inner: Arc.new(s) }
    }

    /// TLS settings for `wss://`: your own roots, a client certificate.
    public func withTls(self, config: tls.ClientConfig) -> ClientConfig {
        var s = self.settings()
        s.tls = Some(config)
        ClientConfig { inner: Arc.new(s) }
    }

    /// The time allowed to connect, finish TLS and get the handshake
    /// response.
    public func withTimeout(self, timeout: Duration) -> ClientConfig {
        var s = self.settings()
        s.timeout = Some(timeout)
        ClientConfig { inner: Arc.new(s) }
    }

    public func withMaxMessageBytes(self, n: uint64) -> ClientConfig {
        var s = self.settings()
        s.maxMessageBytes = n
        ClientConfig { inner: Arc.new(s) }
    }

    /// `None` turns keepalive pings off.
    public func withKeepAlive(self, keepAlive: Option<KeepAlive>) -> ClientConfig {
        var s = self.settings()
        s.keepAlive = keepAlive
        ClientConfig { inner: Arc.new(s) }
    }

    public func withCloseTimeout(self, timeout: Duration) -> ClientConfig {
        var s = self.settings()
        s.closeTimeout = timeout
        ClientConfig { inner: Arc.new(s) }
    }

    public func protocols(&self) -> &[string] { self.inner.protocols.asSlice() }
    public func maxMessageBytes(&self) -> uint64 { self.inner.maxMessageBytes }
    public func keepAlive(&self) -> Option<KeepAlive> { self.inner.keepAlive }
    public func closeTimeout(&self) -> Duration { self.inner.closeTimeout }
    internal func headers(&self) -> &[(string, string)] { self.inner.headers.asSlice() }
    internal func origin(&self) -> Option<&string> {
        match &self.inner.origin {
            Some(o) => Some(o.asStr())
            None => None
        }
    }
    internal func tlsConfig(&self) -> Option<&tls.ClientConfig> { self.inner.tls.asRef() }
    internal func timeout(&self) -> Option<Duration> { self.inner.timeout }
}

/// Header values can hold tokens and passwords, so `Debug` shows only names.
implement Debug for ClientConfig {
    func fmt(&self, f: &mut Formatter) -> error<FmtError> {
        var names: Vec<&string> = Vec.new()
        for (name, _) in self.inner.headers.iter() {
            names.push(name.asStr())
        }
        f.debugStruct("ClientConfig")
            .field("protocols", &self.inner.protocols)
            .field("headers", &names)
            .field("origin", &self.inner.origin)
            .field("customTls", &self.inner.tls.isSome())
            .field("timeout", &self.inner.timeout)
            .field("maxMessageBytes", &self.inner.maxMessageBytes)
            .field("keepAlive", &self.inner.keepAlive)
            .finish()?
    }
}

func toStrings(items: &[&string]) -> Vec<string> {
    var out: Vec<string> = Vec.withCapacity(items.len())
    for item in items.iter() {
        out.push(String.from(*item))
    }
    out
}

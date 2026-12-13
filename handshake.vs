// The opening handshake (RFC 6455 section 4): `acceptKey`, checking an
// upgrade request on the server, and building and checking one on the
// client.

package websocket

import "http"
import { Request, Response, StatusCode } from "http"
import insecure from "crypto/insecure"
import "encoding/base64"
import "random"
import { Result as CoreResult } from "result"

/// The GUID RFC 6455 appends to the client's key.
const ACCEPT_GUID: &static string = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

/// `Sec-WebSocket-Accept` for a client's `Sec-WebSocket-Key`: base64 of the
/// SHA-1 of the key and RFC 6455's GUID. SHA-1 isn't used for security here,
/// hence `crypto/insecure`.
///
/// ```vertex
/// assertEq(acceptKey("dGhlIHNhbXBsZSBub25jZQ=="), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")
/// ```
public func acceptKey(clientKey: &string) -> string {
    var h = insecure.Sha1.new()
    h.update(clientKey.trim().asBytes())
    h.update(ACCEPT_GUID.asBytes())
    base64.encode(h.finalize().asBytes())
}

/// A fresh `Sec-WebSocket-Key`: 16 random bytes in base64.
public func generateKey() -> string {
    var nonce: [uint8; 16] = [0; 16]
    random.fill(&mut nonce)
    base64.encode(&nonce)
}

/// Whether a comma-separated header holds `token`, ignoring case.
func headerHasToken(value: Option<&string>, token: &string) -> bool {
    let Some(v) = value else { return false }
    for part in v.split(",") {
        if part.trim().eqIgnoreAsciiCase(token) {
            return true
        }
    }
    false
}

/// Whether `req` asks for a WebSocket: `GET` with `Connection: upgrade` and
/// `Upgrade: websocket`. It may still be refused, for a missing key, the
/// wrong version or a forbidden origin.
public func isUpgrade(req: &Request) -> bool {
    *req.method() == http.Method.Get
        && headerHasToken(req.header("connection"), "upgrade")
        && headerHasToken(req.header("upgrade"), "websocket")
}

/// What the server answers a handshake request with, when it accepts it.
internal struct Accepted {
    internal response: Response
    internal protocol: Option<string>
}

/// Checks a handshake request against `config`: the `101` to send and the
/// chosen subprotocol, or the response that refuses it.
internal func acceptRequest(req: &Request, config: &ServerConfig) -> CoreResult<Accepted, Response> {
    if !isUpgrade(req) {
        if req.header("upgrade").isNone() {
            return Err(Response.new(StatusCode.UPGRADE_REQUIRED)
                .withHeader("upgrade", "websocket")
                .withHeader("connection", "upgrade")
                .withHeader("sec-websocket-version", "13")
                .withTextBody("this endpoint takes WebSocket connections"))
        }
        return Err(Response.badRequest("not a WebSocket handshake: needs GET with `Connection: upgrade` and `Upgrade: websocket`"))
    }
    if req.header("sec-websocket-version").map(func(v: &string) -> &string { v.trim() }) != Some("13") {
        return Err(Response.new(StatusCode.UPGRADE_REQUIRED)
            .withHeader("sec-websocket-version", "13")
            .withTextBody("unsupported WebSocket version; this server speaks 13"))
    }
    let Some(key) = req.header("sec-websocket-key") else {
        return Err(Response.badRequest("missing Sec-WebSocket-Key"))
    }
    match base64.decode(key.trim()) {
        Ok(bytes) if bytes.len() == 16 => {}
        _ => return Err(Response.badRequest("Sec-WebSocket-Key isn't 16 bytes in base64"))
    }
    if !originAllowed(req.header("origin"), req.header("host"), config.allowedOrigins()) {
        return Err(Response.new(StatusCode.FORBIDDEN).withTextBody("origin not allowed"))
    }

    let protocol = chooseProtocol(req.header("sec-websocket-protocol"), config.protocols())
    var res = Response.switchingProtocols("websocket")
        .withHeader("sec-websocket-accept", acceptKey(key).asStr())
    if let Some(p) = &protocol {
        res = res.withHeader("sec-websocket-protocol", p.asStr())
    }
    Ok(Accepted { response: res, protocol })
}

/// The server's first protocol that the client offered.
func chooseProtocol(offered: Option<&string>, ours: &[string]) -> Option<string> {
    let Some(list) = offered else { return None }
    for p in ours.iter() {
        for o in list.split(",") {
            if o.trim() == p.asStr() {
                return Some(p.clone())
            }
        }
    }
    None
}

/// Whether a browser at `origin` may connect. No `Origin` means the client
/// isn't a browser: allowed. With no allow-list, the origin's host and port
/// must match `Host`.
func originAllowed(origin: Option<&string>, host: Option<&string>, allowed: &[string]) -> bool {
    let Some(origin) = origin else { return true }
    let origin = origin.trim()
    if allowed.isEmpty() {
        let Some(host) = host else { return false }
        let authority = match origin.find("://") {
            Some(i) => &origin[i + 3..]
            None => return false
        }
        return authority.eqIgnoreAsciiCase(host.trim())
    }
    for pattern in allowed.iter() {
        if originMatches(origin, pattern.asStr()) {
            return true
        }
    }
    false
}

/// `"*"`, an exact origin, or a scheme with a `*.` wildcard host such as
/// `"https://*.example.com"` (which doesn't match `example.com` itself).
func originMatches(origin: &string, pattern: &string) -> bool {
    if pattern == "*" || origin.eqIgnoreAsciiCase(pattern) {
        return true
    }
    let (Some(oi), Some(pi)) = (origin.find("://"), pattern.find("://")) else { return false }
    if !origin[..oi].eqIgnoreAsciiCase(&pattern[..pi]) {
        return false
    }
    let host = &origin[oi + 3..]
    let pat = &pattern[pi + 3..]
    if !pat.startsWith("*.") {
        return false
    }
    let suffix = &pat[1..]   // ".example.com"
    host.len() > suffix.len() && host[host.len() - suffix.len()..].eqIgnoreAsciiCase(suffix)
}

/// Adds the handshake headers to a client request; returns the key sent.
internal func clientRequest(var req: Request, config: &ClientConfig) -> (Request, string) {
    let key = generateKey()
    for (name, value) in config.headers().iter() {
        req = req.withAppendedHeader(name.asStr(), value.asStr())
    }
    req = req.withHeader("upgrade", "websocket")
        .withHeader("connection", "upgrade")
        .withHeader("sec-websocket-version", "13")
        .withHeader("sec-websocket-key", key.asStr())
    if !config.protocols().isEmpty() {
        var list = String.new()
        for (i, p) in config.protocols().iter().enumerate() {
            if i > 0 { list.pushStr(", ") }
            list.pushStr(p.asStr())
        }
        req = req.withHeader("sec-websocket-protocol", list.asStr())
    }
    if let Some(origin) = config.origin() {
        req = req.withHeader("origin", origin)
    }
    (req, key)
}

/// Checks the server's `101`: the agreed subprotocol, if any.
internal func checkResponse(res: &Response, key: &string, config: &ClientConfig) -> Result<Option<string>> {
    if !headerHasToken(res.header("upgrade"), "websocket") {
        return Err(Error.new(ErrorKind.Handshake, "the 101 response has no `Upgrade: websocket`"))
    }
    if !headerHasToken(res.header("connection"), "upgrade") {
        return Err(Error.new(ErrorKind.Handshake, "the 101 response has no `Connection: upgrade`"))
    }
    if res.header("sec-websocket-accept").map(func(v: &string) -> &string { v.trim() }) != Some(acceptKey(key).asStr()) {
        return Err(Error.new(ErrorKind.Handshake, "wrong Sec-WebSocket-Accept"))
    }
    if res.header("sec-websocket-extensions").isSome() {
        return Err(Error.new(ErrorKind.Handshake, "the server chose an extension that wasn't offered"))
    }
    match res.header("sec-websocket-protocol") {
        None => Ok(None)
        Some(p) => {
            let p = p.trim()
            for ours in config.protocols().iter() {
                if ours.asStr() == p {
                    return Ok(Some(String.from(p)))
                }
            }
            Err(Error.fromString(ErrorKind.Handshake, format("the server chose subprotocol `{p}`, which wasn't offered")))
        }
    }
}

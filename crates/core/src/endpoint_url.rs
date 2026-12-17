//! Which URL a venue endpoint that carries credentials may be set to, shared
//! by the config check and the venue that connects to it, so the two cannot
//! disagree.

use url::{Host, Url};

/// What a venue endpoint speaks, which fixes the schemes its URL may use.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndpointTransport {
    /// `https://`, or `http://` to a loopback host.
    Http,
    /// `wss://`, or `ws://` to a loopback host.
    WebSocket,
}

impl EndpointTransport {
    /// The TLS scheme, allowed to any host.
    pub const fn secure_scheme(self) -> &'static str {
        match self {
            Self::Http => "https",
            Self::WebSocket => "wss",
        }
    }

    /// The plain-text scheme, allowed only to a loopback host.
    pub const fn plain_scheme(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::WebSocket => "ws",
        }
    }
}

/// Whether credentials may be sent to `url`: a URL under the transport's
/// secure scheme to any host, or under its plain scheme to a loopback host
/// (`localhost`, an IPv4 address in `127.0.0.0/8`, or `::1`).
///
/// The host is the one the parsed URL names, not a prefix of the text, and a
/// URL with user info is refused under either scheme:
/// `http://localhost:x@example.com` names the host `example.com`.
pub fn secure_or_loopback(url: &str, transport: EndpointTransport) -> bool {
    let Ok(url) = Url::parse(url) else {
        return false;
    };
    if !url.username().is_empty() || url.password().is_some() {
        return false;
    }
    let Some(host) = url.host() else {
        return false;
    };
    if url.scheme() == transport.secure_scheme() {
        return true;
    }
    url.scheme() == transport.plain_scheme()
        && match host {
            Host::Domain(name) => name == "localhost",
            Host::Ipv4(ip) => ip.is_loopback(),
            Host::Ipv6(ip) => ip.is_loopback(),
        }
}

#[cfg(test)]
mod tests {
    use super::*;
    use EndpointTransport::{Http, WebSocket};

    #[test]
    fn secure_urls_reach_any_host_and_plain_ones_only_a_loopback_host() {
        for (url, transport, allowed) in [
            ("https://api.bitget.com", Http, true),
            ("https://rest.example.com/", Http, true),
            ("wss://ws.bitget.com/v3/ws/private", WebSocket, true),
            ("http://127.0.0.1:8080", Http, true),
            ("http://127.0.0.2", Http, true),
            ("http://localhost", Http, true),
            ("HTTP://LOCALHOST:8080/path", Http, true),
            ("http://[::1]", Http, true),
            ("ws://localhost:8081/v3/ws/private", WebSocket, true),
            ("ws://[::1]:9000", WebSocket, true),
            // Plain text to any other host.
            ("http://rest.example.com", Http, false),
            ("ws://ws.example.com", WebSocket, false),
            ("http://10.0.0.1", Http, false),
            ("http://0.0.0.0", Http, false),
            ("http://[::ffff:127.0.0.1]", Http, false),
            // A loopback name only as a prefix of another host.
            ("http://127.0.0.1.example.com", Http, false),
            ("http://localhost.example.com", Http, false),
            ("ws://localhostx", WebSocket, false),
            // The other transport's schemes, or none at all.
            ("wss://ws.bitget.com", Http, false),
            ("https://api.bitget.com", WebSocket, false),
            ("ftp://api.bitget.com", Http, false),
            ("https://", Http, false),
            ("api.bitget.com", Http, false),
            ("", WebSocket, false),
        ] {
            assert_eq!(secure_or_loopback(url, transport), allowed, "{url}");
        }
    }

    #[test]
    fn a_url_with_user_info_is_refused_whatever_its_host() {
        for (url, transport) in [
            ("http://localhost:x@example.com", Http),
            ("http://localhost@example.com", Http),
            ("http://127.0.0.1:8080@example.com", Http),
            ("http://[::1]@example.com/", Http),
            ("ws://localhost:x@example.com/v3", WebSocket),
            ("ws://127.0.0.1@example.com", WebSocket),
            // Refused even where the host is loopback or the scheme secure.
            ("http://user@localhost", Http),
            ("http://:secret@127.0.0.1", Http),
            ("https://user:secret@api.bitget.com", Http),
            ("wss://user@ws.bitget.com/v3/ws/private", WebSocket),
        ] {
            assert!(!secure_or_loopback(url, transport), "{url}");
        }
    }
}

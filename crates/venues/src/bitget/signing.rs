//! Bitget UTA v3 API authentication: HMAC-SHA256 + Base64 signatures for
//! REST requests and private websocket logins.
//!
//! REST prehash: `timestamp + method + requestPath + body`, where `timestamp`
//! is Unix epoch milliseconds, `method` is uppercase (`GET`, `POST`),
//! `requestPath` includes the query string (`/api/v3/trade/fills?...`), and
//! `body` is empty for `GET`. The signature goes in `ACCESS-SIGN` beside
//! `ACCESS-KEY`, `ACCESS-TIMESTAMP`, and `ACCESS-PASSPHRASE`.
//!
//! Websocket login prehash: `timestamp + "GET" + "/user/verify"`, where
//! `timestamp` is Unix epoch seconds. A login is signed afresh for every
//! connection: Bitget refuses one older than 30 seconds.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::Serialize;
use std::time::{SystemTime, UNIX_EPOCH};

pub use crate::strategy_key::api_key_fingerprint;

/// Credentials for a Bitget API key.
#[derive(Clone)]
pub struct BitgetCredentials {
    pub api_key: String,
    pub secret_key: String,
    pub passphrase: String,
}

impl std::fmt::Debug for BitgetCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BitgetCredentials")
            .field("api_key", &api_key_fingerprint(&self.api_key))
            .field("secret_key", &"<redacted>")
            .field("passphrase", &"<redacted>")
            .finish()
    }
}

/// Base64 HMAC-SHA256 of `prehash` under `secret_key`.
pub(crate) fn sign_prehash(secret_key: &str, prehash: &str) -> String {
    let mac = crate::signing::hmac::<sha2::Sha256>(secret_key.as_bytes(), prehash.as_bytes());
    BASE64.encode(mac)
}

/// Unix epoch milliseconds, as REST's `ACCESS-TIMESTAMP` expects.
pub(crate) fn rest_timestamp_now() -> String {
    epoch().as_millis().to_string()
}

/// Unix epoch seconds, as the websocket login expects.
pub(crate) fn ws_timestamp_now() -> String {
    epoch().as_secs().to_string()
}

fn epoch() -> std::time::Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

#[derive(Serialize)]
struct LoginFrame<'a> {
    op: &'static str,
    args: [LoginArgs<'a>; 1],
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct LoginArgs<'a> {
    api_key: &'a str,
    passphrase: &'a str,
    timestamp: &'a str,
    sign: &'a str,
}

impl BitgetCredentials {
    /// The `(name, value)` headers that sign a REST request; `request_path`
    /// includes its query string.
    pub(crate) fn rest_headers(
        &self,
        timestamp_ms: &str,
        method: &str,
        request_path: &str,
        body: &str,
    ) -> [(&'static str, String); 5] {
        let prehash = format!("{timestamp_ms}{method}{request_path}{body}");
        [
            ("ACCESS-KEY", self.api_key.clone()),
            ("ACCESS-SIGN", sign_prehash(&self.secret_key, &prehash)),
            ("ACCESS-TIMESTAMP", timestamp_ms.to_owned()),
            ("ACCESS-PASSPHRASE", self.passphrase.clone()),
            ("locale", "en-US".to_owned()),
        ]
    }

    /// The websocket `login` frame for `timestamp_secs`.
    pub(crate) fn ws_login_frame(&self, timestamp_secs: &str) -> String {
        let prehash = format!("{timestamp_secs}GET/user/verify");
        let sign = sign_prehash(&self.secret_key, &prehash);
        let frame = LoginFrame {
            op: "login",
            args: [LoginArgs {
                api_key: &self.api_key,
                passphrase: &self.passphrase,
                timestamp: timestamp_secs,
                sign: &sign,
            }],
        };
        serde_json::to_string(&frame).unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn credentials() -> BitgetCredentials {
        BitgetCredentials {
            api_key: "test-key".to_owned(),
            secret_key: "test-secret-0123456789".to_owned(),
            passphrase: "test-pass".to_owned(),
        }
    }

    /// Vectors computed independently with OpenSSL:
    /// `printf '%s' "$prehash" | openssl dgst -sha256 -hmac "$secret" -binary | base64`.
    #[test]
    fn rest_and_login_signatures_match_openssl_byte_for_byte() {
        let creds = credentials();
        let get = creds.rest_headers(
            "1700000000000",
            "GET",
            "/api/v3/trade/unfilled-orders?category=USDT-FUTURES&limit=100",
            "",
        );
        assert_eq!(get[0], ("ACCESS-KEY", "test-key".to_owned()));
        assert_eq!(get[1].1, "ZTMfudO9y0AXvDnjA9TK5mbknZ28+BAOXkDJfKqKPqc=");
        assert_eq!(get[2], ("ACCESS-TIMESTAMP", "1700000000000".to_owned()));
        assert_eq!(get[3], ("ACCESS-PASSPHRASE", "test-pass".to_owned()));

        let post = creds.rest_headers(
            "1700000000000",
            "POST",
            "/api/v3/trade/countdown-cancel-all",
            r#"{"countdown":"30"}"#,
        );
        assert_eq!(post[1].1, "RNlUf9U8HwAPdnD8z6Y+7RSlN7/8YMwlSqgwuXgSpt0=");

        let login: serde_json::Value =
            serde_json::from_str(&creds.ws_login_frame("1700000000")).unwrap();
        assert_eq!(login["op"], "login");
        assert_eq!(login["args"][0]["apiKey"], "test-key");
        assert_eq!(login["args"][0]["passphrase"], "test-pass");
        assert_eq!(login["args"][0]["timestamp"], "1700000000");
        assert_eq!(
            login["args"][0]["sign"],
            "42iLQg1R7HRO8mYX1Hwh3DAadqVVL2uC07Mq413rtyE="
        );
    }

    #[test]
    fn debug_never_prints_the_secret_or_passphrase() {
        let text = format!("{:?}", credentials());
        assert!(!text.contains("test-secret"));
        assert!(!text.contains("test-pass"));
        assert!(!text.contains("test-key"));
        assert!(text.contains("<redacted>"));
    }

    #[test]
    fn timestamps_are_milliseconds_and_seconds() {
        let ms: u64 = rest_timestamp_now().parse().unwrap();
        let secs: u64 = ws_timestamp_now().parse().unwrap();
        assert!(ms / 1000 >= secs.saturating_sub(1) && ms / 1000 <= secs + 1);
    }
}

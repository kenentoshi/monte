//! Bitget UTA v3 API authentication: HMAC-SHA256 + Base64 signatures for
//! REST requests and private websocket logins.
//!
//! A REST request signs `timestamp + method + requestPath + body`, its
//! timestamp in Unix milliseconds and its path including the query string. A
//! login signs `timestamp + "GET" + "/user/verify"`, its timestamp in Unix
//! seconds, afresh for every connection: Bitget refuses one over 30 s old.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde_json::json;

pub use crate::strategy_key::api_key_fingerprint;

/// Unix epoch milliseconds, as a REST request's `ACCESS-TIMESTAMP`.
pub fn rest_timestamp_now() -> String {
    (crate::worker::now_timestamp_ns() / 1_000_000).to_string()
}

/// Credentials for a Bitget API key.
#[derive(Clone, Default)]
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

impl BitgetCredentials {
    fn sign(&self, prehash: &str) -> String {
        let (key, text) = (self.secret_key.as_bytes(), prehash.as_bytes());
        BASE64.encode(crate::signing::hmac::<sha2::Sha256>(key, text))
    }

    /// The `(name, value)` headers that sign a REST request; `request_path`
    /// includes its query string.
    pub fn rest_headers(
        &self,
        timestamp_ms: &str,
        method: &str,
        request_path: &str,
        body: &str,
    ) -> [(&'static str, String); 5] {
        let prehash = format!("{timestamp_ms}{method}{request_path}{body}");
        [
            ("ACCESS-KEY", self.api_key.clone()),
            ("ACCESS-SIGN", self.sign(&prehash)),
            ("ACCESS-TIMESTAMP", timestamp_ms.to_owned()),
            ("ACCESS-PASSPHRASE", self.passphrase.clone()),
            ("locale", "en-US".to_owned()),
        ]
    }

    /// The websocket `login` frame for `timestamp_secs`.
    pub(crate) fn ws_login_frame(&self, timestamp_secs: &str) -> String {
        let sign = self.sign(&format!("{timestamp_secs}GET/user/verify"));
        let args = json!({"apiKey": self.api_key, "passphrase": self.passphrase,
                          "timestamp": timestamp_secs, "sign": sign});
        json!({"op": "login", "args": [args]}).to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Cross-checked all three signatures against BitgetLimited/v3-bitget-api-sdk
    /// at 9e6ee012, Python bitget.utils.sign(pre_hash(...), secret).
    /// Vectors computed with `openssl dgst -sha256 -hmac "$secret" -binary`.
    #[test]
    fn signatures_match_openssl_and_debug_prints_no_secret() {
        let credentials = BitgetCredentials {
            api_key: "test-key".to_owned(),
            secret_key: "test-secret-0123456789".to_owned(),
            passphrase: "test-pass".to_owned(),
        };
        let time = "1700000000000";
        let path = "/api/v3/trade/unfilled-orders?category=USDT-FUTURES&limit=100";
        let get = credentials.rest_headers(time, "GET", path, "");
        assert_eq!(get[1].1, "ZTMfudO9y0AXvDnjA9TK5mbknZ28+BAOXkDJfKqKPqc=");
        let sent = get.each_ref().map(|(name, value)| (*name, value.as_str()));
        assert_eq!(sent[0], ("ACCESS-KEY", "test-key"));
        assert_eq!(sent[2], ("ACCESS-TIMESTAMP", time));
        assert_eq!(sent[3], ("ACCESS-PASSPHRASE", "test-pass"));
        let path = "/api/v3/trade/countdown-cancel-all";
        let post = credentials.rest_headers(time, "POST", path, r#"{"countdown":"30"}"#);
        assert_eq!(post[1].1, "RNlUf9U8HwAPdnD8z6Y+7RSlN7/8YMwlSqgwuXgSpt0=");
        let args = json!([{"apiKey": "test-key", "passphrase": "test-pass", "timestamp": "1700000000",
                           "sign": "42iLQg1R7HRO8mYX1Hwh3DAadqVVL2uC07Mq413rtyE="}]);
        let login = credentials.ws_login_frame("1700000000");
        assert_eq!(login, json!({"op": "login", "args": args}).to_string());
        assert!(!format!("{credentials:?}").contains("test-"));
    }
}

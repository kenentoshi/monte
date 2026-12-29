use crate::{signing, wallet_balances::WalletBalance, worker::now_timestamp_ns};
use reqwest::{Client, Method, RequestBuilder};
use serde::{Deserialize, de::DeserializeOwned};
use std::time::Duration;
use zeroize::Zeroizing;

#[derive(Clone)]
pub struct Account {
    pub(super) market: String,
    id: String,
    pub(super) key: String,
    secret: Zeroizing<String>,
    pub(super) http: Client,
    pub(super) rest: String,
}
#[derive(Deserialize)]
pub(super) struct Reply<T> {
    pub success: bool,
    pub error: Option<String>,
    pub error_code: Option<String>,
    pub result: Option<T>,
    #[serde(rename = "pageInfo")]
    page: Option<Page>,
}
#[derive(Deserialize)]
struct Page {
    #[serde(rename = "nextCursor")]
    next: Option<String>,
}
#[derive(Deserialize)]
struct Identity {
    #[serde(rename = "accountID")]
    id: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Position {
    market: String,
    direction: String,
    net_quantity: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Margin {
    wallet_balance: String,
    available_margin: String,
    under_liquidation: bool,
}
pub(super) fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}
impl Account {
    pub fn new(id: String, market: String, key: String, secret: String) -> Result<Self, String> {
        let http = Client::builder()
            .timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(err)?;
        Ok(Self {
            id,
            market,
            key,
            secret: Zeroizing::new(secret),
            http,
            rest: super::REST.into(),
        })
    }
    pub fn fingerprint(&self) -> String {
        signing::api_key_fingerprint(&self.key)
    }
    pub(super) fn sign(&self, message: &str) -> String {
        hex::encode(signing::hmac::<sha2::Sha256>(
            self.secret.as_bytes(),
            message.as_bytes(),
        ))
    }
    pub(super) fn request(&self, m: Method, path: &str, body: String) -> RequestBuilder {
        let time = now_timestamp_ns() / 1_000_000;
        let sig = self.sign(&format!("{time}{m}{path}{body}"));
        self.http
            .request(m, format!("{}{path}", self.rest))
            .header("ONDO-KEY-ID", &self.key)
            .header("ONDO-TIMESTAMP", time)
            .header("ONDO-SIGN", sig)
            .header("Content-Type", "application/json")
            .body(body)
    }
    async fn page<T: DeserializeOwned>(&self, path: &str) -> Result<(T, Option<String>), String> {
        let reply: Reply<T> = self
            .request(Method::GET, path, String::new())
            .send()
            .await
            .map_err(err)?
            .error_for_status()
            .map_err(err)?
            .json()
            .await
            .map_err(err)?;
        if !reply.success {
            return Err(reply.error.unwrap_or_else(|| "Ondo read refused".into()));
        }
        let next = reply.page.and_then(|p| p.next).filter(|s| !s.is_empty());
        Ok((reply.result.ok_or("missing Ondo result")?, next))
    }
    pub(super) async fn read<T: DeserializeOwned>(&self, path: &str) -> Result<T, String> {
        let (result, next) = self.page(path).await?;
        if next.is_some() {
            return Err("incomplete Ondo account page".into());
        }
        Ok(result)
    }
    pub(super) async fn open_orders<T: DeserializeOwned>(&self) -> Result<Vec<T>, String> {
        const PATH: &str = "/v1/perps/orders?status=open";
        let (mut orders, mut next) = self.page::<Vec<T>>(PATH).await?;
        let mut seen = std::collections::HashSet::new();
        while let Some(cursor) = next {
            let mut url = reqwest::Url::parse(&format!("{}{PATH}", self.rest)).map_err(err)?;
            url.query_pairs_mut().append_pair("cursor", &cursor);
            if !seen.insert(cursor) {
                return Err("repeated Ondo order cursor".into());
            }
            // Sign the encoded query exactly as it goes on the wire.
            let path = format!("{}?{}", url.path(), url.query().unwrap());
            let (page, cursor) = self.page::<Vec<T>>(&path).await?;
            orders.extend(page);
            next = cursor;
        }
        Ok(orders)
    }
    pub(super) async fn verify_no_triggers(&self) -> Result<(), String> {
        for path in ["/v1/perps/twap/orders/running", "/v1/perps/stop_order"] {
            if !self
                .read::<Vec<serde::de::IgnoredAny>>(path)
                .await?
                .is_empty()
            {
                return Err(format!("unmanaged Ondo orders at {path}"));
            }
        }
        Ok(())
    }
    pub(super) async fn verify(&self) -> Result<(), String> {
        if self.read::<Identity>("/v1/account").await?.id != self.id {
            return Err("Ondo account ID mismatch".into());
        }
        Ok(())
    }
    pub(super) async fn position(&self) -> Result<f64, String> {
        let positions: Vec<Position> = self.read("/v1/perps/positions").await?;
        let Some(p) = positions.into_iter().find(|p| p.market == self.market) else {
            return Ok(0.);
        };
        let n = p.net_quantity.parse::<f64>().map_err(err)?;
        match p.direction.as_str() {
            "long" if n.is_finite() => Ok(n.abs()),
            "short" if n.is_finite() => Ok(-n.abs()),
            "neutral" if n == 0. => Ok(0.),
            _ => Err("invalid Ondo position".into()),
        }
    }
    pub fn balances(&self) -> Result<Vec<WalletBalance>, String> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(err)?
            .block_on(async {
                self.verify().await?;
                let m: Margin = self.read("/v1/perps/balance").await?;
                if m.under_liquidation {
                    return Err("Ondo account in liquidation".into());
                }
                Ok(vec![
                    WalletBalance {
                        kind: "deposited collateral".into(),
                        asset: "USD".into(),
                        amount: m.wallet_balance,
                    },
                    WalletBalance {
                        kind: "available_margin".into(),
                        asset: "USD".into(),
                        amount: m.available_margin,
                    },
                    WalletBalance {
                        kind: "position".into(),
                        asset: self.market.clone(),
                        amount: self.position().await?.to_string(),
                    },
                ])
            })
    }
}

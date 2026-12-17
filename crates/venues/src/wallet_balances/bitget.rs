use super::{Result, WalletBalance};
use crate::evm::EvmError;
use serde::Deserialize;
use std::time::Duration;

const ASSETS_PATH: &str = "/api/v3/account/assets";

/// A decimal Bitget writes as a string (or, defensively, a number).
#[derive(Deserialize)]
#[serde(untagged)]
enum Amount {
    Text(String),
    Number(serde_json::Number),
}

impl Amount {
    fn text(&self) -> String {
        match self {
            Self::Text(text) => text.clone(),
            Self::Number(number) => number.to_string(),
        }
    }
}

#[derive(Deserialize)]
struct AssetsResponse {
    code: String,
    #[serde(default)]
    msg: String,
    data: Option<AssetsData>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AssetsData {
    #[serde(default)]
    account_equity: Option<Amount>,
    #[serde(default)]
    assets: Option<Vec<AssetRow>>,
}

#[derive(Deserialize)]
struct AssetRow {
    coin: String,
    #[serde(default)]
    equity: Option<Amount>,
    #[serde(default)]
    balance: Option<Amount>,
}

/// Read a Bitget unified trading account's balances from
/// `GET /api/v3/account/assets`: the quote coin's equity (the perpetual's
/// collateral), the base coin's when the account holds any, and the account's
/// total equity in USD.
pub(super) fn read_bitget_balances(
    rest_url: &str,
    base: &str,
    quote: &str,
    credentials: &crate::bitget::BitgetCredentials,
) -> Result<Vec<WalletBalance>> {
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|error| EvmError::new(format!("Bitget HTTP client: {error}")))?;
    let timestamp = crate::bitget::signing::rest_timestamp_now();
    let mut request = client.get(format!("{}{ASSETS_PATH}", rest_url.trim_end_matches('/')));
    for (name, value) in credentials.rest_headers(&timestamp, "GET", ASSETS_PATH, "") {
        request = request.header(name, value);
    }
    let body = request
        .send()
        .and_then(reqwest::blocking::Response::text)
        .map_err(|error| {
            EvmError::new(format!("Bitget account assets: {}", error.without_url()))
        })?;
    parse_bitget_assets(&body, base, quote)
}

pub(super) fn parse_bitget_assets(
    body: &str,
    base: &str,
    quote: &str,
) -> Result<Vec<WalletBalance>> {
    let response: AssetsResponse = serde_json::from_str(body)
        .map_err(|error| EvmError::new(format!("Bitget account assets unreadable: {error}")))?;
    if response.code != "00000" {
        return Err(EvmError::new(format!(
            "Bitget account assets refused ({}): {}",
            response.code, response.msg
        )));
    }
    let data = response
        .data
        .ok_or_else(|| EvmError::new("Bitget account assets carry no data"))?;
    let assets = data.assets.unwrap_or_default();
    let amount_of = |coin: &str| {
        assets
            .iter()
            .find(|row| row.coin.eq_ignore_ascii_case(coin))
            .and_then(|row| row.equity.as_ref().or(row.balance.as_ref()))
            .map(Amount::text)
    };
    let mut balances = vec![WalletBalance {
        asset: quote.to_owned(),
        amount: amount_of(quote).unwrap_or_else(|| "0".to_owned()),
        kind: "deposited collateral".into(),
    }];
    if let Some(amount) = amount_of(base) {
        balances.push(WalletBalance {
            asset: base.to_owned(),
            amount,
            kind: "deposited".into(),
        });
    }
    if let Some(equity) = data.account_equity.as_ref().map(Amount::text) {
        balances.push(WalletBalance {
            asset: "USD".to_owned(),
            amount: equity,
            kind: "account equity".into(),
        });
    }
    Ok(balances)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The shape of a mainnet `GET /api/v3/account/assets` answer (amounts
    /// made up).
    const ASSETS: &str = r#"{
        "code": "00000",
        "msg": "success",
        "requestTime": 1797496960000,
        "data": {
            "accountEquity": "1234.5",
            "usdtEquity": "1234.5",
            "effEquity": "1200",
            "unrealisedPnl": "0",
            "assets": [
                {"coin": "USDT", "available": "1000", "balance": "1100", "equity": "1100.25",
                 "locked": "100", "usdValue": "1100.25", "debt": "0", "bonus": "0"},
                {"coin": "ETH", "available": "0.5", "balance": "0.5", "equity": "0.5"}
            ]
        }
    }"#;

    #[test]
    fn reads_quote_equity_base_and_account_equity() {
        let balances = parse_bitget_assets(ASSETS, "ETH", "USDT").unwrap();
        let rows: Vec<(&str, &str, &str)> = balances
            .iter()
            .map(|b| (b.asset.as_str(), b.amount.as_str(), b.kind.as_str()))
            .collect();
        assert_eq!(
            rows,
            [
                ("USDT", "1100.25", "deposited collateral"),
                ("ETH", "0.5", "deposited"),
                ("USD", "1234.5", "account equity"),
            ]
        );
    }

    #[test]
    fn an_empty_account_reads_zero_collateral_and_a_refusal_is_an_error() {
        let empty = r#"{"code":"00000","msg":"success","data":{"accountEquity":0,"assets":null}}"#;
        let balances = parse_bitget_assets(empty, "BTC", "USDT").unwrap();
        assert_eq!(balances[0].amount, "0");
        assert_eq!(balances[1].amount, "0");
        assert_eq!(balances.len(), 2);
        let refused = r#"{"code":"40009","msg":"sign signature error","data":null}"#;
        assert!(parse_bitget_assets(refused, "BTC", "USDT").is_err());
    }
}

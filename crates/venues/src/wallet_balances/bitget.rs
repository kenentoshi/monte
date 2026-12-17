use super::{Result, WalletBalance};
use crate::evm::EvmError;
use serde::Deserialize;
use std::time::Duration;

const ASSETS_PATH: &str = "/api/v3/account/assets";
const POSITION_PATH: &str = "/api/v3/position/current-position";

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

/// Just the code of an answer.
#[derive(Deserialize)]
struct Answer {
    code: String,
    #[serde(default)]
    msg: String,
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
/// total equity in USD; then the USDT-FUTURES `symbol`'s signed position from
/// `GET /api/v3/position/current-position`, in base units.
pub(super) fn read_bitget_balances(
    rest_url: &str,
    symbol: &str,
    base: &str,
    quote: &str,
    credentials: &crate::bitget::BitgetCredentials,
) -> Result<Vec<WalletBalance>> {
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|error| EvmError::new(format!("Bitget HTTP client: {error}")))?;
    let rest_url = rest_url.trim_end_matches('/');
    let get = |path: &str, what: &str| {
        let timestamp = crate::bitget::signing::rest_timestamp_now();
        let mut request = client.get(format!("{rest_url}{path}"));
        for (name, value) in credentials.rest_headers(&timestamp, "GET", path, "") {
            request = request.header(name, value);
        }
        request
            .send()
            .and_then(reqwest::blocking::Response::text)
            .map_err(|error| EvmError::new(format!("Bitget {what}: {}", error.without_url())))
    };
    let mut balances = parse_bitget_assets(&get(ASSETS_PATH, "account assets")?, base, quote)?;
    let position_path = format!("{POSITION_PATH}?category=USDT-FUTURES&symbol={symbol}");
    let position = get(&position_path, "current position")?;
    balances.push(parse_bitget_position(&position, symbol, base)?);
    Ok(balances)
}

/// `symbol`'s signed position in base units, as a `"position"` row of
/// `base`, read as order entry reads it: flat when Bitget lists none, an error
/// on a row it cannot read.
pub(super) fn parse_bitget_position(body: &str, symbol: &str, base: &str) -> Result<WalletBalance> {
    let answer: Answer = serde_json::from_str(body)
        .map_err(|error| EvmError::new(format!("Bitget current position unreadable: {error}")))?;
    if answer.code != "00000" {
        return Err(EvmError::new(format!(
            "Bitget current position refused ({}): {}",
            answer.code, answer.msg
        )));
    }
    let sides = crate::bitget::position_sides(body, symbol)
        .map_err(|error| EvmError::new(error.to_string()))?;
    let mut position = 0.0;
    for side in &sides {
        let size = side
            .size
            .parse::<f64>()
            .ok()
            .filter(|size| size.is_finite())
            .ok_or_else(|| {
                EvmError::new(format!(
                    "Bitget current position of {symbol} has size {:?}",
                    side.size
                ))
            })?;
        position += if side.long { size } else { -size };
    }
    Ok(WalletBalance {
        asset: base.to_owned(),
        amount: position.to_string(),
        kind: "position".into(),
    })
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

    /// Long and short rows sign the position; Bitget lists none when flat;
    /// a row missing its side or size, or a refusal, is an error, never flat.
    #[test]
    fn reads_the_contracts_signed_position() {
        let answer =
            |list: &str| format!(r#"{{"code":"00000","msg":"success","data":{{"list":{list}}}}}"#);
        let amount = |list: &str| {
            parse_bitget_position(&answer(list), "ETHUSDT", "ETH")
                .map(|row| (row.asset, row.amount, row.kind))
        };
        let long = r#"[{"symbol":"ETHUSDT","posSide":"long","total":"0.05"}]"#;
        let short = r#"[{"symbol":"ETHUSDT","posSide":"short","total":"0.03"},
                        {"symbol":"BTCUSDT","posSide":"long","total":"1"}]"#;
        assert_eq!(
            amount(long).unwrap(),
            ("ETH".to_owned(), "0.05".to_owned(), "position".to_owned())
        );
        // The row mainnet returned for 0.01 held long; its negative
        // `openFeeTotal` is the opening fee and is not read.
        let mainnet = r#"[{"category":"USDT-FUTURES","symbol":"ETHUSDT","marginCoin":"USDT",
                          "holdMode":"one_way_mode","posSide":"long","marginMode":"crossed",
                          "leverage":"20","total":"0.01","available":"0.01","frozen":"0",
                          "avgPrice":"1475.09","openFeeTotal":"-0.0033927"}]"#;
        assert_eq!(amount(mainnet).unwrap().1, "0.01");
        assert_eq!(amount(short).unwrap().1, "-0.03");
        assert_eq!(amount("null").unwrap().1, "0");
        assert_eq!(amount("[]").unwrap().1, "0");
        for bad in [
            r#"[{"symbol":"ETHUSDT","total":"0.05"}]"#,
            r#"[{"symbol":"ETHUSDT","posSide":"long"}]"#,
            r#"[{"posSide":"long","total":"0.05"}]"#,
            r#"[{"symbol":"ETHUSDT","posSide":"long","total":"lots"}]"#,
        ] {
            assert!(amount(bad).is_err(), "{bad}");
        }
        let refused = r#"{"code":"40009","msg":"sign signature error","data":null}"#;
        assert!(parse_bitget_position(refused, "ETHUSDT", "ETH").is_err());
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

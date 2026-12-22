//! Read-only looks at an account before it trades: how it pools its balances,
//! and the staking balance its priority fees are paid from.
//!
//! Neither asks for a key. Each fails on an answer it does not know, so a
//! check built on one stops rather than assumes.

use super::post_info;
use crate::evm::hex::{address_hex, parse_contract_address};
use serde::{Deserialize, Deserializer, de::Error as _};
use serde_json::{Value, json};

/// How an account pools its balances across spot and the perp dexes: the
/// `userAbstraction` response, with every state the [info endpoint
/// docs](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint#query-a-users-abstraction-state)
/// list. Any other fails to parse.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum HyperliquidUserAbstraction {
    /// The account never chose one; also the answer for an unused address.
    Default,
    /// Turned off: each dex and spot hold their own balance.
    Disabled,
    DexAbstraction,
    UnifiedAccount,
    PortfolioMargin,
}

/// An account's staking balances, in HYPE: the `delegatorSummary` response. An
/// address that never staked has zeros.
#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HyperliquidDelegatorSummary {
    /// Staked with validators.
    #[serde(deserialize_with = "hype")]
    pub delegated: f64,
    /// In the staking balance but with no validator: what priority fees are
    /// charged to.
    #[serde(deserialize_with = "hype")]
    pub undelegated: f64,
    /// On its way back to the spot balance.
    #[serde(deserialize_with = "hype")]
    pub total_pending_withdrawal: f64,
    pub n_pending_withdrawals: u64,
}

/// An amount of HYPE, which the venue writes as a decimal string.
fn hype<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
    let text = String::deserialize(deserializer)?;
    text.parse()
        .ok()
        .filter(|amount: &f64| amount.is_finite() && *amount >= 0.0)
        .ok_or_else(|| D::Error::custom(format!("{text:?} is no amount of HYPE")))
}

/// How the account at `user` (`0x` and 40 hex digits) pools its balances, from
/// the info API at `info_url`.
pub async fn fetch_user_abstraction(
    http: &reqwest::Client,
    info_url: &str,
    user: &str,
) -> Result<HyperliquidUserAbstraction, String> {
    post_info(http, info_url, account_request("userAbstraction", user)?).await
}

/// The staking balances of the account at `user` (`0x` and 40 hex digits),
/// from the info API at `info_url`.
pub async fn fetch_delegator_summary(
    http: &reqwest::Client,
    info_url: &str,
    user: &str,
) -> Result<HyperliquidDelegatorSummary, String> {
    post_info(http, info_url, account_request("delegatorSummary", user)?).await
}

/// The venue answers for any address, a mistyped one as an unused account, so
/// at least one that is no account's is refused here.
fn account_request(kind: &str, user: &str) -> Result<Value, String> {
    let user = parse_contract_address(user)
        .map_err(|error| format!("invalid Hyperliquid account address {user:?}: {error}"))?;
    Ok(json!({ "type": kind, "user": address_hex(&user) }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hyperliquid::DEFAULT_INFO_URL;

    #[test]
    fn every_documented_abstraction_state_parses_and_no_other() {
        use HyperliquidUserAbstraction::*;
        for (answer, state) in [
            (r#""default""#, Default),
            (r#""disabled""#, Disabled),
            (r#""dexAbstraction""#, DexAbstraction),
            (r#""unifiedAccount""#, UnifiedAccount),
            (r#""portfolioMargin""#, PortfolioMargin),
        ] {
            let parsed: HyperliquidUserAbstraction = serde_json::from_str(answer).unwrap();
            assert_eq!(parsed, state, "{answer}");
        }
        for answer in [
            r#""Default""#,
            r#""unified""#,
            r#""""#,
            "null",
            "true",
            "{}",
        ] {
            assert!(
                serde_json::from_str::<HyperliquidUserAbstraction>(answer).is_err(),
                "{answer}"
            );
        }
    }

    /// The first two answers are mainnet's, 2026-12-22: a validator's and an
    /// unused address's.
    #[test]
    fn a_delegator_summary_reads_its_decimal_strings() {
        let parse = |answer: &str| serde_json::from_str::<HyperliquidDelegatorSummary>(answer);
        assert_eq!(
            parse(
                r#"{"delegated":"10092.87873375","undelegated":"244.52311835","totalPendingWithdrawal":"555.89074656","nPendingWithdrawals":3}"#
            )
            .unwrap(),
            HyperliquidDelegatorSummary {
                delegated: 10_092.878_733_75,
                undelegated: 244.523_118_35,
                total_pending_withdrawal: 555.890_746_56,
                n_pending_withdrawals: 3,
            }
        );
        assert_eq!(
            parse(
                r#"{"delegated":"0.0","undelegated":"0.0","totalPendingWithdrawal":"0.0","nPendingWithdrawals":0}"#
            )
            .unwrap(),
            HyperliquidDelegatorSummary {
                delegated: 0.0,
                undelegated: 0.0,
                total_pending_withdrawal: 0.0,
                n_pending_withdrawals: 0,
            }
        );
        // A balance that is missing or no amount is an error, never zero.
        for undelegated in [
            "",
            r#""undelegated":null,"#,
            r#""undelegated":1.5,"#,
            r#""undelegated":"","#,
            r#""undelegated":"NaN","#,
            r#""undelegated":"inf","#,
            r#""undelegated":"-1.0","#,
        ] {
            let answer = format!(
                r#"{{"delegated":"0.0",{undelegated}"totalPendingWithdrawal":"0.0","nPendingWithdrawals":0}}"#
            );
            assert!(parse(&answer).is_err(), "{answer}");
        }
    }

    #[test]
    fn an_account_request_names_a_real_address_in_lowercase() {
        assert_eq!(
            account_request(
                "delegatorSummary",
                "0xAbCdEf0123456789aBcDeF0123456789AbCdEf01"
            ),
            Ok(json!({
                "type": "delegatorSummary",
                "user": "0xabcdef0123456789abcdef0123456789abcdef01",
            }))
        );
        let zero = format!("0x{:040x}", 0);
        for user in [
            "",
            "0x",
            "0xabcdef",
            "abcdef0123456789abcdef0123456789abcdef01",
            &zero,
        ] {
            let error = account_request("userAbstraction", user).unwrap_err();
            assert!(
                error.starts_with("invalid Hyperliquid account address"),
                "{user:?}: {error}"
            );
        }
    }

    /// The live info API still answers in these shapes, for the first
    /// validators it lists. Run with
    /// `cargo test -p monte-venues -- --ignored live_api`.
    #[tokio::test]
    #[ignore = "calls the live Hyperliquid API"]
    async fn live_api_answers_the_preflight_queries() {
        let http = reqwest::Client::new();
        let request = json!({ "type": "validatorSummaries" });
        let validators: Vec<Value> = post_info(&http, DEFAULT_INFO_URL, request).await.unwrap();
        let mut staked = false;
        for validator in validators.iter().take(5) {
            let user = validator["validator"].as_str().unwrap();
            let state = fetch_user_abstraction(&http, DEFAULT_INFO_URL, user)
                .await
                .unwrap();
            let summary = fetch_delegator_summary(&http, DEFAULT_INFO_URL, user)
                .await
                .unwrap();
            println!("{state:?} {summary:?}");
            staked |= summary.delegated > 0.0;
        }
        assert!(staked, "no validator has a delegated balance");
    }
}

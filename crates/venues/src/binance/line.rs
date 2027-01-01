//! Which USD-M endpoints a session trades over, and the check that keeps it off
//! the portfolio-margin API and off a mix of lines.
//!
//! Order entry here is written against the classic USD-M API (`/fapi`): its
//! dead-man switch, its position, and its commission rates. A portfolio-margin
//! account trades through `/papi`, where none of them mean the same thing, so
//! an endpoint that points there is refused whatever else is configured.

use super::{BinanceNetwork, Category};
use reqwest::Url;

const DEDICATED_REST_URL: &str = "https://fapi-mm.binance.com";
const DEDICATED_WS_API_URL: &str = "wss://ws-fapi-mm.binance.com/ws-fapi/v1";
const DEDICATED_USER_STREAM_URL: &str = "wss://fstream-mm.binance.com/private/ws";
const DEDICATED_HOST_SUFFIX: &str = "-mm.binance.com";

/// The line to Binance's USD-M matching engine.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FuturesLine {
    #[default]
    Public,
    /// The market-maker endpoints, which Binance opens to approved accounts on
    /// mainnet only.
    Dedicated,
}

/// The three USD-M endpoints one session uses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UsdmEndpoints {
    pub rest_url: &'static str,
    pub ws_api_url: &'static str,
    pub user_stream_url: &'static str,
}

impl FuturesLine {
    pub fn endpoints(self, network: BinanceNetwork) -> Result<UsdmEndpoints, String> {
        match (self, network) {
            (Self::Public, _) => Ok(UsdmEndpoints {
                rest_url: network.usdm_rest_url(),
                ws_api_url: network.usdm_ws_api_url(),
                user_stream_url: network.usdm_user_stream_url(),
            }),
            (Self::Dedicated, BinanceNetwork::Mainnet) => Ok(UsdmEndpoints {
                rest_url: DEDICATED_REST_URL,
                ws_api_url: DEDICATED_WS_API_URL,
                user_stream_url: DEDICATED_USER_STREAM_URL,
            }),
            (Self::Dedicated, BinanceNetwork::Testnet) => {
                Err("the dedicated USD-M line exists on mainnet only, not on testnet".to_owned())
            }
        }
    }
}

/// Refuse a portfolio-margin endpoint, and a dedicated endpoint next to one
/// that is not: orders sent to one deployment while fills are read from
/// another would leave the session blind.
pub(super) fn check_endpoints(
    category: Category,
    rest_url: &str,
    ws_api_url: &str,
    user_stream_url: Option<&str>,
) -> Result<(), String> {
    let mut dedicated = Vec::new();
    for text in [Some(rest_url), Some(ws_api_url), user_stream_url]
        .into_iter()
        .flatten()
    {
        let url = Url::parse(text).map_err(|e| format!("Binance endpoint {text:?}: {e}"))?;
        let host = url.host_str().unwrap_or_default().to_ascii_lowercase();
        let unified_path = url.path_segments().is_some_and(|mut segments| {
            segments
                .any(|part| part.eq_ignore_ascii_case("papi") || part.eq_ignore_ascii_case("pm"))
        });
        if host.split('.').any(|label| label.contains("papi")) || unified_path {
            return Err(format!(
                "Binance endpoint {text:?} is the portfolio-margin API (/papi); only classic \
                 USD-M accounts are supported"
            ));
        }
        dedicated.push(host.ends_with(DEDICATED_HOST_SUFFIX));
    }
    if !dedicated.contains(&true) {
        return Ok(());
    }
    if category != Category::Perp {
        return Err("the dedicated Binance line is for USD-M perps, not spot".to_owned());
    }
    if dedicated.contains(&false) {
        return Err(format!(
            "Binance endpoints mix the dedicated line with another one: {rest_url}, \
             {ws_api_url}, {}",
            user_stream_url.unwrap_or("no user stream")
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(rest: &str, ws_api: &str, stream: &str) -> Result<(), String> {
        check_endpoints(Category::Perp, rest, ws_api, Some(stream))
    }

    #[test]
    fn every_line_passes_its_own_check() {
        for network in [BinanceNetwork::Mainnet, BinanceNetwork::Testnet] {
            let line = FuturesLine::Public.endpoints(network).unwrap();
            check(line.rest_url, line.ws_api_url, line.user_stream_url).unwrap();
            check_endpoints(
                Category::Spot,
                network.spot_rest_url(),
                network.spot_ws_api_url(),
                None,
            )
            .unwrap();
        }
        let line = FuturesLine::Dedicated
            .endpoints(BinanceNetwork::Mainnet)
            .unwrap();
        assert_eq!(line.ws_api_url, "wss://ws-fapi-mm.binance.com/ws-fapi/v1");
        check(line.rest_url, line.ws_api_url, line.user_stream_url).unwrap();
    }

    #[test]
    fn refuses_the_dedicated_line_on_testnet() {
        let error = FuturesLine::Dedicated
            .endpoints(BinanceNetwork::Testnet)
            .unwrap_err();
        assert!(error.contains("mainnet only"), "{error}");
    }

    #[test]
    fn refuses_portfolio_margin_endpoints() {
        let line = FuturesLine::Public
            .endpoints(BinanceNetwork::Mainnet)
            .unwrap();
        for (rest, ws_api, stream) in [
            (
                "https://papi.binance.com",
                line.ws_api_url,
                line.user_stream_url,
            ),
            (
                "https://fapi.binance.com/papi/v1",
                line.ws_api_url,
                line.user_stream_url,
            ),
            (
                "https://fapi.binance.com/PAPI",
                line.ws_api_url,
                line.user_stream_url,
            ),
            (
                line.rest_url,
                line.ws_api_url,
                "wss://fstream.binance.com/pm/ws",
            ),
            (
                line.rest_url,
                "wss://ws-papi.binance.com/ws",
                line.user_stream_url,
            ),
        ] {
            let error = check(rest, ws_api, stream).unwrap_err();
            assert!(error.contains("/papi"), "{rest} {ws_api} {stream}: {error}");
        }
    }

    #[test]
    fn refuses_a_mix_of_lines() {
        let public = FuturesLine::Public
            .endpoints(BinanceNetwork::Mainnet)
            .unwrap();
        let testnet = FuturesLine::Public
            .endpoints(BinanceNetwork::Testnet)
            .unwrap();
        for other in [public, testnet] {
            assert!(check(other.rest_url, DEDICATED_WS_API_URL, other.user_stream_url).is_err());
            assert!(
                check(
                    DEDICATED_REST_URL,
                    DEDICATED_WS_API_URL,
                    other.user_stream_url
                )
                .is_err()
            );
        }
        assert!(
            check_endpoints(
                Category::Spot,
                DEDICATED_REST_URL,
                DEDICATED_WS_API_URL,
                None
            )
            .is_err()
        );
    }
}

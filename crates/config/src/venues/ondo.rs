use crate::{
    ValidationError,
    validation::{
        validate_env_names, validate_order_caps, validate_positive_option,
        validate_venue_instrument,
    },
};
use monte_core::InstrumentId;
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OndoVenueConfig {
    pub instrument: Option<InstrumentId>,
    pub market: String,
    pub account_id: String,
    pub tick_size: Option<f64>,
    pub api_key_env: Option<String>,
    pub api_secret_env: Option<String>,
    pub max_order_quantity: Option<f64>,
    pub max_order_quote_notional: Option<f64>,
}
impl OndoVenueConfig {
    pub fn api_key_env(&self) -> &str {
        self.api_key_env.as_deref().unwrap_or("ONDO_API_KEY")
    }
    pub fn api_secret_env(&self) -> &str {
        self.api_secret_env.as_deref().unwrap_or("ONDO_API_SECRET")
    }
    pub(crate) fn validate(&self, errors: &mut Vec<ValidationError>) {
        validate_venue_instrument(self.instrument.as_ref(), "ONDO.", "ONDO", errors);
        validate_positive_option(self.tick_size, "venue.tick_size", errors);
        if self.tick_size.is_none() {
            errors.push(ValidationError::new("venue.tick_size", "required"))
        }
        if self.account_id.is_empty() || !self.account_id.bytes().all(|b| b.is_ascii_digit()) {
            errors.push(ValidationError::new(
                "venue.account_id",
                "expected numeric Ondo account ID",
            ))
        }
        if !self.market.strip_suffix("-USD.P").is_some_and(|base| {
            !base.is_empty()
                && base.bytes().all(|b| b.is_ascii_alphanumeric())
                && self.instrument.as_ref().is_some_and(|id| {
                    id.as_str() == format!("ONDO.{}USDP", base.to_ascii_uppercase())
                })
        }) {
            errors.push(ValidationError::new(
                "venue.market",
                "expected native USD perpetual matching instrument",
            ))
        }
        validate_env_names(
            &[
                (self.api_key_env.as_deref(), "venue.api_key_env"),
                (self.api_secret_env.as_deref(), "venue.api_secret_env"),
            ],
            errors,
        );
        validate_order_caps(
            self.max_order_quantity,
            self.max_order_quote_notional,
            errors,
        );
    }
}

#[cfg(test)]
mod tests {
    use crate::{KeyUse, VenueConfig};

    #[test]
    fn ondo_checks_accounts_and_effective_keys_across_markets() {
        let check = |account: &str, key: &str| {
            let venues: Vec<VenueConfig> = serde_json::from_value(serde_json::json!([
                {"type":"Ondo","instrument":"ONDO.BTCUSDP","market":"BTC-USD.P",
                 "account_id":"123","tick_size":1},
                {"type":"Ondo","instrument":"ONDO.ETHUSDP","market":"ETH-USD.P",
                 "account_id":account,"tick_size":1,"api_key_env":key}
            ]))
            .unwrap();
            let mut errors = Vec::new();
            crate::validation::validate_venues(&venues, true, &mut errors);
            errors.into_iter().map(|e| e.path).collect::<Vec<_>>()
        };
        assert!(check("456", "ETH_KEY").is_empty());
        assert_eq!(check("123", "ETH_KEY"), ["venues[1].account_id"]);
        assert_eq!(check("456", "ONDO_API_KEY"), ["venues[1].api_key_env"]);
    }

    #[test]
    fn ondo_requires_matching_native_market_and_a_dedicated_account() {
        let venue: VenueConfig = serde_json::from_value(serde_json::json!({
            "type":"Ondo","instrument":"ONDO.BTCUSDP","market":"BTC-USD.P",
            "account_id":"123","tick_size":1
        }))
        .unwrap();
        assert_eq!(venue.key_use(), KeyUse::Unshared);
        assert!(!venue.signs_with_key());
        let VenueConfig::Ondo(mut v) = venue else {
            panic!()
        };
        let mut errors = Vec::new();
        v.validate(&mut errors);
        assert!(errors.is_empty(), "{errors:?}");
        v.market = "ETH-USD.P".into();
        v.account_id.clear();
        v.validate(&mut errors);
        assert_eq!(errors.len(), 2);
    }
}

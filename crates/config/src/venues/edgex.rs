use crate::validation::{
    ValidationError, validate_env_names, validate_nonzero_options, validate_order_caps,
};
use monte_core::InstrumentId;
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdgeXVenueConfig {
    pub instrument: Option<InstrumentId>,
    pub contract_id: u64,
    pub account_id: u64,
    pub tick_size: Option<f64>,
    pub private_key_env: Option<String>,
    pub api_key_env: Option<String>,
    pub api_secret_env: Option<String>,
    pub passphrase_env: Option<String>,
    pub shutdown_grace_secs: Option<u64>,
    pub max_order_quantity: Option<f64>,
    pub max_order_quote_notional: Option<f64>,
}

impl EdgeXVenueConfig {
    pub fn api_key_env(&self) -> &str {
        self.api_key_env.as_deref().unwrap_or("EDGEX_API_KEY")
    }
    pub(crate) fn validate(&self, errors: &mut Vec<ValidationError>) {
        if !self
            .instrument
            .as_ref()
            .is_some_and(|id| id.as_str().starts_with("EDGEX.") && id.as_str().ends_with("USDCP"))
        {
            errors.push(ValidationError::new(
                "venue.instrument",
                "expected an EDGEX USDC perpetual",
            ))
        }
        if !self.tick_size.is_some_and(|v| v.is_finite() && v > 0.) {
            errors.push(ValidationError::new(
                "venue.tick_size",
                "expected a positive tick",
            ))
        }
        validate_nonzero_options(
            &[
                (Some(self.contract_id), "venue.contract_id"),
                (Some(self.account_id), "venue.account_id"),
                (self.shutdown_grace_secs, "venue.shutdown_grace_secs"),
            ],
            errors,
        );
        validate_env_names(
            &[
                (self.api_key_env.as_deref(), "venue.api_key_env"),
                (self.api_secret_env.as_deref(), "venue.api_secret_env"),
                (self.passphrase_env.as_deref(), "venue.passphrase_env"),
            ],
            errors,
        );
        validate_order_caps(
            self.max_order_quantity,
            self.max_order_quote_notional,
            errors,
        )
    }
}

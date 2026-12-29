//! Pools identified by their own contract address and emitting v3 events.
use super::venue::deserialize_non_null_string;
use crate::evm_rpc::RpcLog;
use crate::onchain::resolve::listed_once;
use crate::univ3::events::{burn_topic, mint_topic, swap_topic};
use anyhow::{Result, anyhow};
use monte_venues::evm::hex::{address_hex, parse_contract_address};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct RecordedPool {
    pub(crate) chain_id: u64,
    pool_address: String,
    #[serde(default, deserialize_with = "deserialize_non_null_string")]
    pub(crate) factory_address: Option<String>,
    #[serde(default, deserialize_with = "deserialize_non_null_string")]
    pub(crate) expected_instrument: Option<String>,
}

impl RecordedPool {
    pub(crate) fn addresses(venue: &str, entries: &[Self]) -> Result<Vec<String>> {
        listed_once(
            &format!("{venue} pool address"),
            entries
                .iter()
                .map(|entry| entry.pool_address.to_ascii_lowercase())
                .collect(),
        )
    }

    /// A factory override also works on chains without a default factory.
    pub(crate) fn factory(
        &self,
        venue: &str,
        address: &str,
        default: &Result<&str, String>,
    ) -> Result<String> {
        match self.factory_address.as_deref() {
            Some(value) => {
                let parsed = parse_contract_address(value)
                    .map_err(|error| anyhow!("{venue} pool {address} factory_address: {error}"))?;
                Ok(address_hex(&parsed))
            }
            None => default
                .as_ref()
                .map(|s| s.to_string())
                .map_err(|err| anyhow!("{err}")),
        }
    }
}

pub(crate) fn log_filters<'a>(addresses: impl Iterator<Item = &'a str>) -> Vec<Value> {
    vec![json!({
        "address": addresses.collect::<Vec<_>>(),
        "topics": [[swap_topic(), mint_topic(), burn_topic()]],
    })]
}

pub(crate) fn pool_of<'a>(
    mut addresses: impl Iterator<Item = &'a str>,
    log: &RpcLog,
) -> Option<usize> {
    let address = log.address.as_ref()?;
    addresses.position(|pool| pool.eq_ignore_ascii_case(address))
}

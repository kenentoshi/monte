use super::MarketDefinition;
use crate::evm::{
    abi::{Word, address_word, keccak_signature, uint_word},
    eip712::{Eip712Domain, struct_hash_with_type_hash, typed_data_digest},
    hex::parse_contract_address,
    signer::EvmLocalSigner,
};
use crate::units::{DecimalStep, decimal_text};
use monte_core::{Side, TimeInForce};
use monte_execution::{RejectReason, SubmitOrderRequest};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const BASE: &str =
    "OrderBase(uint256 nonce,address signer,uint64 accountId,uint256 expirationTimestamp)";
const ORDER: &str = "LimitOrderParams(OrderBase base,int256 amountSynthetic,int256 amountCollateral,uint256 amountFee,uint64 assetIdSynthetic,uint64 assetIdCollateral,bool isBuyingSynthetic,bytes32 parentOrderHash,uint256 subOrderIndex)";
pub(super) type Fields = BTreeMap<&'static str, String>;

pub(super) struct Signer {
    signer: EvmLocalSigner,
    domain: Word,
    base_hash: Word,
    order_hash: Word,
    account: u64,
    contract: u64,
    quote: u64,
    synthetic_scale: u128,
    quote_scale: u128,
    tick: DecimalStep,
    step: DecimalStep,
    min: f64,
    max: f64,
    fee: u128,
}
fn resolution(s: &str) -> Result<u128, String> {
    let v = if let Some(hex) = s.strip_prefix("0x") {
        u128::from_str_radix(hex, 16)
    } else {
        s.parse()
    }
    .map_err(|e| e.to_string())?;
    if v == 0 {
        return Err("zero resolution".into());
    }
    Ok(v)
}
impl Signer {
    pub fn new(m: &MarketDefinition, account: u64, key: &str) -> Result<Self, String> {
        let domain = Eip712Domain {
            name: "EdgeX".into(),
            version: "1".into(),
            chain_id: m.chain_id.parse().map_err(|_| "invalid chain")?,
            verifying_contract: parse_contract_address(&m.contract_address)
                .map_err(|e| e.to_string())?,
        }
        .separator();
        let fee_grid = DecimalStep::parse("0.00000001", "EdgeX", "fee")?;
        Ok(Self {
            signer: EvmLocalSigner::from_private_key_hex(key).map_err(|e| e.to_string())?,
            domain,
            base_hash: keccak_signature(BASE),
            order_hash: keccak_signature(&format!("{ORDER}{BASE}")),
            account,
            contract: m.contract_id.parse().map_err(|_| "bad contract")?,
            quote: m.quote_coin_id.parse().map_err(|_| "bad quote")?,
            synthetic_scale: resolution(&m.resolution)?,
            quote_scale: resolution(&m.quote_resolution)?,
            tick: DecimalStep::parse(&m.tick_size, "EdgeX", "tick")?,
            step: DecimalStep::parse(&m.size_step, "EdgeX", "step")?,
            min: m.min_order_size.parse().map_err(|_| "bad minimum")?,
            max: m.max_order_size.parse().map_err(|_| "bad maximum")?,
            fee: fee_grid
                .parse_units(&m.maker_fee)?
                .max(fee_grid.parse_units(&m.taker_fee)?) as u128,
        })
    }
    pub fn order(
        &self,
        r: &SubmitOrderRequest,
        client: String,
        now: u64,
    ) -> Result<Fields, RejectReason> {
        use RejectReason::*;
        let tif = match (r.time_in_force, r.post_only) {
            (TimeInForce::Gtc, true) => "POST_ONLY",
            (TimeInForce::Gtc, false) => "GOOD_TIL_CANCEL",
            (TimeInForce::Ioc, false) => "IMMEDIATE_OR_CANCEL",
            _ => return Err(InvalidOrder("post-only IOC".into())),
        };
        let price = self
            .tick
            .positive_steps(r.price, "price")
            .map_err(InvalidPrice)?;
        let size = self
            .step
            .positive_steps(r.quantity, "size")
            .map_err(InvalidSize)?;
        if r.quantity < self.min || r.quantity > self.max {
            return Err(InvalidSize("outside EdgeX order limits".into()));
        }
        self.sign(price, size, client, r.side == Side::Buy, tif, now)
            .map_err(InvalidOrder)
    }
    pub(super) fn sign(
        &self,
        ticks: u64,
        steps: u64,
        client: String,
        buy: bool,
        tif: &str,
        now: u64,
    ) -> Result<Fields, String> {
        // Match the V2 SDK's exact decimal product, truncation to settlement units,
        // and fee ceiling in whole quote coins.
        let (p, pd) = self.tick.raw_units(ticks)?;
        let (q, qd) = self.step.raw_units(steps)?;
        let price = decimal_text(p, pd);
        let size = decimal_text(q, qd);
        let raw = p.checked_mul(q).ok_or("value overflow")?;
        let scale = 10u128.checked_pow(pd + qd).ok_or("scale overflow")?;
        let synthetic =
            q.checked_mul(self.synthetic_scale).ok_or("size overflow")? / 10u128.pow(qd);
        let collateral = raw
            .checked_mul(self.quote_scale)
            .ok_or("collateral overflow")?
            / scale;
        if synthetic == 0 || collateral == 0 {
            return Err("order below settlement resolution".into());
        }
        let fee = raw
            .checked_mul(self.fee)
            .ok_or("fee overflow")?
            .div_ceil(scale.checked_mul(100_000_000).ok_or("fee scale overflow")?);
        let nonce = u32::from_be_bytes(Sha256::digest(client.as_bytes())[..4].try_into().unwrap());
        let expiry = now + 22 * 86_400_000;
        let base = struct_hash_with_type_hash(
            &self.base_hash,
            &[
                uint_word(nonce.into()),
                address_word(&self.signer.address()),
                uint_word(self.account.into()),
                uint_word((expiry / 1000).into()),
            ],
        );
        let order = struct_hash_with_type_hash(
            &self.order_hash,
            &[
                base,
                uint_word(synthetic),
                uint_word(collateral),
                uint_word(
                    fee.checked_mul(self.quote_scale)
                        .ok_or("scaled fee overflow")?,
                ),
                uint_word(self.contract.into()),
                uint_word(self.quote.into()),
                uint_word(buy.into()),
                [0; 32],
                [0; 32],
            ],
        );
        let signature = self
            .signer
            .sign_digest(&typed_data_digest(&self.domain, &order))
            .map_err(|e| e.to_string())?;
        Ok(Fields::from([
            ("accountId", self.account.to_string()),
            ("contractId", self.contract.to_string()),
            ("price", price),
            ("size", size.clone()),
            ("type", "LIMIT".into()),
            ("side", if buy { "BUY" } else { "SELL" }.into()),
            ("timeInForce", tif.into()),
            ("clientOrderId", client),
            ("expireTime", expiry.to_string()),
            ("l2Nonce", nonce.to_string()),
            ("l2Signature", hex::encode(signature)),
            ("l2ExpireTime", (expiry + 8 * 86_400_000).to_string()),
            ("l2Value", decimal_text(raw, pd + qd)),
            ("l2Size", size),
            ("l2LimitFee", fee.to_string()),
        ]))
    }
}

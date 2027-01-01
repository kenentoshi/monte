//! Signing Hyperliquid L1 actions (orders, cancels, leverage), and the two
//! nonces every signature depends on.
//!
//! An action is signed as Hyperliquid's SDK signs it: hash the action's
//! MessagePack bytes, the action nonce (big-endian u64), a vault flag (0 to
//! trade the account itself, or 1 and the 20-byte address of the subaccount
//! or vault the action is for), and an optional `expiresAfter`; then sign an
//! EIP-712 "phantom agent" `Agent(string source,bytes32 connectionId)` over
//! that hash, `source` `a` on mainnet and `b` on testnet, in the `Exchange`
//! domain on chain 1337. The request names the same address in
//! `vaultAddress`, so [`HyperliquidSigner`] holds it and [`SignedAction`]
//! carries it: what is signed and what is sent cannot disagree.
//!
//! Two different nonces serve different purposes:
//!
//! - **The action nonce** (milliseconds) is Hyperliquid's replay guard. The
//!   exchange keeps each signer's 100 highest and refuses one it has seen or
//!   one at or below the smallest of them. [`NonceClock`] issues them strictly
//!   increasing from one counter per signer. A recovery noop deliberately
//!   competes for a placement's action nonce without advancing that counter.
//!   The wallet lock keeps two processes off one counter.
//! - **The ECDSA nonce `k`** is per signature. Two signatures over different
//!   digests with one `k` give away the private key. `k256` derives `k` from
//!   the key and the digest (RFC 6979), never from a random source, so a
//!   repeat needs a repeated digest, and a repeated digest repeats the whole
//!   signature, which reveals nothing. The golden tests pin our signatures to
//!   eth_account's, an independent RFC 6979 implementation, byte for byte.
//!   [`SignatureGuard`] then checks every signature this process makes and
//!   refuses one whose `r` (which `k` alone fixes) it has already used for a
//!   different digest, so a regression in signing stops the venue before
//!   the key leaks.

use super::wire::Wire;
use crate::evm::abi::{Word, keccak_signature};
use crate::evm::eip712::{Eip712Domain, struct_hash_with_type_hash, typed_data_digest};
use crate::evm::hex::{address_hex, parse_contract_address, push_hex_prefixed};
use crate::evm::signer::EvmLocalSigner;
use sha3::{Digest, Keccak256};
use std::collections::{HashMap, VecDeque};

const AGENT_TYPE: &str = "Agent(string source,bytes32 connectionId)";
/// How many recent signatures [`SignatureGuard`] remembers: more than a day
/// of the address request budget a market maker spends.
const GUARDED_SIGNATURES: usize = 200_000;

/// The address of a subaccount or vault, as configured: `0x` and 40 hex
/// digits of either case, and not the zero address.
pub(crate) fn parse_vault_address(text: &str) -> Result<[u8; 20], String> {
    parse_contract_address(text)
        .map_err(|error| format!("invalid Hyperliquid vault_address {text:?}: {error}"))
}

/// An ECDSA signature as Hyperliquid takes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Signature {
    pub r: Word,
    pub s: Word,
    pub v: u8,
}

impl Signature {
    #[cfg(test)]
    pub(crate) fn wire(&self) -> Wire {
        Wire::Map(vec![
            ("r", Wire::Str(format!("0x{}", hex::encode(self.r)))),
            ("s", Wire::Str(format!("0x{}", hex::encode(self.s)))),
            ("v", Wire::UInt(u64::from(self.v))),
        ])
    }

    pub(crate) fn write_json(&self, out: &mut String) {
        use std::fmt::Write as _;

        out.push_str(r#"{"r":""#);
        push_hex_prefixed(out, &self.r);
        out.push_str(r#"","s":""#);
        push_hex_prefixed(out, &self.s);
        let _ = write!(out, r#"","v":{}}}"#, self.v);
    }
}

/// An action, its nonce, and its signature: the body of a POST to
/// `/exchange`, or the payload of a websocket `post`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SignedAction {
    pub action: Wire,
    pub nonce: u64,
    pub expires_after: Option<u64>,
    pub signature: Signature,
    /// The subaccount or vault the action is for; `None` for the account
    /// itself.
    pub vault_address: Option<[u8; 20]>,
}

impl SignedAction {
    /// The payload as the SDK sends it, keys in order.
    #[cfg(test)]
    pub(crate) fn payload(&self) -> Wire {
        Wire::Map(vec![
            ("action", self.action.clone()),
            ("nonce", Wire::UInt(self.nonce)),
            ("signature", self.signature.wire()),
            (
                "vaultAddress",
                self.vault_address
                    .map_or(Wire::Nil, |vault| Wire::Str(address_hex(&vault))),
            ),
            (
                "expiresAfter",
                self.expires_after.map_or(Wire::Nil, Wire::UInt),
            ),
        ])
    }

    /// Write the payload JSON directly into `out`, keys in order, without
    /// cloning `action` or allocating intermediate `Wire`/`String` objects.
    pub(crate) fn write_payload_json(&self, out: &mut String) {
        use std::fmt::Write as _;

        out.push_str(r#"{"action":"#);
        self.action.write_json(out);
        let _ = write!(out, r#","nonce":{},"signature":"#, self.nonce);
        self.signature.write_json(out);
        out.push_str(r#","vaultAddress":"#);
        match &self.vault_address {
            Some(vault) => {
                out.push('"');
                push_hex_prefixed(out, vault);
                out.push('"');
            }
            None => out.push_str("null"),
        }
        match self.expires_after {
            Some(ms) => {
                let _ = write!(out, ",\"expiresAfter\":{ms}}}");
            }
            None => out.push_str(r#","expiresAfter":null}"#),
        }
    }
}

/// The key that signs this strategy's actions: the account's own key, or an
/// API wallet the account approved. With [`Self::with_vault`], every action
/// is for a sub-account or vault of that account instead.
pub(crate) struct HyperliquidSigner {
    key: EvmLocalSigner,
    /// The subaccount or vault every action is for; `None` for the account
    /// itself.
    vault_address: Option<[u8; 20]>,
    domain_separator: Word,
    agent_type_hash: Word,
    source_hash: Word,
    msgpack_buf: Vec<u8>,
    nonces: NonceClock,
    guard: SignatureGuard,
}

impl HyperliquidSigner {
    pub(crate) fn new(private_key_hex: &str, mainnet: bool) -> Result<Self, String> {
        let key =
            EvmLocalSigner::from_private_key_hex(private_key_hex).map_err(|e| e.to_string())?;
        let domain = Eip712Domain {
            name: "Exchange".to_owned(),
            version: "1".to_owned(),
            chain_id: 1337,
            verifying_contract: [0; 20],
        };
        let source = if mainnet { "a" } else { "b" };
        Ok(Self {
            key,
            vault_address: None,
            domain_separator: domain.separator(),
            agent_type_hash: keccak_signature(AGENT_TYPE),
            source_hash: keccak_signature(source),
            msgpack_buf: Vec::with_capacity(512),
            nonces: NonceClock::default(),
            guard: SignatureGuard::new(GUARDED_SIGNATURES),
        })
    }

    /// Sign every action for the subaccount or vault at `vault_address`, or
    /// for the account itself when `None`.
    pub(crate) fn with_vault(mut self, vault_address: Option<[u8; 20]>) -> Self {
        self.vault_address = vault_address;
        self
    }

    /// The signer's address, lowercase.
    pub(crate) fn address_hex(&self) -> String {
        address_hex(&self.key.address())
    }

    /// Sign `action` with the next action nonce after `now_ms`.
    pub(crate) fn sign(&mut self, action: Wire, now_ms: u64) -> Result<SignedAction, String> {
        self.sign_fresh(action, now_ms, None)
    }

    pub(super) fn sign_fresh(
        &mut self,
        action: Wire,
        now_ms: u64,
        expires_after: Option<u64>,
    ) -> Result<SignedAction, String> {
        let nonce = self.nonces.next(now_ms);
        self.signed(action, nonce, expires_after)
    }

    /// Compete for an already issued action nonce without rewinding the clock.
    pub(super) fn invalidate(&mut self, nonce: u64) -> Result<SignedAction, String> {
        self.signed(Wire::Map(vec![("type", Wire::str("noop"))]), nonce, None)
    }

    fn signed(
        &mut self,
        action: Wire,
        nonce: u64,
        expires_after: Option<u64>,
    ) -> Result<SignedAction, String> {
        let signature = self.sign_with_nonce(&action, nonce, expires_after)?;
        Ok(SignedAction {
            action,
            nonce,
            expires_after,
            signature,
            vault_address: self.vault_address,
        })
    }

    fn sign_with_nonce(
        &mut self,
        action: &Wire,
        nonce: u64,
        expires_after: Option<u64>,
    ) -> Result<Signature, String> {
        let connection_id = action_hash_into(
            action,
            nonce,
            self.vault_address.as_ref(),
            expires_after,
            &mut self.msgpack_buf,
        );
        let agent =
            struct_hash_with_type_hash(&self.agent_type_hash, &[self.source_hash, connection_id]);
        let digest = typed_data_digest(&self.domain_separator, &agent);
        let signed = self.key.sign_digest(&digest).map_err(|e| e.to_string())?;
        let mut signature = Signature {
            r: [0; 32],
            s: [0; 32],
            v: signed[64],
        };
        signature.r.copy_from_slice(&signed[..32]);
        signature.s.copy_from_slice(&signed[32..64]);
        self.guard.check(&signature.r, &digest)?;
        Ok(signature)
    }
}

/// `keccak256(msgpack(action) ‖ nonce ‖ vault ‖ [0 ‖ expiresAfter])`, the
/// `connectionId` the phantom agent signs. `vault` is the flag 0 for the
/// account itself, or the flag 1 and the address of the subaccount or vault.
#[cfg(test)]
pub(crate) fn action_hash(
    action: &Wire,
    nonce: u64,
    vault_address: Option<&[u8; 20]>,
    expires_after: Option<u64>,
) -> Word {
    let mut data = Vec::with_capacity(256);
    action_hash_into(action, nonce, vault_address, expires_after, &mut data)
}

fn action_hash_into(
    action: &Wire,
    nonce: u64,
    vault_address: Option<&[u8; 20]>,
    expires_after: Option<u64>,
    data: &mut Vec<u8>,
) -> Word {
    data.clear();
    action.write_msgpack(data);
    data.extend(nonce.to_be_bytes());
    match vault_address {
        Some(vault) => {
            data.push(1);
            data.extend_from_slice(vault);
        }
        None => data.push(0),
    }
    if let Some(expires_after) = expires_after {
        data.push(0);
        data.extend(expires_after.to_be_bytes());
    }
    Keccak256::digest(&*data).into()
}

/// Action nonces: milliseconds, strictly increasing. Two actions in one
/// millisecond take the next free one, and a clock that steps back keeps
/// counting up from the last nonce, so none repeats.
#[derive(Debug, Default)]
pub(crate) struct NonceClock {
    last: u64,
}

impl NonceClock {
    pub(crate) fn next(&mut self, now_ms: u64) -> u64 {
        self.last = now_ms.max(self.last + 1);
        self.last
    }
}

/// A tripwire for ECDSA nonce reuse: remembers the `r` of each recent
/// signature and the digest it signed, and refuses a signature that repeats
/// an `r` over a different digest. That signature is never sent, and the
/// error stops the venue. See the module docs for why RFC 6979 means this
/// should never fire.
pub(crate) struct SignatureGuard {
    capacity: usize,
    digests: HashMap<Word, Word>,
    order: VecDeque<Word>,
}

impl SignatureGuard {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            digests: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    pub(crate) fn check(&mut self, r: &Word, digest: &Word) -> Result<(), String> {
        match self.digests.get(r) {
            Some(seen) if seen == digest => return Ok(()),
            Some(_) => {
                return Err(format!(
                    "refusing to send a Hyperliquid signature that reuses the ECDSA nonce of an \
                     earlier one (r 0x{}); signing is broken and the key must be rotated if \
                     both were sent",
                    hex::encode(r)
                ));
            }
            None => {}
        }
        if self.order.len() == self.capacity
            && let Some(oldest) = self.order.pop_front()
        {
            self.digests.remove(&oldest);
        }
        self.digests.insert(*r, *digest);
        self.order.push_back(*r);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use num_bigint::BigUint;

    /// Reference values come from Hyperliquid's Python SDK (0.24.0), which
    /// hashes with `msgpack` and signs with eth_account, for this key.
    const KEY: &str = "0x1111111111111111111111111111111111111111111111111111111111111111";
    const NONCE: u64 = 1_790_000_000_123;

    fn signer(mainnet: bool) -> HyperliquidSigner {
        HyperliquidSigner::new(KEY, mainnet).unwrap()
    }

    fn cloid(text: &str) -> Wire {
        Wire::str(text)
    }

    fn limit(asset: u64, buy: bool, price: &str, size: &str, tif: &str, cloid_text: &str) -> Wire {
        Wire::Map(vec![
            ("a", Wire::UInt(asset)),
            ("b", Wire::Bool(buy)),
            ("p", Wire::str(price)),
            ("s", Wire::str(size)),
            ("r", Wire::Bool(false)),
            (
                "t",
                Wire::Map(vec![("limit", Wire::Map(vec![("tif", Wire::str(tif))]))]),
            ),
            ("c", cloid(cloid_text)),
        ])
    }

    fn order_action() -> Wire {
        Wire::Map(vec![
            ("type", Wire::str("order")),
            (
                "orders",
                Wire::Array(vec![
                    limit(
                        0,
                        true,
                        "60123",
                        "0.001",
                        "Alo",
                        "0x00000000000000010000000000000002",
                    ),
                    limit(
                        0,
                        false,
                        "60124.5",
                        "0.25",
                        "Gtc",
                        "0x0000000000000001000000000000ffff",
                    ),
                ]),
            ),
            ("grouping", Wire::str("na")),
        ])
    }

    fn cancel_by_cloid_action() -> Wire {
        Wire::Map(vec![
            ("type", Wire::str("cancelByCloid")),
            (
                "cancels",
                Wire::Array(vec![Wire::Map(vec![
                    ("asset", Wire::UInt(0)),
                    ("cloid", cloid("0x00000000000000010000000000000002")),
                ])]),
            ),
        ])
    }

    fn cancel_action() -> Wire {
        Wire::Map(vec![
            ("type", Wire::str("cancel")),
            (
                "cancels",
                Wire::Array(vec![Wire::Map(vec![
                    ("a", Wire::UInt(0)),
                    ("o", Wire::UInt(612_653_028_548)),
                ])]),
            ),
        ])
    }

    fn leverage_action() -> Wire {
        Wire::Map(vec![
            ("type", Wire::str("updateLeverage")),
            ("asset", Wire::UInt(0)),
            ("isCross", Wire::Bool(true)),
            ("leverage", Wire::UInt(5)),
        ])
    }

    fn isolated_leverage_action() -> Wire {
        Wire::Map(vec![
            ("type", Wire::str("updateLeverage")),
            ("asset", Wire::UInt(0)),
            ("isCross", Wire::Bool(false)),
            ("leverage", Wire::UInt(5)),
        ])
    }

    fn schedule_cancel_action() -> Wire {
        Wire::Map(vec![
            ("type", Wire::str("scheduleCancel")),
            ("time", Wire::UInt(NONCE + 30_000)),
        ])
    }

    /// The SDK prints `r` and `s` as integers in hex, without leading zeros.
    fn word(text: &str) -> Word {
        let bytes = BigUint::parse_bytes(text.trim_start_matches("0x").as_bytes(), 16)
            .unwrap()
            .to_bytes_be();
        let mut word = [0; 32];
        word[32 - bytes.len()..].copy_from_slice(&bytes);
        word
    }

    fn assert_signs(action: &Wire, mainnet: bool, expires: Option<u64>, r: &str, s: &str, v: u8) {
        let signature = signer(mainnet)
            .sign_with_nonce(action, NONCE, expires)
            .unwrap();
        assert_eq!(
            signature,
            Signature {
                r: word(r),
                s: word(s),
                v
            },
            "{action:?} mainnet={mainnet}"
        );
    }

    #[test]
    fn signs_as_the_hyperliquid_sdk_does() {
        assert_eq!(
            signer(true).address_hex(),
            "0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a"
        );
        let order = order_action();
        assert_eq!(
            hex::encode(order.msgpack()),
            "83a474797065a56f72646572a66f72646572739287a16100a162c3a170a53630313233a173a5302e303031a172c2a17481a56c696d697481a3746966a3416c6fa163d9223078303030303030303030303030303030313030303030303030303030303030303287a16100a162c2a170a736303132342e35a173a4302e3235a172c2a17481a56c696d697481a3746966a3477463a163d92230783030303030303030303030303030303130303030303030303030303066666666a867726f7570696e67a26e61"
        );
        assert_eq!(
            hex::encode(action_hash(&order, NONCE, None, None)),
            "fc406b3b6176f51ca3cad09def97621cba28c63261d8f1355c035c724e9ce48f"
        );
        assert_signs(
            &order,
            true,
            None,
            "0xaf855b27b7b054c303d47d0f2bec2fd8f060f8a684e44caa1c68f9a7759356a",
            "0x7a3323f423fb189136d4dfbb9739b4cb7be7c12aa4e2ea1457930f65fac92a07",
            27,
        );
        assert_signs(
            &order,
            false,
            None,
            "0x1e6e92f1773fc27cd766e727a41cdad66a8246df5b8ab861ec9fa0b7bf263ea4",
            "0x50cb466b06af828342a05a648d6d19fa563a1109809992285e885b38c21ae4a6",
            27,
        );
    }

    #[test]
    fn signs_cancels_and_leverage_as_the_hyperliquid_sdk_does() {
        let by_cloid = cancel_by_cloid_action();
        assert_eq!(
            hex::encode(by_cloid.msgpack()),
            "82a474797065ad63616e63656c4279436c6f6964a763616e63656c739182a5617373657400a5636c6f6964d92230783030303030303030303030303030303130303030303030303030303030303032"
        );
        assert_signs(
            &by_cloid,
            true,
            None,
            "0xa5b75222adff73ff2d8e71dc8bd18ada3cf8358dd1fef3dd8d7be3dff7196aee",
            "0x19c5ef1cb384d24715583bd1acbe5cd048144a7414c80ea52fc65b2092932c1d",
            28,
        );
        let cancel = cancel_action();
        assert_eq!(
            hex::encode(cancel.msgpack()),
            "82a474797065a663616e63656ca763616e63656c739182a16100a16fcf0000008ea4f754c4"
        );
        assert_signs(
            &cancel,
            false,
            None,
            "0x798e9268164be3cd5c84594b78c624a05d5d485863ce276cbb4d8e38293a1bc5",
            "0x21b60cc8b566e078ff65776a57799007ac1c68758b6f96e96244869448b507eb",
            28,
        );
        let leverage = leverage_action();
        assert_eq!(
            hex::encode(leverage.msgpack()),
            "84a474797065ae7570646174654c65766572616765a5617373657400a7697343726f7373c3a86c6576657261676505"
        );
        assert_signs(
            &leverage,
            true,
            None,
            "0xedd3ea998f583dcd20222b208f8d6635b7836fc9c960cff3ebfafe47ffc55371",
            "0xef066c44eb48746d48174b44e876e837e613b8fbd2daa3a68742baf461a55e5",
            28,
        );
        assert_eq!(
            hex::encode(action_hash(&leverage, NONCE, None, Some(NONCE + 5000))),
            "a1a753a14fabfe9868b5e7e802d4bc369a700872d70a0a74939d105902a1ca1b"
        );
        assert_signs(
            &leverage,
            true,
            Some(NONCE + 5000),
            "0xe714769129c7c854ca1303c08cd5f6b66c8e242653e5260a15dd136dc731385a",
            "0x252dab3049609cb27eb3b1606a0740841adbc189027cc295e1281d05b0f8b42a",
            27,
        );
        let fast_by_cloid = Wire::Map(vec![
            ("type", Wire::str("cancelByCloid")),
            (
                "cancels",
                Wire::Array(vec![Wire::Map(vec![
                    ("asset", Wire::UInt(0)),
                    ("cloid", cloid("0x00000000000000010000000000000002")),
                ])]),
            ),
            ("f", Wire::Bool(true)),
        ]);
        assert_eq!(
            hex::encode(fast_by_cloid.msgpack()),
            "83a474797065ad63616e63656c4279436c6f6964a763616e63656c739182a5617373657400a5636c6f6964d92230783030303030303030303030303030303130303030303030303030303030303032a166c3"
        );
        assert!(fast_by_cloid.to_json().ends_with(r#","f":true}"#));
    }

    /// The subaccount the vectors below are signed for.
    const VAULT: &str = "0xabcdef0123456789abcdef0123456789abcdef01";

    fn vault_signer(mainnet: bool) -> HyperliquidSigner {
        signer(mainnet).with_vault(Some(parse_vault_address(VAULT).unwrap()))
    }

    /// One action signed for [`VAULT`]: each `(r, s, v)`, the hashes they are
    /// over, and the whole mainnet request body.
    struct VaultVector {
        action: Wire,
        hash: &'static str,
        mainnet: (&'static str, &'static str, u8),
        testnet: (&'static str, &'static str, u8),
        /// With `expiresAfter` set, which is hashed after the address.
        expiring_hash: &'static str,
        expiring: (&'static str, &'static str, u8),
        body: &'static str,
    }

    /// The values come from a separate Python implementation of the SDK's
    /// `action_hash` and `sign_l1_action` over `msgpack` and eth_account, and
    /// Hyperliquid's own Python SDK (0.24.1) gives the same ones.
    #[test]
    fn signs_for_a_vault_as_the_hyperliquid_sdk_does() {
        let vectors = [
            VaultVector {
                action: order_action(),
                hash: "c114371870ebadd5b00fefc0dc137353d218782b27b8b26e625ee2763b3ea5a0",
                mainnet: (
                    "0xc1020d890fed6754160fd1c9c14ea813753c71349dfbf989ae541847d681c128",
                    "0x06e0705dcf3a8d708157418d3ed2a57c6240ebe0d290556c3dae8190a6683959",
                    27,
                ),
                testnet: (
                    "0x4dba6d6f1fc48ee89fb74e1eb3b9dbf40ec40d8d45f70690dc7df79768f769e0",
                    "0x60cd02ac7d77401004434270339dfa9460518ab4b8e593266a002c935df94fbd",
                    27,
                ),
                expiring_hash: "5184a2d874bf3ceb88021d95bfd85bf65d4b9c2b56db24c8187921584b4d7994",
                expiring: (
                    "0x0043dd9264d57f0541b6a0058e577407b81b77eef3f1f7c7abfd2fd12fa77877",
                    "0x7ec59e0ed355d8eade3721cd5b4e1492bb94b8d7b2de2803378eb5178f0b3b0a",
                    28,
                ),
                body: r#"{"action":{"type":"order","orders":[{"a":0,"b":true,"p":"60123","s":"0.001","r":false,"t":{"limit":{"tif":"Alo"}},"c":"0x00000000000000010000000000000002"},{"a":0,"b":false,"p":"60124.5","s":"0.25","r":false,"t":{"limit":{"tif":"Gtc"}},"c":"0x0000000000000001000000000000ffff"}],"grouping":"na"},"nonce":1790000000123,"signature":{"r":"0xc1020d890fed6754160fd1c9c14ea813753c71349dfbf989ae541847d681c128","s":"0x06e0705dcf3a8d708157418d3ed2a57c6240ebe0d290556c3dae8190a6683959","v":27},"vaultAddress":"0xabcdef0123456789abcdef0123456789abcdef01","expiresAfter":null}"#,
            },
            VaultVector {
                action: isolated_leverage_action(),
                hash: "6599859e70f6949b54074afd613c91b42608dfb3815dade498affb29270d1cd3",
                mainnet: (
                    "0x429fddae4ac2d0c1e9b80cff081dcbc0f0b4c484a9a941a69d8cb845f4472d36",
                    "0x00501a14b453b372142d3c7fe00401dc6512514f77ff5ce2034c61f640c92548",
                    27,
                ),
                testnet: (
                    "0x4a04bd827e500fa3e1e7976ba3c3866cc33ac0a68e5dab9686326340e19374ab",
                    "0x6522115fa85ab59d1868f6e598d1c4bc64035e1d757226de05e027f28f56171d",
                    28,
                ),
                expiring_hash: "1e3f518f048a66eda0f73e1cd5ec32ac1ae99e5b1b8e026d28a538bde51f23dc",
                expiring: (
                    "0xfaf264f5559af7b8dea9bde5955ff7a6a43e1c2e648ec9fe8f2e8a3678e229c2",
                    "0x0285fb62a78234cca76fa1ca5c8a85b9baadd5e2fa265e48703fa156b6c17b5a",
                    27,
                ),
                body: r#"{"action":{"type":"updateLeverage","asset":0,"isCross":false,"leverage":5},"nonce":1790000000123,"signature":{"r":"0x429fddae4ac2d0c1e9b80cff081dcbc0f0b4c484a9a941a69d8cb845f4472d36","s":"0x00501a14b453b372142d3c7fe00401dc6512514f77ff5ce2034c61f640c92548","v":27},"vaultAddress":"0xabcdef0123456789abcdef0123456789abcdef01","expiresAfter":null}"#,
            },
            VaultVector {
                action: schedule_cancel_action(),
                hash: "242b23cac0d7928634a017a62dee6aa252508c85453773f5d7303fe071ac03e7",
                mainnet: (
                    "0xd642b429fe581649dd0ae28cfdbae0cb4f14939e707aa0836c687c75aed4c51a",
                    "0x572f28002e0539af16a427a65acb2bbae6c9b1b693974f0b36bc8987f0e2a03c",
                    28,
                ),
                testnet: (
                    "0xd98651fda94268b5de3a8a66e10876d4c0579fe5e8248408b45f4bbc43abb668",
                    "0x13e3b4f5889dc4101206cf06f8f3d2c144d1126cbb2686c51a01b01113f071ad",
                    27,
                ),
                expiring_hash: "0a2c418fd69d42b5666ec8efa56c53e98da1be82e72a02220390f1f61cb7a1f8",
                expiring: (
                    "0xb55ca8671bf65fa798d60562652e819589677a28054898bef5f5b8a5fe98b731",
                    "0x46ed3fea6741cf9b68c10dd0a3773caf7bec83a730bcebcf230e12a5486ce9d9",
                    27,
                ),
                body: r#"{"action":{"type":"scheduleCancel","time":1790000030123},"nonce":1790000000123,"signature":{"r":"0xd642b429fe581649dd0ae28cfdbae0cb4f14939e707aa0836c687c75aed4c51a","s":"0x572f28002e0539af16a427a65acb2bbae6c9b1b693974f0b36bc8987f0e2a03c","v":28},"vaultAddress":"0xabcdef0123456789abcdef0123456789abcdef01","expiresAfter":null}"#,
            },
        ];
        let vault = parse_vault_address(VAULT).unwrap();
        for vector in vectors {
            let action = &vector.action;
            let expires = Some(NONCE + 5000);
            for (hash, expires) in [(vector.hash, None), (vector.expiring_hash, expires)] {
                assert_eq!(
                    hex::encode(action_hash(action, NONCE, Some(&vault), expires)),
                    hash,
                    "{action:?}"
                );
            }
            for (mainnet, expires, (r, s, v)) in [
                (true, None, vector.mainnet),
                (false, None, vector.testnet),
                (true, expires, vector.expiring),
            ] {
                let signature = vault_signer(mainnet)
                    .sign_with_nonce(action, NONCE, expires)
                    .unwrap();
                let (r, s) = (word(r), word(s));
                assert_eq!(signature, Signature { r, s, v }, "{action:?} {mainnet}");
            }
            let signed = vault_signer(true).sign(action.clone(), NONCE).unwrap();
            let mut body = String::new();
            signed.write_payload_json(&mut body);
            assert_eq!(body, vector.body);
            assert_eq!(signed.payload().to_json(), vector.body);
        }
    }

    /// Orders that pay a priority fee, whose `grouping` is a map, for the
    /// account and for a subaccount, with and without `expiresAfter`. The
    /// values are the SDK's (0.24.1), from
    /// `tests/vectors/gen_hyperliquid_priority_fee_vectors.py`.
    #[test]
    fn signs_priority_fees_as_the_hyperliquid_sdk_does() {
        let vectors: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/vectors/hyperliquid_priority_fees.json"
        ))
        .unwrap();
        let actions = vectors["actions"].as_array().unwrap();
        assert_eq!(actions.len(), 6);
        for vector in actions {
            let name = vector["name"].as_str().unwrap();
            let text = |value: &serde_json::Value| value.as_str().unwrap().to_owned();
            let orders = vector["orders"].as_array().unwrap();
            let orders = orders.iter().map(|order| {
                Wire::Map(vec![
                    ("a", Wire::UInt(order["a"].as_u64().unwrap())),
                    ("b", Wire::Bool(order["b"].as_bool().unwrap())),
                    ("p", Wire::Str(text(&order["p"]))),
                    ("s", Wire::Str(text(&order["s"]))),
                    ("r", Wire::Bool(order["r"].as_bool().unwrap())),
                    (
                        "t",
                        Wire::Map(vec![(
                            "limit",
                            Wire::Map(vec![("tif", Wire::Str(text(&order["t"]["limit"]["tif"])))]),
                        )]),
                    ),
                    ("c", Wire::Str(text(&order["c"]))),
                ])
            });
            let grouping = match vector["priority_fee_rate"].as_u64() {
                Some(rate) => Wire::Map(vec![("p", Wire::UInt(rate))]),
                None => Wire::str("na"),
            };
            let action = Wire::Map(vec![
                ("type", Wire::str("order")),
                ("orders", Wire::Array(orders.collect())),
                ("grouping", grouping),
            ]);
            let nonce = vector["nonce"].as_u64().unwrap();
            let vault = vector["vault_address"]
                .as_str()
                .map(|vault| parse_vault_address(vault).unwrap());
            let expires = vector["expires_after"].as_u64();
            assert_eq!(hex::encode(action.msgpack()), vector["msgpack"], "{name}");
            assert_eq!(
                hex::encode(action_hash(&action, nonce, vault.as_ref(), expires)),
                vector["action_hash"],
                "{name}"
            );
            for (network, mainnet) in [("mainnet", true), ("testnet", false)] {
                let signature = signer(mainnet)
                    .with_vault(vault)
                    .sign_with_nonce(&action, nonce, expires)
                    .unwrap();
                let signature: serde_json::Value =
                    serde_json::from_str(&signature.wire().to_json()).unwrap();
                assert_eq!(signature, vector[network], "{name} {network}");
            }
        }
    }

    /// Without a vault the request is the one always sent; with one, the
    /// same action and nonce differ in the address and the signature alone.
    #[test]
    fn a_vault_changes_only_the_address_and_the_signature() {
        let body = |mut signer: HyperliquidSigner| {
            let signed = signer.sign(isolated_leverage_action(), NONCE).unwrap();
            let mut body = String::new();
            signed.write_payload_json(&mut body);
            assert_eq!(body, signed.payload().to_json());
            body
        };
        let own = body(signer(true));
        assert_eq!(
            own,
            r#"{"action":{"type":"updateLeverage","asset":0,"isCross":false,"leverage":5},"nonce":1790000000123,"signature":{"r":"0x9bfea1a4f7e12bbe2177ac4a1620c62426bfdb4f4e3022627e0f14f439467f7b","s":"0x014b68da8d439dfa6f3fb8abc731372f042f74546ac66c2d8afe9e6d840584f9","v":27},"vaultAddress":null,"expiresAfter":null}"#
        );
        assert_eq!(own, body(signer(true).with_vault(None)));
        let parse = |body: &str| serde_json::from_str::<serde_json::Value>(body).unwrap();
        let (mut own, mut vault) = (parse(&own), parse(&body(vault_signer(true))));
        assert_eq!(vault["vaultAddress"], VAULT);
        assert_ne!(own["signature"], vault["signature"]);
        for body in [&mut own, &mut vault] {
            body["vaultAddress"].take();
            body["signature"].take();
        }
        assert_eq!(own, vault);
    }

    #[test]
    fn a_vault_address_is_a_nonzero_20_byte_hex_address() {
        for text in [
            VAULT,
            "0xABCDEF0123456789ABCDEF0123456789ABCDEF01",
            "0xAbCdEf0123456789aBcDeF0123456789AbCdEf01",
        ] {
            assert_eq!(address_hex(&parse_vault_address(text).unwrap()), VAULT);
        }
        for text in [
            "",
            "0x",
            "abcdef0123456789abcdef0123456789abcdef01",
            "0Xabcdef0123456789abcdef0123456789abcdef01",
            "0xabcdef0123456789abcdef0123456789abcdef0",
            "0xabcdef0123456789abcdef0123456789abcdef",
            "0xabcdef0123456789abcdef0123456789abcdef0102",
            "0xabcdef0123456789abcdef0123456789abcdef0g",
            " 0xabcdef0123456789abcdef0123456789abcdef01",
            "0xabcdef0123456789abcdef0123456789abcdef01 ",
            "0x0000000000000000000000000000000000000000",
        ] {
            let error = parse_vault_address(text).unwrap_err();
            assert!(
                error.starts_with("invalid Hyperliquid vault_address"),
                "{text:?}: {error}"
            );
        }
    }

    #[test]
    fn the_payload_carries_the_action_nonce_and_signature_in_order() {
        let mut signer = signer(true);
        let signed = signer.sign(leverage_action(), NONCE).unwrap();
        assert_eq!(signed.nonce, NONCE);
        let json: serde_json::Value = serde_json::from_str(&signed.payload().to_json()).unwrap();
        assert_eq!(json["action"]["type"], "updateLeverage");
        assert_eq!(json["nonce"], NONCE);
        assert_eq!(json["signature"]["v"], 28);
        // Both words are written in full, leading zeros included.
        assert_eq!(
            json["signature"]["s"],
            "0x0ef066c44eb48746d48174b44e876e837e613b8fbd2daa3a68742baf461a55e5"
        );
        assert!(json["vaultAddress"].is_null());
        assert!(
            signed
                .payload()
                .to_json()
                .starts_with(r#"{"action":{"type":"updateLeverage","asset":0,"#)
        );
        let mut direct = String::new();
        signed.write_payload_json(&mut direct);
        assert_eq!(direct, serde_json::to_string(&signed.payload()).unwrap());
    }

    /// The SDK's `test_l1_action_signing_matches` and
    /// `test_l1_action_signing_matches_with_vault`: one dummy action and key,
    /// nonce 0, signed for the key's own account and for the sub-account
    /// `0x1719…75ea`, on mainnet and testnet.
    #[test]
    fn signs_the_sdks_dummy_action_with_and_without_a_vault() {
        const SDK_KEY: &str = "0x0123456789012345678901234567890123456789012345678901234567890123";
        const VAULT: &str = "0x1719884eb866cb12b2287399b15f7db5e7d775ea";
        // `{"type": "dummy", "num": float_to_int_for_hashing(1000)}`.
        let dummy = Wire::Map(vec![
            ("type", Wire::str("dummy")),
            ("num", Wire::UInt(100_000_000_000)),
        ]);
        for (vault, mainnet, r, s, v) in [
            (
                None,
                true,
                "0x53749d5b30552aeb2fca34b530185976545bb22d0b3ce6f62e31be961a59298",
                "0x755c40ba9bf05223521753995abb2f73ab3229be8ec921f350cb447e384d8ed8",
                27,
            ),
            (
                None,
                false,
                "0x542af61ef1f429707e3c76c5293c80d01f74ef853e34b76efffcb57e574f9510",
                "0x17b8b32f086e8cdede991f1e2c529f5dd5297cbe8128500e00cbaf766204a613",
                28,
            ),
            (
                Some(VAULT),
                true,
                "0x3c548db75e479f8012acf3000ca3a6b05606bc2ec0c29c50c515066a326239",
                "0x4d402be7396ce74fbba3795769cda45aec00dc3125a984f2a9f23177b190da2c",
                28,
            ),
            (
                Some(VAULT),
                false,
                "0xe281d2fb5c6e25ca01601f878e4d69c965bb598b88fac58e475dd1f5e56c362b",
                "0x7ddad27e9a238d045c035bc606349d075d5c5cd00a6cd1da23ab5c39d4ef0f60",
                27,
            ),
        ] {
            let vault = vault.map(|vault| parse_vault_address(vault).unwrap());
            let mut signer = HyperliquidSigner::new(SDK_KEY, mainnet)
                .unwrap()
                .with_vault(vault);
            let signature = signer.sign_with_nonce(&dummy, 0, None).unwrap();
            assert_eq!(
                signature,
                Signature {
                    r: word(r),
                    s: word(s),
                    v
                },
                "vault={vault:?} mainnet={mainnet}"
            );
        }
    }

    #[test]
    fn the_payload_names_the_vault_traded() {
        let vault = parse_vault_address("0x1719884EB866cb12B2287399B15F7DB5E7d775EA").unwrap();
        let mut signer = signer(true).with_vault(Some(vault));
        let signed = signer.sign(leverage_action(), NONCE).unwrap();
        let json: serde_json::Value = serde_json::from_str(&signed.payload().to_json()).unwrap();
        assert_eq!(
            json["vaultAddress"],
            "0x1719884eb866cb12b2287399b15f7db5e7d775ea"
        );
        assert!(json["expiresAfter"].is_null());
        let mut direct = String::new();
        signed.write_payload_json(&mut direct);
        assert_eq!(direct, serde_json::to_string(&signed.payload()).unwrap());
        assert!(parse_vault_address("0x1234").is_err());
    }

    #[test]
    fn placement_expiry_is_signed_and_noop_preserves_the_action_clock() {
        let mut wallet = signer(false);
        let expiry = Some(NONCE + 10_000);
        let order = wallet.sign_fresh(order_action(), NONCE, expiry).unwrap();
        let expected = signer(false)
            .sign_with_nonce(&order.action, NONCE, expiry)
            .unwrap();
        assert_eq!(order.signature, expected);
        let mut direct = String::new();
        order.write_payload_json(&mut direct);
        assert_eq!(direct, serde_json::to_string(&order.payload()).unwrap());
        let noop = wallet.invalidate(order.nonce).unwrap();
        assert_eq!(noop.nonce, NONCE);
        assert_eq!(noop.expires_after, None);
        assert_ne!(order.signature.r, noop.signature.r);
        assert_eq!(
            wallet.sign(cancel_action(), NONCE).unwrap().nonce,
            NONCE + 1
        );
    }

    #[test]
    fn action_nonces_never_repeat_even_when_the_clock_does() {
        let mut signer = signer(true);
        let mut nonces = Vec::new();
        for now_ms in [NONCE, NONCE, NONCE, NONCE - 10, NONCE + 1, NONCE + 100] {
            nonces.push(signer.sign(leverage_action(), now_ms).unwrap().nonce);
        }
        assert_eq!(
            nonces,
            [
                NONCE,
                NONCE + 1,
                NONCE + 2,
                NONCE + 3,
                NONCE + 4,
                NONCE + 100
            ]
        );
    }

    #[test]
    fn every_signature_takes_its_own_ecdsa_nonce() {
        // Same action, new action nonce: a new digest, so a new `k` and `r`.
        let mut signer = signer(true);
        let mut seen = std::collections::HashSet::new();
        for step in 0..500 {
            let signed = signer.sign(cancel_by_cloid_action(), NONCE + step).unwrap();
            assert!(seen.insert(signed.signature.r), "r repeated at {step}");
        }
        // Signing one digest twice is deterministic: the same signature.
        let first = signer
            .sign_with_nonce(&order_action(), NONCE, None)
            .unwrap();
        let again = signer
            .sign_with_nonce(&order_action(), NONCE, None)
            .unwrap();
        assert_eq!(first, again);
    }

    #[test]
    fn the_guard_refuses_an_r_reused_over_another_digest() {
        let mut guard = SignatureGuard::new(2);
        let (r1, r2, r3) = ([1; 32], [2; 32], [3; 32]);
        let (d1, d2) = ([10; 32], [20; 32]);
        guard.check(&r1, &d1).unwrap();
        guard.check(&r1, &d1).unwrap();
        let error = guard.check(&r1, &d2).unwrap_err();
        assert!(error.contains("reuses the ECDSA nonce"), "{error}");
        guard.check(&r2, &d2).unwrap();
        // Past its capacity the guard forgets the oldest.
        guard.check(&r3, &d2).unwrap();
        guard.check(&r1, &d2).unwrap();
    }
}

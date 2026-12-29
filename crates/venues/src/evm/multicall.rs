//! Multicall3 (`aggregate`) ABI encoding and decoding.
//!
//! Batches multiple read-only `eth_call`s into one atomic single-block RPC
//! call against the canonical Multicall3 deployment.

use super::EvmError;
use super::abi::{address_word, function_selector, push_word_u128, word_to_u64};

/// Canonical Multicall3 deployment address (same across Monad and major EVM
/// chains).
pub const MULTICALL3_ADDRESS: &str = "0xcA11bde05977b3631167028862bE2a173976CA11";

const AGGREGATE_SIGNATURE: &str = "aggregate((address,bytes)[])";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MulticallCall {
    pub target: [u8; 20],
    pub call_data: Vec<u8>,
}

/// ABI-encode `aggregate((address,bytes)[])` calldata.
pub fn encode_aggregate(calls: &[MulticallCall]) -> Vec<u8> {
    let mut out = function_selector(AGGREGATE_SIGNATURE).to_vec();
    // Dynamic array offset (relative to start of params = 32 bytes).
    push_word_u128(&mut out, 32);
    // Array length.
    push_word_u128(&mut out, calls.len() as u128);

    // Pre-encode each dynamic tuple `(address, bytes)`.
    let mut encoded_tuples = Vec::with_capacity(calls.len());
    for call in calls {
        let padded_len = call.call_data.len().div_ceil(32) * 32;
        let mut tuple = Vec::with_capacity(32 * 3 + padded_len);
        tuple.extend_from_slice(&address_word(&call.target));
        // Offset to `bytes` within the tuple = 64 bytes (2 words).
        push_word_u128(&mut tuple, 64);
        push_word_u128(&mut tuple, call.call_data.len() as u128);
        tuple.extend_from_slice(&call.call_data);
        tuple.resize(tuple.len() + (padded_len - call.call_data.len()), 0);
        encoded_tuples.push(tuple);
    }

    // Offsets to each tuple, relative to the start of the offsets table.
    let mut next_offset = calls.len() * 32;
    for tuple in &encoded_tuples {
        push_word_u128(&mut out, next_offset as u128);
        next_offset += tuple.len();
    }
    for tuple in encoded_tuples {
        out.extend_from_slice(&tuple);
    }
    out
}

/// ABI-decode `(uint256 blockNumber, bytes[] returnData)` returned by
/// `Multicall3.aggregate`.
pub fn decode_aggregate(data: &[u8]) -> Result<(u64, Vec<Vec<u8>>), EvmError> {
    let block_number = read_word_u64(data, 0, "multicall blockNumber")?;
    let array_offset = read_word_usize(data, 32, "multicall returnData offset")?;
    let count = read_word_usize(data, array_offset, "multicall returnData length")?;
    let heads_start = array_offset
        .checked_add(32)
        .ok_or_else(|| EvmError::new("multicall returnData offset overflow"))?;
    if count > data.len().saturating_sub(heads_start) / 32 {
        return Err(EvmError::new("multicall returnData length exceeds payload"));
    }

    // ABI tails follow the offset table in order. Reject aliases before
    // copying so total decoded bytes cannot exceed the response size.
    let mut tail_start = heads_start + count * 32;
    let mut results = Vec::with_capacity(count);
    for idx in 0..count {
        let head_pos = heads_start
            .checked_add(idx * 32)
            .ok_or_else(|| EvmError::new("multicall element offset overflow"))?;
        let rel_offset = read_word_usize(data, head_pos, "multicall element offset")?;
        let elem_start = heads_start
            .checked_add(rel_offset)
            .ok_or_else(|| EvmError::new("multicall element start overflow"))?;
        if elem_start < tail_start || !rel_offset.is_multiple_of(32) {
            return Err(EvmError::new("invalid multicall returnData tail offset"));
        }
        let elem_len = read_word_usize(data, elem_start, "multicall element length")?;
        let bytes_start = elem_start
            .checked_add(32)
            .ok_or_else(|| EvmError::new("multicall element data start overflow"))?;
        let bytes_end = bytes_start
            .checked_add(elem_len)
            .ok_or_else(|| EvmError::new("multicall element data end overflow"))?;
        let slice = data
            .get(bytes_start..bytes_end)
            .ok_or_else(|| EvmError::new("multicall returnData truncated"))?;
        tail_start = bytes_end;
        results.push(slice.to_vec());
    }
    Ok((block_number, results))
}

/// ABI-encode `(uint256 blockNumber, bytes[] returnData)` for tests.
#[cfg(test)]
pub fn encode_aggregate_return(block_number: u64, returns: &[&[u8]]) -> Vec<u8> {
    use super::abi::uint_word;
    let mut out = Vec::new();
    out.extend_from_slice(&uint_word(u128::from(block_number)));
    // Offset to bytes[] = 64.
    push_word_u128(&mut out, 64);
    // Array length.
    push_word_u128(&mut out, returns.len() as u128);

    let mut encoded_elems = Vec::with_capacity(returns.len());
    for item in returns {
        let padded_len = item.len().div_ceil(32) * 32;
        let mut elem = Vec::with_capacity(32 + padded_len);
        push_word_u128(&mut elem, item.len() as u128);
        elem.extend_from_slice(item);
        elem.resize(elem.len() + (padded_len - item.len()), 0);
        encoded_elems.push(elem);
    }

    let mut next_offset = returns.len() * 32;
    for elem in &encoded_elems {
        push_word_u128(&mut out, next_offset as u128);
        next_offset += elem.len();
    }
    for elem in encoded_elems {
        out.extend_from_slice(&elem);
    }
    out
}

fn read_word_u64(data: &[u8], offset: usize, field: &str) -> Result<u64, EvmError> {
    let end = offset
        .checked_add(32)
        .ok_or_else(|| EvmError::new(format!("{field} offset overflow")))?;
    let word = data
        .get(offset..end)
        .ok_or_else(|| EvmError::new(format!("{field} truncated")))?;
    word_to_u64(word).ok_or_else(|| EvmError::new(format!("{field} exceeds u64")))
}

fn read_word_usize(data: &[u8], offset: usize, field: &str) -> Result<usize, EvmError> {
    let value = read_word_u64(data, offset, field)?;
    usize::try_from(value).map_err(|_| EvmError::new(format!("{field} exceeds usize")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evm::abi::uint_word;

    #[test]
    fn aggregate_selector_matches_multicall3_spec() {
        assert_eq!(
            function_selector(AGGREGATE_SIGNATURE),
            [0x25, 0x2d, 0xba, 0x42]
        );
    }

    #[test]
    fn encode_aggregate_encodes_dynamic_tuples_with_expected_offsets() {
        let calls = vec![
            MulticallCall {
                target: [0x11; 20],
                call_data: vec![0xaa, 0xbb, 0xcc, 0xdd],
            },
            MulticallCall {
                target: [0x22; 20],
                call_data: vec![0x01; 36],
            },
        ];
        let encoded = encode_aggregate(&calls);
        assert_eq!(&encoded[0..4], &[0x25, 0x2d, 0xba, 0x42]);
        let params = &encoded[4..];
        // Offset to array = 32, length = 2.
        assert_eq!(read_word_usize(params, 0, "array_offset").unwrap(), 32);
        assert_eq!(read_word_usize(params, 32, "len").unwrap(), 2);
        // Tuple 0 starts right after the 2 offset words (64 bytes).
        assert_eq!(read_word_usize(params, 64, "t0_off").unwrap(), 64);
        // Tuple 0 has address (32) + bytes_off (32) + len (32) + 1 padded word (32) = 128 bytes.
        assert_eq!(read_word_usize(params, 96, "t1_off").unwrap(), 64 + 128);
        // Tuple 0 content: target, bytes_off=64, len=4, data.
        let t0 = &params[64 + 64..64 + 64 + 128];
        assert_eq!(&t0[12..32], &[0x11; 20]);
        assert_eq!(read_word_usize(t0, 32, "t0_data_off").unwrap(), 64);
        assert_eq!(read_word_usize(t0, 64, "t0_data_len").unwrap(), 4);
        assert_eq!(&t0[96..100], &[0xaa, 0xbb, 0xcc, 0xdd]);
        // Tuple 1 content: target, bytes_off=64, len=36, 2 padded words (64 bytes).
        let t1 = &params[64 + 64 + 128..];
        assert_eq!(t1.len(), 32 * 3 + 64);
        assert_eq!(&t1[12..32], &[0x22; 20]);
        assert_eq!(read_word_usize(t1, 64, "t1_data_len").unwrap(), 36);
        assert_eq!(&t1[96..132], &[0x01; 36]);
    }

    #[test]
    fn decode_aggregate_round_trips_and_rejects_truncated_data() {
        let word_a = uint_word(42);
        let word_b = uint_word(9001);
        let empty: &[u8] = &[];
        let raw = encode_aggregate_return(0x123, &[&word_a, empty, &word_b]);
        let (block, decoded) = decode_aggregate(&raw).unwrap();
        assert_eq!(block, 0x123);
        assert_eq!(decoded, vec![word_a.to_vec(), vec![], word_b.to_vec()]);

        assert!(decode_aggregate(&raw[..16]).is_err());
        assert!(decode_aggregate(&raw[..raw.len() - 4]).is_err());
    }

    #[test]
    fn decode_aggregate_rejects_aliased_tails_and_heads() {
        let mut raw = encode_aggregate_return(1, &[&[1; 64], &[2; 64]]);
        raw.copy_within(96..128, 128);
        assert!(decode_aggregate(&raw).is_err());
        raw[96..128].fill(0);
        assert!(decode_aggregate(&raw).is_err());
    }

    #[test]
    fn decode_aggregate_rejects_oversized_count_without_panicking() {
        let mut raw = [0u8; 96];
        raw[31] = 1; // blockNumber = 1
        raw[63] = 64; // returnData offset = 64
        raw[88..96].copy_from_slice(&(1u64 << 60).to_be_bytes());
        assert!(decode_aggregate(&raw).is_err());
    }
}

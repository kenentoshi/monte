"""Hyperliquid's own Python SDK's answers for `order` actions that pay a
priority fee, for the adapter's tests to match byte for byte.

Every value comes from hyperliquid-python-sdk: it builds the order wires, the
action, its hash, the signature and the request, and `msgpack` encodes them.
The Rust crates are not consulted for any value.

The key is a public test key. It holds nothing and must never be funded.

Usage, with hyperliquid-python-sdk 0.24.1 installed:
python3 -I gen_hyperliquid_priority_fee_vectors.py > hyperliquid_priority_fees.json
"""

import json
import sys
from importlib.metadata import version
from types import SimpleNamespace

import eth_account
import msgpack
from hyperliquid.exchange import Exchange
from hyperliquid.utils.signing import (
    action_hash,
    order_request_to_order_wire,
    order_wires_to_order_action,
    sign_l1_action,
)
from hyperliquid.utils.types import Cloid

KEY = "0x" + "11" * 32
VAULT = "0xabcdef0123456789abcdef0123456789abcdef01"
# The adapter's session start in its tests, in nanoseconds: the high 64 bits
# of its cloids, and in milliseconds its first action nonce.
SESSION = 1_790_000_000_000_000_000
NONCE = SESSION // 1_000_000

# Every width a MessagePack integer up to the highest rate takes, at its edges.
RATES = [1, 127, 128, 255, 256, 10_000, 12_345, 65_535, 65_536, 80_000, 100_000_000]


def order(n, is_buy, price, size, tif, reduce_only=False):
    return {
        "coin": "BTC",
        "is_buy": is_buy,
        "sz": size,
        "limit_px": price,
        "order_type": {"limit": {"tif": tif}},
        "reduce_only": reduce_only,
        "cloid": Cloid.from_int((SESSION << 64) | n),
    }


CASES = [
    ("no priority fee", [order(1, True, 60_000.0, 0.003, "Ioc")], "na", None, None),
    (
        "1 bp",
        [
            order(1, True, 60_000.0, 0.003, "Ioc"),
            order(2, False, 59_990.0, 0.25, "Ioc", reduce_only=True),
        ],
        {"p": 10_000},
        None,
        None,
    ),
    (
        "a post-only batch at no whole number of bps",
        [order(1, True, 60_000.0, 0.003, "Alo"), order(2, False, 60_001.0, 0.003, "Alo")],
        {"p": 12_345},
        None,
        None,
    ),
    ("8 bps for a subaccount", [order(1, True, 60_000.0, 0.003, "Ioc")], {"p": 80_000}, VAULT, None),
    (
        "8 bps for a subaccount, expiring",
        [order(1, True, 60_000.0, 0.003, "Ioc")],
        {"p": 80_000},
        VAULT,
        NONCE + 5_000,
    ),
    ("the highest rate", [order(1, False, 60_000.0, 0.003, "Ioc")], {"p": 100_000_000}, None, None),
]


def request(action, signature, vault, expires_after):
    """The body the SDK would POST to /exchange."""
    sent = []
    exchange = SimpleNamespace(
        vault_address=vault,
        expires_after=expires_after,
        post=lambda path, payload: sent.append(payload),
    )
    Exchange._post_action(exchange, action, signature, NONCE)
    return json.dumps(sent[0], separators=(",", ":"))


def vector(name, orders, grouping, vault, expires_after):
    wallet = eth_account.Account.from_key(KEY)
    wires = [order_request_to_order_wire(item, 0) for item in orders]
    action = order_wires_to_order_action(wires, None, grouping)

    def sign(is_mainnet):
        signature = sign_l1_action(wallet, action, vault, NONCE, expires_after, is_mainnet)
        # The SDK prints both words without leading zeros.
        return {
            "r": "0x" + signature["r"][2:].zfill(64),
            "s": "0x" + signature["s"][2:].zfill(64),
            "v": signature["v"],
        }

    return {
        "name": name,
        "orders": wires,
        "priority_fee_rate": None if grouping == "na" else grouping["p"],
        "vault_address": vault,
        "expires_after": expires_after,
        "nonce": NONCE,
        "msgpack": msgpack.packb(action).hex(),
        "action_hash": action_hash(action, vault, NONCE, expires_after).hex(),
        "mainnet": sign(True),
        "testnet": sign(False),
        "mainnet_request": request(action, sign(True), vault, expires_after),
    }


json.dump(
    {
        "sdk": f"hyperliquid-python-sdk {version('hyperliquid-python-sdk')}",
        "groupings": [{"p": p, "msgpack": msgpack.packb({"p": p}).hex()} for p in RATES],
        "actions": [vector(*case) for case in CASES],
    },
    sys.stdout,
    indent=2,
)
print()

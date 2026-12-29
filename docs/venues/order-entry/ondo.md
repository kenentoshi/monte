# Ondo Perps Order Entry

Live limit orders for Ondo USD perpetuals over signed REST, with private WebSocket updates for orders, fills and liquidation.

| | |
| --- | --- |
| **Products & IDs** | USD perpetuals (`BTC-USD.P` → `ONDO.BTCUSDP`) |
| **Transport** | REST requests and private WebSocket reports on the `ondo-oe` worker |
| **Auth & gas** | API key and HMAC-SHA256 secret. No gas. |
| **Order types** | Limit GTC, post-only GTC and IOC |
| **Client order IDs** | The adapter cancels by venue `orderId` after acknowledgement. No pre-ack cancels. |
| **Native modify** | Unsupported by the adapter. Cancel and submit to change a quote. |
| **Fills** | `fillsPerps` supplies execution price, quantity and maker status |
| **Fees** | Reported per fill, net of rebate (`fills_report_fees = true`) |
| **Position & margin** | Signed base position, USD wallet balance and available margin |
| **Startup** | Check market and account, cancel resting orders in the configured market and verify cleanup |
| **Shutdown** | Individual cancels with 15 seconds of grace, followed by a market-wide sweep and reconciliation |
| **Dead-man switch** | None configured by the adapter |
| **Reconnect & recovery** | A lost private stream stops trading and triggers a REST sweep. Verify the account before restarting. |
| **Market data** | [Ondo Perps Market Data](../market-data/ondo.md) |

::: warning Watch out
- **Dedicated account.** Give each market a separate account and API key. An external amendment can change a resting order’s price or size without the worker detecting it.
- **Disconnect risk.** Orders can remain live if REST is unavailable during the sweep.
- **Verification scope.** Private order entry has only been tested against a fake venue.
:::

See [Running Live Strategies](../../operations/live-strategies.md) for setup and the [order entry comparison](README.md#comparison) for other venues.

## Orders

Startup verifies the tick against `quoteIncrement`. Size must be a whole positive multiple of `baseIncrement`. Submissions use `POST /v1/perps/orders` with a two-second matching deadline measured from the request timestamp. A GTC order can rest past that deadline. The worker serializes order requests and cancels by `orderId`. Private updates and heartbeat checks continue while HTTP requests are pending. Use cancel and submit for price changes.

## Fills and Fees

`fillsPerps` provides the maker flag, fill ID, price, size, fee and any rebate. The adapter subtracts the rebate from the fee. The default maker and taker rates are 2 and 5 bps.

## Position and Margin

The adapter reads signed base quantity from positions and reports wallet balance and available margin. It leaves leverage unchanged.

## Startup and Shutdown

Startup locks the API key fingerprint and account ID, checks the key's account, cancels open orders in the selected market and verifies the result. Startup checks every open-order page and refuses to trade with orders in another market, running TWAPs or position stops. The worker waits for all reported fills before acknowledging cancellation or expiry. An unsolicited removal expires the remaining quantity.

When the runtime closes the command queue, the worker finishes the in-flight request and skips unsent requests, including individual cancels. It then sweeps the configured market and checks the final position against the starting position and observed fills.

## Failures and Recovery

| Failure | Handling |
| --- | --- |
| Invalid tick, size or post-only IOC | Local rejection |
| Explicit order refusal | Classified rejection |
| Private sequence gap, lost session or ambiguous REST response | Stop and sweep |
| Unknown fill, liquidation or persistent position discrepancy | Stop and sweep |

## Timestamps

The worker records dispatch as `send_start_ts`. The HTTP client does not expose socket write completion, so `send_done_ts` stays unset. The worker records the response arrival and the venue's creation, cancellation or fill time when available.

## Configuration

Use the following `runtime.json` venue block with the account ID from `GET /v1/account`.

```json
{
  "venue": {
    "type": "Ondo",
    "account_id": "123456789",
    "instrument": "ONDO.BTCUSDP",
    "market": "BTC-USD.P",
    "tick_size": 1
  }
}
```

### Config fields

| Field | Required | Meaning |
| --- | --- | --- |
| `type` | Yes | `Ondo` |
| `account_id` | Yes | Numeric account ID as a string. The API key must belong to this account. |
| `market` | Yes | Native perpetual market ID, such as `BTC-USD.P` |
| `instrument` | Yes | Matching Monte instrument, such as `ONDO.BTCUSDP` |
| `tick_size` | Yes | Positive price tick matching `quoteIncrement` |
| `api_key_env`, `api_secret_env` | No | Environment variable names for the credentials below |
| `max_order_quantity` | No | Per-order quantity cap in base units |
| `max_order_quote_notional` | No | Per-order notional cap in USD |

### Secrets (`secrets.env`)

| Default environment variable | Override field | Value |
| --- | --- | --- |
| `ONDO_API_KEY` | `api_key_env` | Full API key ID including its prefix |
| `ONDO_API_SECRET` | `api_secret_env` | Full signing secret including its prefix |

For multiple Ondo markets, set distinct credential variable names per venue. Configuration validation rejects repeated account IDs and API key variable names. Startup also checks the resolved key fingerprints.

## Implementation Notes

::: details Signing
REST signs the millisecond timestamp, method, request path including query and exact body. WebSocket login signs the timestamp and `ondo_perps_ws_login`. See [API key authentication](https://docs.ondoperps.xyz/api-reference/api_key_authentication) and the [REST specification](https://docs.ondoperps.xyz/api-reference/rest-spec.json).
:::

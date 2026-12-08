# Fixed-Point Price and Quantity

## Invariant

The matching core never stores price or quantity in `float64`.

- `PriceTicks` is an `int64` price scaled by the market's `price_scale`.
- `QtyLots` is an `int64` base quantity scaled by the market's `qty_scale`.
- `QuoteUnits` is an `int64` quote-asset amount in the quote asset's smallest unit.
- Price levels, resting quantity, filled quantity, and trade quantity are all integers.

Each market owns one `MarketRules` value containing `price_scale`, `qty_scale`,
`quote_scale`, price tick, base lot size, quote step, and `scale_version`.
Commands, events, WAL records, snapshots, and trade payloads carry the scale
metadata required to interpret their integers.

## Exact Notional

For:

```text
real price = price_ticks / 10^price_scale
real qty   = qty_lots / 10^qty_scale
```

the quote amount is:

```text
quote_units = round(
    price_ticks * qty_lots * 10^quote_scale
    / (10^price_scale * 10^qty_scale)
)
```

`internal/fixedpoint.MulDivRound` performs this calculation without float64.
The common 128-bit-safe path uses `math/bits` and does not allocate; overflow or
extreme scale combinations fall back to `big.Int` and are range-checked before
conversion to `int64`.

There is no `1e-9` or similar tolerance in matching-core comparisons.
Alignment checks use integer remainder:

```text
price_ticks % price_tick == 0
qty_lots    % qty_step   == 0
quote_units % quote_step == 0
```

## Boundaries

HTTP JSON accepts decimal strings and legacy JSON numbers, but converts directly
to scaled integers during request decoding. Responses expose decimal strings and
the corresponding integer fields plus scale metadata.

Database writes store integer ticks/lots and quote units. Human-readable decimal
values belong in API formatting, database views, or the legacy read-only mirror
columns used during migration.

WAL command format V3, outbox event format V4, and snapshot stream format V4 are
the first durable formats that require the integer representation and scale
metadata. Older formats are decoded at the persistence boundary using the
project's legacy 8/8/6 scales; matching never passes through float64.

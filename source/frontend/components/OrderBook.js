function compactDecimal(value) {
  const text = String(value ?? '0');
  if (!text.includes('.')) return text;
  return text.replace(/0+$/, '').replace(/\.$/, '') || '0';
}

function formatTicks(ticks, scale) {
  const raw = String(ticks ?? '0');
  const value = BigInt(raw);
  const decimals = Number(scale ?? 0);
  if (decimals <= 0) return value.toString();
  const negative = value < 0n;
  const digits = (negative ? -value : value).toString().padStart(decimals + 1, '0');
  const split = digits.length - decimals;
  const formatted = `${digits.slice(0, split)}.${digits.slice(split)}`;
  return `${negative ? '-' : ''}${compactDecimal(formatted)}`;
}

function Row({ order, side }) {
  return (
    <div className="grid grid-cols-3 gap-2 px-3 py-1.5 font-mono text-xs odd:bg-black/[0.025]">
      <span className={side === 'ask' ? 'text-rose-600' : 'text-emerald-600'}>
        {compactDecimal(order.Price)}
      </span>
      <span className="text-right">{compactDecimal(order.Size)}</span>
      <span className="text-right text-black/40">u{order.UserID}</span>
    </div>
  );
}

export default function OrderBook({ book, lastTrade, loading, error }) {
  const asks = (book?.Asks || []).slice(0, 10);
  const bids = (book?.Bids || []).slice(0, 10);
  const bestBid = book?.Bids?.[0];
  const bestAsk = book?.Asks?.[0];
  const spread =
    bestAsk?.PriceTicks && bestBid?.PriceTicks
      ? formatTicks(
          BigInt(bestAsk.PriceTicks) - BigInt(bestBid.PriceTicks),
          book?.PriceScale,
        )
      : '';

  return (
    <section className="card">
      <div className="flex items-start justify-between gap-4">
        <div>
          <p className="label">ETH / USD · live orderbook</p>
          <h2 className="mt-2 text-2xl font-semibold tracking-tight">Market depth</h2>
        </div>
        <div className="text-right">
          <p className="label">Last trade</p>
          <p className="mt-1 font-mono text-2xl text-emerald-700">
            {lastTrade ? compactDecimal(lastTrade.Price) : '—'}
          </p>
        </div>
      </div>

      <div className="mt-4 grid grid-cols-3 gap-2 rounded-xl bg-black/[0.04] px-3 py-2 text-[10px] uppercase tracking-widest text-black/45">
        <span>Price</span>
        <span className="text-right">Size</span>
        <span className="text-right">User</span>
      </div>

      {error && <p className="mt-3 rounded-lg bg-rose-50 px-3 py-2 text-xs text-rose-700">{error}</p>}

      <div className="mt-2 space-y-1">
        <p className="px-3 pt-2 text-[10px] font-bold uppercase tracking-widest text-rose-600">Asks</p>
        {asks.length ? asks.map((o) => <Row key={`${o.ID}-${o.Timestamp}`} order={o} side="ask" />) : (
          <p className="px-3 py-3 text-xs text-black/35">No asks. Place a limit sell order.</p>
        )}

        <div className="my-2 flex items-center justify-between border-y border-dashed border-black/15 px-3 py-2 font-mono text-xs">
          <span>spread</span>
          <span>{spread || '—'}</span>
        </div>

        <p className="px-3 text-[10px] font-bold uppercase tracking-widest text-emerald-600">Bids</p>
        {bids.length ? bids.map((o) => <Row key={`${o.ID}-${o.Timestamp}`} order={o} side="bid" />) : (
          <p className="px-3 py-3 text-xs text-black/35">No bids. Place a limit buy order.</p>
        )}
      </div>

      <div className="mt-4 flex justify-between border-t border-black/10 pt-3 text-xs text-black/45">
        <span>Bid volume: {compactDecimal(book?.TotalBidVolume || '0')}</span>
        <span>Ask volume: {compactDecimal(book?.TotalAskVolume || '0')}</span>
        <span>{loading ? 'refreshing…' : '3s polling'}</span>
      </div>
    </section>
  );
}

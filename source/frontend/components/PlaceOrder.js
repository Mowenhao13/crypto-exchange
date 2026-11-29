import { useState } from 'react';
import { placeOrder } from '../lib/api';

const demoUserID = Number(process.env.NEXT_PUBLIC_DEMO_USER_ID || 7);

export default function PlaceOrder({ onPlaced }) {
  const [type, setType] = useState('LIMIT');
  const [side, setSide] = useState('buy');
  const [size, setSize] = useState('1');
  const [price, setPrice] = useState('1000');
  const [userID, setUserID] = useState(String(demoUserID));
  const [status, setStatus] = useState('');
  const [busy, setBusy] = useState(false);

  async function submit(event) {
    event.preventDefault();
    setBusy(true);
    setStatus('');
    try {
      const data = await placeOrder({
        userID,
        type,
        bid: side === 'buy',
        size,
        price: type === 'LIMIT' ? price : 0,
      });
      setStatus(`提交成功，订单 ID：${data.OrderID}`);
      await onPlaced?.();
    } catch (err) {
      setStatus(`提交失败：${err?.response?.data?.message || err?.message || err}`);
    } finally {
      setBusy(false);
    }
  }

  return (
    <section className="card">
      <p className="label">Place order</p>
      <h2 className="mt-2 text-2xl font-semibold tracking-tight">Send to matching engine</h2>

      <form className="mt-5 space-y-4" onSubmit={submit}>
        <div className="grid grid-cols-2 gap-2 rounded-xl bg-black/[0.04] p-1">
          {['buy', 'sell'].map((value) => (
            <button
              type="button"
              key={value}
              onClick={() => setSide(value)}
              className={`rounded-lg px-3 py-2 text-sm font-semibold capitalize transition ${
                side === value ? (value === 'buy' ? 'bg-emerald-600 text-white' : 'bg-rose-600 text-white') : 'text-black/50'
              }`}
            >
              {value === 'buy' ? 'Buy / Bid' : 'Sell / Ask'}
            </button>
          ))}
        </div>

        <div className="grid grid-cols-2 gap-2 rounded-xl bg-black/[0.04] p-1">
          {['LIMIT', 'MARKET'].map((value) => (
            <button
              type="button"
              key={value}
              onClick={() => setType(value)}
              className={`rounded-lg px-3 py-2 text-xs font-bold tracking-widest transition ${
                type === value ? 'bg-ink text-white' : 'text-black/50'
              }`}
            >
              {value}
            </button>
          ))}
        </div>

        <label className="block">
          <span className="label">Size (ETH)</span>
          <input className="input mt-1 font-mono" value={size} onChange={(e) => setSize(e.target.value)} type="number" min="0" step="0.01" required />
        </label>

        <label className="block">
          <span className="label">Limit price</span>
          <input
            className="input mt-1 font-mono disabled:opacity-40"
            value={price}
            onChange={(e) => setPrice(e.target.value)}
            type="number"
            min="0"
            step="0.01"
            disabled={type === 'MARKET'}
            required={type === 'LIMIT'}
          />
        </label>

        <label className="block">
          <span className="label">Exchange user ID</span>
          <input className="input mt-1 font-mono" value={userID} onChange={(e) => setUserID(e.target.value)} type="number" required />
          <span className="mt-1 block text-[11px] leading-relaxed text-black/40">
            教学后端用数字 UserID 选择 Ganache 钱包，不做签名认证。切勿用于真实资金。
          </span>
        </label>

        <button className="btn w-full" type="submit" disabled={busy}>
          {busy ? 'Submitting…' : `Place ${type.toLowerCase()} ${side} order`}
        </button>

        {status && <p className="break-all rounded-lg bg-black/[0.04] px-3 py-2 font-mono text-xs">{status}</p>}
      </form>
    </section>
  );
}

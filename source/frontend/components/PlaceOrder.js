import { useState } from 'react';
import { ArrowUpRight, Loader2, LockKeyhole, LogIn } from 'lucide-react';
import { placeOrder } from '../lib/api';
import { useAuth } from './AuthProvider';

export default function PlaceOrder({ onPlaced }) {
  const { hydrating, isAuthenticated, openAuth, user } = useAuth();
  const [type, setType] = useState('LIMIT');
  const [side, setSide] = useState('buy');
  const [size, setSize] = useState('1');
  const [price, setPrice] = useState('1000');
  const [status, setStatus] = useState('');
  const [busy, setBusy] = useState(false);

  async function submit(event) {
    event.preventDefault();
    setBusy(true);
    setStatus('');
    try {
      const data = await placeOrder({
        type,
        bid: side === 'buy',
        size,
        price: type === 'LIMIT' ? price : 0,
      });
      setStatus(`提交成功，订单 ID：${data.OrderID}`);
      await onPlaced?.();
    } catch (err) {
      setStatus(`提交失败：${err?.message || err}`);
    } finally {
      setBusy(false);
    }
  }

  if (hydrating) {
    return (
      <section className="card flex min-h-80 items-center justify-center">
        <Loader2 className="animate-spin text-black/35" size={22} />
      </section>
    );
  }

  if (!isAuthenticated) {
    return (
      <section className="card flex min-h-80 flex-col justify-between">
        <div>
          <span className="flex h-11 w-11 items-center justify-center rounded-xl bg-ink text-acid">
            <LockKeyhole size={20} />
          </span>
          <p className="label mt-5">Authenticated trading</p>
          <h2 className="mt-2 text-2xl font-semibold">登录后提交订单</h2>
          <p className="mt-2 text-sm leading-6 text-black/55">
            交易身份由 JWT 会话确定，网关会拦截冒用用户 ID 和冻结账户。
          </p>
        </div>

        <button
          type="button"
          className="btn mt-6 flex w-full items-center justify-center gap-2"
          onClick={() => openAuth('login')}
        >
          <LogIn size={17} />
          登录交易账户
        </button>
      </section>
    );
  }

  return (
    <section className="card">
      <div className="flex items-center justify-between gap-3">
        <p className="label">Place order</p>
        <span className="flex items-center gap-1.5 font-mono text-[11px] text-black/45">
          <span className="h-1.5 w-1.5 rounded-full bg-emerald-500" />
          @{user.username}
        </span>
      </div>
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

        <button className="btn flex w-full items-center justify-center gap-2" type="submit" disabled={busy}>
          {busy ? <Loader2 className="animate-spin" size={17} /> : <ArrowUpRight size={17} />}
          {busy ? 'Submitting…' : `Place ${type.toLowerCase()} ${side} order`}
        </button>

        {status && <p className="break-all rounded-lg bg-black/[0.04] px-3 py-2 font-mono text-xs">{status}</p>}
      </form>
    </section>
  );
}

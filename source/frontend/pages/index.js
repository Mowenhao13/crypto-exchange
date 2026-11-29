import Head from 'next/head';
import { useCallback, useEffect, useState } from 'react';
import BalanceCard from '../components/BalanceCard';
import Navigation from '../components/Navigation';
import OrderBook from '../components/OrderBook';
import PlaceOrder from '../components/PlaceOrder';
import useEthereum from '../hooks/useEthereum';
import { EXCHANGE_URL, fetchBook, fetchTrades } from '../lib/api';

export default function Home() {
  const ethereum = useEthereum();
  const [book, setBook] = useState(null);
  const [lastTrade, setLastTrade] = useState(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');

  const loadMarket = useCallback(async () => {
    try {
      setError('');
      const [nextBook, trades] = await Promise.all([
        fetchBook('ETH'),
        fetchTrades('ETH'),
      ]);
      setBook(nextBook);
      setLastTrade(trades.length ? trades[trades.length - 1] : null);
    } catch (err) {
      setError(`无法读取交易所 API：${err?.message || err}`);
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    loadMarket();
    const timer = setInterval(loadMarket, 3000);
    return () => clearInterval(timer);
  }, [loadMarket]);

  return (
    <>
      <Head>
        <title>Exchange.GG · Go Crypto Exchange</title>
        <meta name="viewport" content="width=device-width, initial-scale=1" />
      </Head>

      <Navigation {...ethereum} />

      <main className="mx-auto max-w-7xl space-y-5 px-5 py-8">
        <div className="flex flex-wrap items-end justify-between gap-4">
          <div>
            <p className="label">Full-stack learning project</p>
            <h1 className="mt-2 text-4xl font-semibold tracking-[-0.04em]">
              Trade the exchange you built.
            </h1>
            <p className="mt-2 max-w-2xl text-sm leading-6 text-black/55">
              Next.js + Tailwind + MetaMask + ethers.js 调用 Go 撮合引擎。
              这是第 12 课的可运行参考实现，不是生产级交易系统。
            </p>
          </div>
          <a className="btn" href={`${EXCHANGE_URL}/book/ETH`} target="_blank" rel="noreferrer">
            Open Go API ↗
          </a>
        </div>

        {ethereum.error && (
          <div className="rounded-xl border border-rose-200 bg-rose-50 px-4 py-3 text-sm text-rose-700">
            {ethereum.error}
          </div>
        )}

        <BalanceCard {...ethereum} />

        <div className="grid gap-5 lg:grid-cols-[1.25fr_0.75fr]">
          <OrderBook book={book} lastTrade={lastTrade} loading={loading} error={error} />
          <PlaceOrder onPlaced={loadMarket} />
        </div>

        <section id="source" className="card text-sm leading-7 text-black/55">
          <p className="label">Read this before running</p>
          <p className="mt-2">
            后端把私钥写进程里，并用 <code className="font-mono">UserID</code> 映射 Ganache
            账户，没有签名鉴权、风控、数据库、订单锁仓和真实撮合公平性保证。
            这是教学沙盒，只能连接本地 Ganache，不要放真实资产。
          </p>
        </section>
      </main>
    </>
  );
}

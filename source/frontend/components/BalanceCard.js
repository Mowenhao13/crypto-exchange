export default function BalanceCard({ address, balance, chainId, switchToGanache }) {
  const wrongNetwork = chainId && chainId !== '1337';

  return (
    <section className="card flex flex-wrap items-end justify-between gap-5">
      <div>
        <p className="label">Wallet balance</p>
        <p className="mt-2 font-mono text-4xl font-semibold tracking-tight">
          {Number(balance).toFixed(4)} <span className="text-lg text-black/40">ETH</span>
        </p>
        <p className="mt-2 max-w-xl break-all font-mono text-xs text-black/45">
          {address || '连接 MetaMask 后显示地址'}
        </p>
      </div>
      <div className="text-right">
        <p className="label">Network</p>
        <p className="mt-2 font-mono text-sm">{chainId || 'not connected'}</p>
        {wrongNetwork && (
          <button className="mt-3 rounded-lg bg-ember px-3 py-2 text-xs font-semibold text-white" onClick={switchToGanache}>
            Switch to Ganache (1337)
          </button>
        )}
      </div>
    </section>
  );
}

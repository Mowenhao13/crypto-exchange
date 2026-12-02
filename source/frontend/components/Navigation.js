import { LogIn, LogOut } from 'lucide-react';
import { EXCHANGE_URL } from '../lib/api';
import { useAuth } from './AuthProvider';

function shortAddress(address) {
  if (!address) return '';
  return `${address.slice(0, 6)}…${address.slice(-4)}`;
}

export default function Navigation({ address, balance, isConnecting, connect }) {
  const { hydrating, isAuthenticated, openAuth, logout, user } = useAuth();

  return (
    <header className="border-b border-white/10 bg-ink text-white">
      <div className="mx-auto flex max-w-7xl flex-wrap items-center gap-4 px-5 py-4">
        <div className="mr-auto flex items-center gap-3">
          <span className="h-2.5 w-2.5 rounded-full bg-acid shadow-[0_0_18px_#c9ff4a]" />
          <span className="font-mono text-sm font-bold tracking-[0.22em]">
            EXCHANGE.GG
          </span>
          <span className="hidden rounded-full border border-white/15 px-2 py-0.5 text-[10px] uppercase tracking-widest text-white/50 sm:inline">
            local sandbox
          </span>
        </div>

        <a className="hidden text-xs text-white/60 hover:text-white sm:inline" href={`${EXCHANGE_URL}/book/ETH`} target="_blank" rel="noreferrer">
          JSON API
        </a>
        <a className="hidden text-xs text-white/60 hover:text-white sm:inline" href="#source" >
          Source
        </a>

        {isAuthenticated ? (
          <div className="flex items-center gap-2 rounded-full border border-white/15 bg-white/5 py-1 pl-3 pr-1 font-mono text-xs">
            <span className="h-2 w-2 rounded-full bg-acid" />
            <span className="max-w-32 truncate text-white/80">@{user.username}</span>
            <button
              type="button"
              className="flex h-8 w-8 items-center justify-center rounded-full text-white/55 transition hover:bg-white/10 hover:text-white"
              aria-label="退出登录"
              title="退出登录"
              onClick={logout}
            >
              <LogOut size={15} />
            </button>
          </div>
        ) : (
          <button
            type="button"
            className="inline-flex items-center gap-2 rounded-xl border border-white/20 px-3 py-2 text-xs font-semibold text-white transition hover:bg-white/10 disabled:opacity-50"
            onClick={() => openAuth('login')}
            disabled={hydrating}
          >
            <LogIn size={15} />
            {hydrating ? 'Checking…' : '登录'}
          </button>
        )}

        {address ? (
          <div className="flex items-center gap-3 rounded-full border border-white/15 bg-white/5 px-3 py-1.5 font-mono text-xs">
            <span className="text-acid">{balance.slice(0, 8)} ETH</span>
            <span className="text-white/60">{shortAddress(address)}</span>
          </div>
        ) : (
          <button className="btn btn-acid" onClick={connect} disabled={isConnecting}>
            {isConnecting ? 'Connecting…' : 'Connect MetaMask'}
          </button>
        )}
      </div>
    </header>
  );
}

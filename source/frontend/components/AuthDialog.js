import { useEffect, useState } from 'react';
import {
  Eye,
  EyeOff,
  Loader2,
  LogIn,
  ShieldCheck,
  UserPlus,
  X,
} from 'lucide-react';
import { useAuth } from './AuthProvider';

export default function AuthDialog() {
  const {
    authOpen,
    authMode,
    authNotice,
    closeAuth,
    login,
    register,
  } = useAuth();
  const [mode, setMode] = useState('login');
  const [username, setUsername] = useState('');
  const [email, setEmail] = useState('');
  const [password, setPassword] = useState('');
  const [confirmPassword, setConfirmPassword] = useState('');
  const [showPassword, setShowPassword] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');

  useEffect(() => {
    if (!authOpen) return;
    setMode(authMode);
    setError('');
    setShowPassword(false);
  }, [authOpen, authMode]);

  useEffect(() => {
    setPassword('');
    setConfirmPassword('');
    setShowPassword(false);
    setError('');
  }, [authOpen]);

  useEffect(() => {
    if (!authOpen) return undefined;

    const previousOverflow = document.body.style.overflow;
    document.body.style.overflow = 'hidden';
    const handleKeyDown = (event) => {
      if (event.key === 'Escape') closeAuth();
    };
    window.addEventListener('keydown', handleKeyDown);
    return () => {
      document.body.style.overflow = previousOverflow;
      window.removeEventListener('keydown', handleKeyDown);
    };
  }, [authOpen, closeAuth]);

  if (!authOpen) return null;

  function switchMode(nextMode) {
    setMode(nextMode);
    setError('');
    setPassword('');
    setConfirmPassword('');
    setShowPassword(false);
  }

  async function submit(event) {
    event.preventDefault();
    setError('');
    if (mode === 'register' && password !== confirmPassword) {
      setError('两次输入的密码不一致。');
      return;
    }

    setBusy(true);
    try {
      if (mode === 'register') {
        await register({ username, email, password });
      } else {
        await login({ username, password });
      }
    } catch (submitError) {
      setError(submitError?.message || '认证失败，请稍后重试。');
    } finally {
      setBusy(false);
    }
  }

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-ink/55 p-4 backdrop-blur-sm"
      onMouseDown={(event) => {
        if (event.target === event.currentTarget) closeAuth();
      }}
    >
      <section
        role="dialog"
        aria-modal="true"
        aria-labelledby="auth-dialog-title"
        className="auth-panel max-h-[calc(100vh-2rem)] w-full max-w-md overflow-y-auto rounded-2xl border border-black/10 bg-paper p-5 shadow-2xl sm:p-7"
      >
        <div className="flex items-start justify-between gap-4">
          <div>
            <p className="label">Exchange access</p>
            <h2 id="auth-dialog-title" className="mt-2 text-2xl font-semibold">
              {mode === 'login' ? '登录交易账户' : '创建交易账户'}
            </h2>
          </div>
          <button
            type="button"
            className="icon-btn"
            aria-label="关闭登录窗口"
            title="关闭"
            onClick={closeAuth}
          >
            <X size={18} />
          </button>
        </div>

        <div className="mt-5 grid grid-cols-2 gap-1 rounded-xl bg-black/[0.05] p-1">
          <button
            type="button"
            role="tab"
            aria-selected={mode === 'login'}
            className={`auth-tab ${mode === 'login' ? 'auth-tab-active' : ''}`}
            onClick={() => switchMode('login')}
          >
            <LogIn size={15} />
            登录
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={mode === 'register'}
            className={`auth-tab ${mode === 'register' ? 'auth-tab-active' : ''}`}
            onClick={() => switchMode('register')}
          >
            <UserPlus size={15} />
            注册
          </button>
        </div>

        {authNotice && (
          <p className="mt-4 rounded-xl border border-amber-300 bg-amber-50 px-3 py-2.5 text-sm text-amber-900">
            {authNotice}
          </p>
        )}

        <form className="mt-5 space-y-4" onSubmit={submit}>
          <div>
            <label htmlFor="auth-username" className="label">
              用户名
            </label>
            <input
              id="auth-username"
              className="input mt-1.5"
              value={username}
              onChange={(event) => setUsername(event.target.value)}
              autoComplete="username"
              minLength={3}
              maxLength={32}
              required
              autoFocus
            />
          </div>

          {mode === 'register' && (
            <div>
              <label htmlFor="auth-email" className="label">
                邮箱
              </label>
              <input
                id="auth-email"
                className="input mt-1.5"
                value={email}
                onChange={(event) => setEmail(event.target.value)}
                type="email"
                autoComplete="email"
                maxLength={128}
                required
              />
            </div>
          )}

          <div>
            <label htmlFor="auth-password" className="label">
              密码
            </label>
            <span className="relative mt-1.5 block">
              <input
                id="auth-password"
                className="input pr-11"
                value={password}
                onChange={(event) => setPassword(event.target.value)}
                type={showPassword ? 'text' : 'password'}
                autoComplete={mode === 'register' ? 'new-password' : 'current-password'}
                minLength={8}
                maxLength={72}
                required
              />
              <button
                type="button"
                className="absolute right-1 top-1/2 flex h-9 w-9 -translate-y-1/2 items-center justify-center rounded-lg text-black/45 transition hover:bg-black/[0.05] hover:text-ink"
                aria-label={showPassword ? '隐藏密码' : '显示密码'}
                title={showPassword ? '隐藏密码' : '显示密码'}
                onClick={() => setShowPassword((visible) => !visible)}
              >
                {showPassword ? <EyeOff size={17} /> : <Eye size={17} />}
              </button>
            </span>
          </div>

          {mode === 'register' && (
            <div>
              <label htmlFor="auth-confirm-password" className="label">
                确认密码
              </label>
              <input
                id="auth-confirm-password"
                className="input mt-1.5"
                value={confirmPassword}
                onChange={(event) => setConfirmPassword(event.target.value)}
                type={showPassword ? 'text' : 'password'}
                autoComplete="new-password"
                minLength={8}
                maxLength={72}
                required
              />
            </div>
          )}

          {error && (
            <p role="alert" className="rounded-xl border border-rose-200 bg-rose-50 px-3 py-2.5 text-sm text-rose-700">
              {error}
            </p>
          )}

          <button className="btn flex w-full items-center justify-center gap-2" type="submit" disabled={busy}>
            {busy ? (
              <Loader2 className="animate-spin" size={17} />
            ) : mode === 'login' ? (
              <ShieldCheck size={17} />
            ) : (
              <UserPlus size={17} />
            )}
            {busy ? '正在验证…' : mode === 'login' ? '登录并开始交易' : '注册并登录'}
          </button>
        </form>
      </section>
    </div>
  );
}

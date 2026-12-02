import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useState,
} from 'react';
import {
  fetchCurrentUser,
  loginAccount,
  registerAccount,
  UNAUTHORIZED_EVENT,
} from '../lib/api';
import {
  clearSession as clearStoredSession,
  loadSession,
  saveSession as saveStoredSession,
} from '../lib/session';

const AuthContext = createContext(null);

function responseSession(response) {
  return {
    accessToken: response.accessToken,
    tokenType: response.tokenType || 'Bearer',
    expiresAt: response.expiresAt,
    permissions: response.permissions || [],
    user: response.user,
  };
}

export function AuthProvider({ children }) {
  const [session, setSession] = useState(null);
  const [hydrating, setHydrating] = useState(true);
  const [authOpen, setAuthOpen] = useState(false);
  const [authMode, setAuthMode] = useState('login');
  const [authNotice, setAuthNotice] = useState('');

  useEffect(() => {
    let active = true;
    const stored = loadSession();
    if (!stored) {
      setHydrating(false);
      return () => {
        active = false;
      };
    }

    setSession(stored);
    fetchCurrentUser(stored.user.id)
      .then((user) => {
        if (!active) return;
        const refreshed = { ...stored, user };
        saveStoredSession(refreshed);
        setSession(refreshed);
      })
      .catch((error) => {
        if (!active || (error.status !== 401 && error.status !== 403)) {
          return;
        }
        clearStoredSession();
        setSession(null);
        setAuthNotice(
          error.status === 403
            ? '该账户已被冻结，无法继续交易。'
            : '登录状态已过期，请重新登录。',
        );
        setAuthMode('login');
        setAuthOpen(true);
      })
      .finally(() => {
        if (active) setHydrating(false);
      });

    return () => {
      active = false;
    };
  }, []);

  useEffect(() => {
    const handleUnauthorized = (event) => {
      clearStoredSession();
      setSession(null);
      setAuthNotice(
        event.detail?.status === 403
          ? '该账户已被冻结，无法继续交易。'
          : '登录状态已过期，请重新登录。',
      );
      setAuthMode('login');
      setAuthOpen(true);
    };
    window.addEventListener(UNAUTHORIZED_EVENT, handleUnauthorized);
    return () => window.removeEventListener(UNAUTHORIZED_EVENT, handleUnauthorized);
  }, []);

  const login = useCallback(async (credentials) => {
    const response = await loginAccount(credentials);
    const nextSession = responseSession(response);
    saveStoredSession(nextSession);
    setSession(nextSession);
    setAuthNotice('');
    setAuthOpen(false);
    return nextSession;
  }, []);

  const register = useCallback(
    async ({ username, email, password }) => {
      await registerAccount({ username, email, password });
      return login({ username, password });
    },
    [login],
  );

  const logout = useCallback(() => {
    clearStoredSession();
    setSession(null);
    setAuthNotice('');
  }, []);

  const openAuth = useCallback((mode = 'login') => {
    setAuthMode(mode);
    setAuthOpen(true);
  }, []);

  const closeAuth = useCallback(() => {
    setAuthOpen(false);
    setAuthNotice('');
  }, []);

  const value = useMemo(
    () => ({
      session,
      user: session?.user || null,
      permissions: session?.permissions || [],
      isAuthenticated: Boolean(session),
      hydrating,
      authOpen,
      authMode,
      authNotice,
      login,
      register,
      logout,
      openAuth,
      closeAuth,
      clearAuthNotice: () => setAuthNotice(''),
    }),
    [
      session,
      hydrating,
      authOpen,
      authMode,
      authNotice,
      login,
      register,
      logout,
      openAuth,
      closeAuth,
    ],
  );

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

export function useAuth() {
  const value = useContext(AuthContext);
  if (!value) {
    throw new Error('useAuth must be used inside AuthProvider');
  }
  return value;
}

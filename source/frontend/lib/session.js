const SESSION_KEY = 'crypto-exchange.session.v1';

let memorySession = null;

function validSession(value) {
  return Boolean(
    value &&
      typeof value === 'object' &&
      typeof value.accessToken === 'string' &&
      value.accessToken &&
      value.user &&
      Number(value.user.id) > 0,
  );
}

export function loadSession() {
  if (memorySession) {
    return memorySession;
  }
  if (typeof window === 'undefined') {
    return null;
  }

  try {
    const parsed = JSON.parse(window.localStorage.getItem(SESSION_KEY) || 'null');
    if (!validSession(parsed)) {
      window.localStorage.removeItem(SESSION_KEY);
      return null;
    }
    memorySession = parsed;
    return parsed;
  } catch {
    window.localStorage.removeItem(SESSION_KEY);
    return null;
  }
}

export function saveSession(session) {
  if (!validSession(session)) {
    throw new Error('无效的登录会话');
  }
  memorySession = session;
  if (typeof window !== 'undefined') {
    window.localStorage.setItem(SESSION_KEY, JSON.stringify(session));
  }
}

export function clearSession() {
  memorySession = null;
  if (typeof window !== 'undefined') {
    window.localStorage.removeItem(SESSION_KEY);
  }
}

export function getAccessToken() {
  return loadSession()?.accessToken || '';
}

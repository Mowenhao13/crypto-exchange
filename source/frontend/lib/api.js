import axios from 'axios';
import { getAccessToken } from './session';

export const EXCHANGE_URL =
  process.env.NEXT_PUBLIC_EXCHANGE_URL || '/exchange-api';

export const UNAUTHORIZED_EVENT = 'exchange:unauthorized';

const errorMessages = {
  'invalid username or password': '用户名或密码错误',
  'user account is frozen': '账户已被冻结',
  'username already exists': '用户名已存在',
  'email already exists': '邮箱已注册',
  'invalid username': '用户名格式不正确',
  'invalid email': '邮箱格式不正确',
  'invalid password': '密码长度必须为 8 到 72 个字符',
  'invalid request body': '请求格式不正确',
  unauthorized: '请先登录',
  'permission denied': '当前账户没有此操作权限',
};

function isHtmlPayload(data) {
  return typeof data === 'string' && /^\s*<!doctype html/i.test(data);
}

function isHtmlResponse(response) {
  const contentType = String(response?.headers?.['content-type'] || '').toLowerCase();
  return contentType.includes('text/html') || isHtmlPayload(response?.data);
}

function wrongApiEndpointError() {
  return new Error(
    `交易所 API 地址 ${EXCHANGE_URL} 返回了 HTML 页面，而不是 JSON。请确认该端口运行的是本项目 Go 后端，并检查端口是否被其他服务占用。`,
  );
}

function invalidApiShapeError(resource) {
  return new Error(
    `交易所 API 返回的 ${resource} 格式不匹配。请确认 ${EXCHANGE_URL} 指向本项目的 Go 后端。`,
  );
}

function normalizedApiError(error) {
  if (isHtmlResponse(error.response)) {
    return wrongApiEndpointError();
  }

  const data = error.response?.data;
  const message =
    data && typeof data === 'object'
      ? data.message || data.error || data.Error || data.msg
      : '';
  const rawMessage = message || error.message || '';
  const normalized = new Error(errorMessages[rawMessage] || rawMessage || '请求失败');
  normalized.status = error.response?.status;
  normalized.code = rawMessage;
  normalized.data = data;
  return normalized;
}

const api = axios.create({
  baseURL: EXCHANGE_URL,
  timeout: 8000,
  headers: { 'Content-Type': 'application/json' },
});

api.interceptors.request.use((config) => {
  const accessToken = getAccessToken();
  if (accessToken) {
    config.headers.Authorization = `Bearer ${accessToken}`;
  }
  return config;
});

api.interceptors.response.use(
  (response) => {
    if (isHtmlResponse(response)) {
      throw wrongApiEndpointError();
    }
    if (response.status !== 204 && (response.data === null || typeof response.data !== 'object')) {
      throw new Error(`交易所 API 地址 ${EXCHANGE_URL} 返回了非 JSON 响应。`);
    }
    return response;
  },
  (error) => {
    const normalized = normalizedApiError(error);
    const requestURL = String(error.config?.url || '');
    const frozen = normalized.status === 403 && /frozen/i.test(normalized.code);
    if (
      typeof window !== 'undefined' &&
      (normalized.status === 401 || frozen) &&
      !requestURL.endsWith('/auth/login')
    ) {
      window.dispatchEvent(
        new CustomEvent(UNAUTHORIZED_EVENT, {
          detail: { status: normalized.status, message: normalized.message },
        }),
      );
    }
    return Promise.reject(normalized);
  },
);

export async function loginAccount({ username, password }) {
  const { data } = await api.post('/auth/login', { username, password });
  if (!data?.accessToken || !data?.user?.id) {
    throw invalidApiShapeError('登录结果');
  }
  return data;
}

export async function registerAccount({ username, email, password }) {
  const { data } = await api.post('/users', { username, email, password });
  if (!data?.id) {
    throw invalidApiShapeError('注册结果');
  }
  return data;
}

export async function fetchCurrentUser(userID) {
  const { data } = await api.get(`/users/${userID}`);
  if (!data?.id) {
    throw invalidApiShapeError('用户信息');
  }
  return data;
}

export async function fetchUserAccounts(userID) {
  const { data } = await api.get(`/users/${userID}/accounts`);
  if (!Array.isArray(data)) {
    throw invalidApiShapeError('账户余额');
  }
  return data;
}

export async function fetchBook(market = 'ETH') {
  const { data } = await api.get(`/book/${market}`);
  if (!Array.isArray(data.Asks) || !Array.isArray(data.Bids)) {
    throw invalidApiShapeError('订单簿');
  }
  return data;
}

export async function fetchTrades(market = 'ETH') {
  const { data } = await api.get(`/trades/${market}`);
  if (!Array.isArray(data)) {
    throw invalidApiShapeError('成交记录');
  }
  return data;
}

export async function fetchUserOrders(userID) {
  const { data } = await api.get(`/order/${userID}`);
  if (!Array.isArray(data.Asks) || !Array.isArray(data.Bids)) {
    throw invalidApiShapeError('用户订单');
  }
  return data;
}

export async function placeOrder({ type, bid, size, price = 0, market = 'ETH' }) {
  const { data } = await api.post('/order', {
    Type: type,
    Bid: Boolean(bid),
    Size: String(size),
    Price: type === 'LIMIT' ? String(price) : '',
    Market: market,
  });
  if (data.OrderID === undefined || data.OrderID === null) {
    throw invalidApiShapeError('下单结果');
  }
  return data;
}

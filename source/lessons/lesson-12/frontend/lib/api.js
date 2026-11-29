import axios from 'axios';

export const EXCHANGE_URL =
  process.env.NEXT_PUBLIC_EXCHANGE_URL || '/exchange-api';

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

const api = axios.create({
  baseURL: EXCHANGE_URL,
  timeout: 8000,
  headers: { 'Content-Type': 'application/json' },
});

api.interceptors.response.use(
  (response) => {
    if (isHtmlResponse(response)) {
      throw wrongApiEndpointError();
    }
    if (response.data === null || typeof response.data !== 'object') {
      throw new Error(`交易所 API 地址 ${EXCHANGE_URL} 返回了非 JSON 响应。`);
    }
    return response;
  },
  (error) => {
    if (isHtmlResponse(error.response)) {
      return Promise.reject(wrongApiEndpointError());
    }

    const data = error.response?.data;
    const apiMessage =
      data && typeof data === 'object'
        ? data.message || data.error || data.Error || data.msg
        : '';

    return Promise.reject(new Error(apiMessage || error.message));
  },
);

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

export async function placeOrder({
  userID,
  type,
  bid,
  size,
  price = 0,
  market = 'ETH',
}) {
  const { data } = await api.post('/order', {
    UserID: Number(userID),
    Type: type,
    Bid: Boolean(bid),
    Size: Number(size),
    Price: Number(price),
    Market: market,
  });
  if (data.OrderID === undefined || data.OrderID === null) {
    throw invalidApiShapeError('下单结果');
  }
  return data;
}

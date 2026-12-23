import http from 'k6/http';
import { check } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const GATEWAY_URL = __ENV.GATEWAY_URL || 'http://gateway.crypto-exchange.svc.cluster.local:13002';
const MARKET = __ENV.MARKET || 'BTC-USDT';
const AUTH_TOKEN = __ENV.AUTH_TOKEN || '';
const MAKER_RATE = parseInt(__ENV.MAKER_RATE || '200', 10);
const TAKER_RATE = parseInt(__ENV.TAKER_RATE || '50', 10);
const DURATION = __ENV.DURATION || '2m';

const orderPlaceDuration = new Trend('exchange_order_place_duration_ms', true);
const orderCancelDuration = new Trend('exchange_order_cancel_duration_ms', true);
const orderErrors = new Counter('exchange_order_errors_total');

export const options = {
  scenarios: {
    maker_flow: {
      executor: 'constant-arrival-rate',
      rate: MAKER_RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 32,
      maxVUs: 256,
      exec: 'makerFlow',
    },
    taker_flow: {
      executor: 'constant-arrival-rate',
      rate: TAKER_RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 16,
      maxVUs: 128,
      exec: 'takerFlow',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.05'],
    http_req_duration: ['p(99)<500'],
  },
};

function buildHeaders() {
  const headers = { 'Content-Type': 'application/json' };
  if (AUTH_TOKEN) {
    headers['Authorization'] = `Bearer ${AUTH_TOKEN}`;
  }
  return headers;
}

export function makerFlow() {
  const headers = buildHeaders();
  const isBid = Math.random() < 0.5;
  const midPrice = 50000;
  const offset = Math.floor(Math.random() * 50) + 1;
  const price = isBid ? midPrice - offset : midPrice + offset;

  const payload = JSON.stringify({
    market: MARKET,
    type: 'limit',
    bid: isBid,
    price: price,
    size: 1,
  });

  const placeRes = http.post(`${GATEWAY_URL}/order`, payload, {
    headers,
    tags: { role: 'maker', op: 'place' },
  });
  orderPlaceDuration.add(placeRes.timings.duration);

  const ok = check(placeRes, {
    'maker place status 2xx': (r) => r.status >= 200 && r.status < 300,
  });
  if (!ok) {
    orderErrors.add(1, { role: 'maker', op: 'place' });
    return;
  }

  // 80% cancel rate to simulate realistic market-maker churn
  if (Math.random() < 0.8) {
    let orderId = '';
    try {
      const body = placeRes.json();
      orderId = body && (body.id || body.order_id || body.orderId || '');
    } catch (_) {
      orderId = '';
    }
    if (orderId) {
      const cancelRes = http.del(`${GATEWAY_URL}/order/${orderId}?market=${MARKET}`, null, {
        headers,
        tags: { role: 'maker', op: 'cancel' },
      });
      orderCancelDuration.add(cancelRes.timings.duration);
      if (cancelRes.status < 200 || cancelRes.status >= 300) {
        orderErrors.add(1, { role: 'maker', op: 'cancel' });
      }
    }
  }
}

export function takerFlow() {
  const headers = buildHeaders();
  const isBid = Math.random() < 0.5;
  const price = isBid ? 50100 : 49900;

  const payload = JSON.stringify({
    market: MARKET,
    type: 'limit',
    bid: isBid,
    price: price,
    size: 1,
  });

  const res = http.post(`${GATEWAY_URL}/order`, payload, {
    headers,
    tags: { role: 'taker', op: 'place' },
  });
  orderPlaceDuration.add(res.timings.duration);

  const ok = check(res, {
    'taker place status 2xx': (r) => r.status >= 200 && r.status < 300,
  });
  if (!ok) {
    orderErrors.add(1, { role: 'taker', op: 'place' });
  }
}

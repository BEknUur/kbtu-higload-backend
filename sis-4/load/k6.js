import http from 'k6/http';
import grpc from 'k6/net/grpc';
import { Counter, Rate } from 'k6/metrics';

const PROTO = __ENV.PROTO || 'rest';
const API = `${__ENV.URL || 'http://localhost:8080'}/api/v1`;
const GRPC = __ENV.GRPC || 'localhost:30051';
const SCALE = Number(__ENV.SCALE || 1); 
const PRODUCTS = 1_000_000;
const HOT = 2_000; 

const STEPS = [
    ['r0200', 200, 60],
    ['r0500', 500, 90],
    ['r1000', 1000, 120],
    ['r1500', 1500, 120],
    ['r2000', 2000, 120],
    ['r0100', 100, 120],
];

const scenarios = {};
let start = 0;
for (const [name, rate, full] of STEPS) {
    const seconds = Math.max(5, Math.round(full * SCALE));
    scenarios[name] = {
        executor: 'constant-arrival-rate', exec: 'read', rate, timeUnit: '1s',
        duration: `${seconds}s`, startTime: `${start}s`, preAllocatedVUs: 100, maxVUs: 1500,
    };
    start += seconds;
}
scenarios.writes = {
    executor: 'constant-arrival-rate', exec: 'write', rate: 20, timeUnit: '1s',
    duration: `${start}s`, preAllocatedVUs: 20, maxVUs: 200,
};

const DURATION = PROTO === 'grpc' ? 'grpc_req_duration' : 'http_req_duration';
const failed = new Rate('req_failed');          
const unavailable = new Counter('unavailable'); 

const thresholds = { req_failed: ['rate<0.01'] };
for (const [name] of STEPS) {
    thresholds[`${DURATION}{scenario:${name}}`] = ['p(99)<80'];
    thresholds[`req_failed{scenario:${name}}`] = ['rate<0.01'];
}
for (const name of ['card', 'list', 'filter', 'write']) {
    thresholds[`${DURATION}{name:${name}}`] = ['p(99)<80'];
    thresholds[`req_failed{name:${name}}`] = ['rate<0.01'];
}
thresholds.unavailable = ['count>=0'];

export const options = {
    scenarios,
    thresholds,
    summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max', 'count'],
};

const randInt = (n) => Math.floor(Math.random() * n);
const productId = () => (Math.random() < 0.9 ? 1 + randInt(HOT) : 1 + randInt(PRODUCTS));
const category = () => 11 + Math.floor(90 * Math.random() ** 2); // skewed: big and small categories

http.setResponseCallback(http.expectedStatuses(200, 201, 412));

function restCall(res, name) {
    failed.add(res.status === 0 || res.status >= 500, { name });
    if (res.status === 503) unavailable.add(1, { name });
    return res;
}

const rest = {
    card: (id) => {
        const res = restCall(http.get(`${API}/products/${id}`, { tags: { name: 'card' } }), 'card');
        return res.status === 200 ? res.json('version') : null;
    },
    list: (cat, cursor) => restCall(http.get(`${API}/products?category_id=${cat}&cursor=${cursor}&limit=20`,
        { tags: { name: 'list' } }), 'list'),
    filter: (cat, price) => restCall(http.get(
        `${API}/products?category_id=${cat}&price_min=${price}&price_max=${price + 10}&limit=20`,
        { tags: { name: 'filter' } }), 'filter'),
    update: (id, version, price, key) => restCall(http.patch(`${API}/admin/products/${id}`, JSON.stringify({ price }), {
        headers: { 'Content-Type': 'application/json', 'Idempotency-Key': key, 'If-Match': String(version) },
        tags: { name: 'write' },
    }), 'write'),
};

const client = new grpc.Client();
if (PROTO === 'grpc') client.load(['../proto'], 'catalog.proto');
const SERVICE = 'catalog.v1.ProductService';
const FAILED = new Set([grpc.StatusUnavailable, grpc.StatusDeadlineExceeded, grpc.StatusInternal, grpc.StatusUnknown]);
let connected = false;

function grpcCall(method, request, name, params = {}) {
    if (!connected) {
        client.connect(GRPC, { plaintext: true });
        connected = true;
    }
    const res = client.invoke(`${SERVICE}/${method}`, request, { ...params, tags: { name } });
    failed.add(FAILED.has(res.status), { name });
    if (res.status === grpc.StatusUnavailable) unavailable.add(1, { name });
    return res;
}

const rpc = {
    card: (id) => {
        const res = grpcCall('GetProduct', { id }, 'card');
        return res.status === grpc.StatusOK ? res.message.version : null;
    },
    list: (cat, cursor) => grpcCall('ListProducts', { category_id: cat, cursor, limit: 20 }, 'list'),
    filter: (cat, price) => grpcCall('ListProducts',
        { category_id: cat, price_min: String(price), price_max: String(price + 10), limit: 20 }, 'filter'),
    update: (id, version, price, key) => grpcCall('UpdateProduct',
        { id, expected_version: version, update_mask: 'price', price },
        'write', { metadata: { 'idempotency-key': key } }),
};

const api = PROTO === 'grpc' ? rpc : rest;

export function read() {
    const dice = Math.random();
    if (dice < 0.60) api.card(productId());
    else if (dice < 0.85) api.list(category(), randInt(PRODUCTS));
    else api.filter(category(), 1 + randInt(990));
}

export function write() {
    const id = 1 + randInt(HOT);
    const version = api.card(id);
    if (version === null) return;
    api.update(id, version, (1 + Math.random() * 999).toFixed(2), `load-${__VU}-${__ITER}-${Date.now()}`);
}

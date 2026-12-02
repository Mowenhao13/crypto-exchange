# Exchange frontend — Lesson 12 reference implementation

这是根据第 12 课（MetaMask + Next.js）讲解内容整理的**可运行参考实现**。原课程仓库只提交了 Go 后端，前端代码没有进入 `anthdm/crypto-exchange`，因此这里不是逐字复刻，而是按视频中出现的结构（Next.js、Tailwind、ethers、MetaMask）补齐。

## Run

```bash
# terminal 1: Ganache
ganache --wallet.deterministic --chain.chainId 1337

# terminal 2: Go exchange
cd ../backend-final
export AUTH_SIGNING_KEY="$(openssl rand -hex 32)"
make run

# terminal 3: frontend
npm install
npm run dev
```

Open http://localhost:3001.

The browser calls `/exchange-api/*`, and Next.js proxies those requests to
`http://127.0.0.1:3002`. When accessing the frontend from another machine,
forward only port `3001`; the exchange API port does not need to be public.

Before placing an order, verify the internal Go exchange API:

```bash
curl -i http://127.0.0.1:3002/book/ETH
```

The response must be JSON. If the Next.js rewrite target changes, set
`EXCHANGE_INTERNAL_URL` when starting the frontend.

Use the **登录** button in the header to sign in or create an account. The
frontend stores the returned JWT in local storage, verifies the restored session
against `/users/:id`, and automatically attaches
`Authorization: Bearer <token>` to private API requests.

MetaMask network:

- RPC: `http://127.0.0.1:8545`
- Chain ID: `1337`
- Currency: ETH

## Important limitations

- The browser stores the JWT in local storage. This is acceptable for the local
  teaching build but should be replaced with a hardened cookie/session design
  before exposure to untrusted networks.
- API key management is implemented in the backend but has no dedicated UI yet.
- The backend does not authenticate MetaMask signatures; wallet connection and
  exchange login are separate concerns.
- Do not use real funds or a public chain.
- The backend's settlement amount is treated as wei in the original code; the demo avoids showing exact token accounting.
- This UI is for learning the full-stack request path, not production trading.

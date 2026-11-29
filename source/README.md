# Go Exchange Field Notes — source bundle

## Directories

- `backend-final/`: Anthony GG 官方 `anthdm/crypto-exchange` 最终提交副本（不含 .git）。
- `frontend/`: 第 12 课 Next.js + Tailwind + ethers v5 参考实现。
- `lessons/`: 每节课页面引用的源码文件与版本说明。

## Backend

```bash
go test ./...
go run .
```

需要本地 Ganache: `ganache --wallet.deterministic --chain.chainId 1337`。

交易所 API 默认监听 `:3002`。如需改端口，请同时设置后端的
`EXCHANGE_ADDR`、内置客户端的 `EXCHANGE_URL` 和前端启动时的
`NEXT_PUBLIC_EXCHANGE_URL`。

## Frontend

```bash
cd frontend
npm install
npm run dev
```

前端浏览器请求 `/exchange-api/*`，由 Next.js 代理到容器内的
`http://127.0.0.1:3002`。远程访问时只需要转发前端 `3001` 端口。

仅用于本地教学。不要使用真实私钥或真实资产。

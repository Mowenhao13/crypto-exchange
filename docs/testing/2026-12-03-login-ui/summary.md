# Login UI Integration Test Summary

## Scope

- Login and registration modal integrated with the Go `/auth/login` and
  `/users` APIs.
- JWT persisted in local storage and attached to private Axios requests.
- Existing session restored on refresh and checked against `/users/:id`.
- Navigation user state, logout, and disabled trading state before login.
- Chinese mapping for common backend authentication errors.
- Frozen-user `403` clears the local session and opens the login dialog with an
  explicit frozen-state notice.
- Login form removed the client-supplied `UserID`; the backend principal is now
  the only order owner.

## Environment

See `environment.log`.

- Next.js 13.5.11, React 18, Node 22.
- Chromium via Playwright.
- Desktop viewport: 1440x1000.
- Mobile viewport: 390x844.
- Browser tests used a local mock API matching the implemented backend response
  contract; backend auth behavior is covered by the Go test suite.

## Automated Browser Checks

Command output: `playwright.log`.

- Desktop login modal renders.
- Login and registration tabs render correctly.
- Login success updates navigation and enables order entry.
- Refreshing the page restores and verifies the JWT session.
- Logout clears the session and returns to the unauthenticated order state.
- Invalid credentials show the localized error `用户名或密码错误`.
- Registration submits and automatically logs in.
- A simulated frozen-user order response opens the login dialog with
  `该账户已被冻结，无法继续交易。`.
- Mobile login dialog bounds: x=16, y=223, width=358, height=398.
- Mobile registration dialog bounds: x=16, y=135, width=358, height=574.
- No page errors or unexpected browser console errors.

## Production Build

Command:

```sh
npm run build
```

Result: PASS. Next.js compiled, linted, type-checked, and generated all static
pages. First-load JavaScript for `/` is 197 kB. Log: `frontend-build.log`.

## Screenshots

- `desktop-login.png`
- `desktop-register.png`
- `desktop-login-error.png`
- `desktop-authenticated.png`
- `desktop-frozen-blocked.png`
- `mobile-login.png`
- `mobile-register.png`

## Dependency Audit

`npm audit --omit=dev` reports 17 vulnerabilities: 1 critical, 2 high,
2 moderate, and 12 low. The critical finding is the existing Next.js 13 release
line. The suggested fixes require breaking upgrades to Next.js 16 and ethers 6,
so they are not applied in this login-focused change. Full output:
`npm-audit.log`.

## Residual Risks

- JWTs are stored in local storage, which is acceptable for this local teaching
  app but should be replaced by hardened cookie/session handling before public
  deployment.
- API key management still has no dedicated frontend.
- MetaMask wallet connection and exchange login remain separate identities.
- The existing Next.js/ethers dependency vulnerabilities require a separate
  framework upgrade task.

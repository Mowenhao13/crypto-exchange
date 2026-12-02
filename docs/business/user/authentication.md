# Authentication and authorization

## Goals

The gateway owns authentication and coarse-grained authorization. The matching
core continues to receive only immutable commands containing a trusted
`user_id`; it does not query users, API keys, or databases.

This first implementation provides:

- Password login with a signed JWT session.
- API key issuance, listing, and revocation.
- Per-route permission scopes for HTTP sessions and API keys.
- A live user-status check on every authenticated request.
- Ownership checks based on the authenticated principal rather than request
  input.

## Trust boundaries

```text
client
  -> HTTPS
  -> gateway authentication
  -> gateway authorization
  -> user/account checks
  -> sequencer command with trusted user_id
  -> matching core
```

The gateway is the only HTTP layer allowed to interpret credentials. Handlers
must not accept `UserID` from a request as proof of identity. They may compare a
presented ID with the authenticated principal for compatibility, but the
principal always wins.

## Login sessions

`POST /auth/login` calls the user service's bcrypt password verification. A
successful login receives an HS256 JWT containing:

- `uid`: authenticated user ID.
- `permissions`: session permission set.
- `iss`: configured issuer.
- `iat`, `exp`: issue and expiry timestamps.

The JWT signing key comes from `AUTH_SIGNING_KEY` and must be at least 32
characters. Tokens expire after 15 minutes by default. Changing a user's status
or permissions does not rely on token expiry because every request reloads the
user's current status.

This iteration does not implement refresh tokens, logout revocation, key
rotation, Redis token caches, or a token-version column. Those belong to the
distributed deployment phase.

## API keys

API keys use the form:

```text
cxk_<random-id>.<random-secret>
```

The server stores:

- Public key ID used for lookup.
- API key name and owner.
- SHA-256 digest of the random secret.
- Explicit permission list.
- Creation and revocation timestamps.

The plaintext secret is returned only by `POST /api-keys`. Listing keys never
returns the secret or digest. Revocation is idempotent from the owner's point of
view and becomes effective on the next authenticated request.

API keys cannot receive `api-key:manage`; creating and revoking keys requires a
logged-in JWT session. This prevents a leaked trading key from minting more
credentials.

## Permissions

| Permission | Protected capability |
| --- | --- |
| `account:read` | Read the current user's profile and balances |
| `account:deposit` | Deposit demo funds into the current user's account |
| `account:withdraw` | Initiate withdrawals from the current user's account |
| `order:read` | Read the current user's open orders |
| `order:write` | Place and cancel orders |
| `api-key:manage` | Create, list, and revoke API keys; session-only |

Permissions are checked at the HTTP route boundary. A valid credential without
the required permission receives `403`, while a missing, malformed, expired, or
revoked credential receives `401`.

## Frozen-user interception

Authentication performs this sequence:

1. Verify the JWT signature or API key secret.
2. Extract the user ID.
3. Load the current user from the user service.
4. Reject the request with `403` unless the status is `ACTIVE`.
5. Attach the authenticated principal to the request context.

This means a token or API key issued before a freeze cannot continue trading.
No per-request API-key write occurs; avoiding a `last_used_at` database update
keeps the authentication fast path from adding write load.

## HTTP surface

Public:

- `POST /users`
- `POST /auth/login`
- Market data routes such as `/book/*` and `/trades/*`

Session-only:

- `POST /api-keys`
- `GET /api-keys`
- `DELETE /api-keys/:keyID`

Session or API key:

- User and balance routes, guarded by account permissions.
- Order routes, guarded by order permissions.

## Operational notes

- Use HTTPS before sending JWTs or API keys outside localhost.
- Do not log authorization headers or raw API key secrets.
- API keys currently authenticate as bearer secrets. HMAC request signing,
  nonce replay protection, IP allowlists, and per-key rate limits are the next
  gateway security increments.
- A distributed deployment should replace the signing key configuration with a
  secret manager and add key rotation plus revocation epochs.

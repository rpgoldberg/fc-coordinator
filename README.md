# fc-coordinator

The backend fc-mobile talks to: OIDC + DPoP edge, entitlements, collections and
sync, on Postgres only. It replaces fc-backend for the mobile client rather than
extending it — there is no password, no TOTP and no WebAuthn here, because
identity belongs to Authentik.

This repository holds **slice 1a** (the skeleton: Fastify 5, `GET /healthz`, the
fc-shared telemetry baseline, the Postgres pool, migrations 0001-0002) and
**slice 1b-ent**: the ported U6 entitlement module, the spine read client, and
the `coordinator.v1` Compare pass-through served as Connect-Web. OIDC and DPoP
arrive on their own branch and plug into the identity seam described below.

## Requirements

- Node **>= 24.15.0** (inherited from the `@figurecollecting/fc-shared` BOM)
- Docker, for the migration test's Testcontainers Postgres
- A GitHub token with `read:packages` to install the private fc-shared package

## Install

```
NODE_AUTH_TOKEN=<read:packages PAT> npm ci
```

`.npmrc` maps the `@figurecollecting` scope to GitHub Packages and reads the
token from `NODE_AUTH_TOKEN`. It contains a placeholder, never a real token.

## Run

```
npm run dev      # tsx watch
npm run build    # tsc -> dist/ (ESM)
npm start        # node dist/server.js
```

| Variable | Default | Meaning |
|---|---|---|
| `COORDINATOR_PORT` | `5052` | listen port |
| `COORDINATOR_HOST` | `0.0.0.0` | listen address |
| `COORDINATOR_ROUTE_PREFIX` | `/api` | every route except `/healthz` is served under this. Set it to the empty string to serve at the root. **The edge must not rewrite it** — see below |
| `LOG_LEVEL` | `info` | trace / debug / info / warn / error / fatal / silent, in any case. Any other value logs at `info` and says so once at boot (a `log.level_fallback` warn line) |
| `SERVICE_VERSION` | `unknown` | the commit the image was built from, stamped by the image build (CI passes `github.sha`); reported as `version` on every log line and `service.version` on every span |
| `DATABASE_URL` | unset | full DSN; when unset the discrete `PG*` variables are used |
| `PGHOST` `PGPORT` `PGUSER` `PGPASSWORD` `PGDATABASE` | libpq defaults | discrete connection settings |
| `PG_POOL_MAX` | `10` | connections in all: one is `/healthz`'s own, the rest are the pool |
| `PGSSLMODE` | unset | `disable` \| `require` \| `verify-full`; production uses `verify-full` |
| `PGSSLROOTCERT` | unset | path to the CA PEM for `verify-full` (contents are read, not the path) |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | unset | the collector's **OTLP gRPC** endpoint (`http://<host>:4317`); falls back to `OTEL_EXPORTER_OTLP_ENDPOINT`. Unset means nothing is exported; spans still record, so log lines keep their `trace_id`. An HTTP collector (`:4318`) is not supported |
| `OTEL_PROPAGATION_ALLOWLIST` | `*.svc.cluster.local,*.svc,localhost` | hosts an outbound `traceparent` may be sent to; any other host gets none |
| `SPINE_READ_URL` | unset | ingest-server's **gRPC h2c** read listener, `READ_H2C_PORT` (e.g. `http://ingest-server.<ns>.svc.cluster.local:50062`); **unset means Compare and GetProducts answer `UNAVAILABLE`** and no transport is built. The HTTP/1.1 port `:50052` no longer works with this client |
| `SPINE_READ_TIMEOUT_MS` | `10000` | per-call deadline on the mesh hop |
| `IMPORT_OCC_ID_KEY` | unset | the MFC import's occ-id key, 64 hex digits (32 bytes), held by the coordinator alone (import.proto OCCURRENCE IDS). **Unset means ImportMfcExport answers `UNAVAILABLE`**; any other value stops the process at boot without echoing it |
| `MEDIA_PUBLIC_BASE_URL` | unset | public base of the derivative image path. **Unset means `GetProductImages` returns nothing** and asks no one; set, it must be `https` with no credentials and no `?` or `#`, in canonical URL form exactly as a URL parser writes it (e.g. lower-case host, no default port, no surrounding whitespace, no dot segments), with no encoded slash or backslash (`%2F`, `%5C`), or the process refuses to start without echoing the value. Trailing slashes are trimmed, as the spine trims its copy |
| `MEDIA_IMAGE_TIERS` | off | `on` sends image tiers and mask tiers from `GetProductImages`. Unset, empty, whitespace-only or `off` sends none; images and masks are sent as before. Any other value stops the process at boot. Off until fc-mobile reads tiers: on makes an image list about 60 to 105 % bigger uncompressed and 130 to 235 % bigger gzipped (measured with 3 to 5 rungs per image, the 128 px rung included) |
| `OPENFGA_GRPC_URL` `OPENFGA_STORE_ID` | unset | the entitlement Check, which is **gRPC over h2c on port 8081** (e.g. `http://openfga-mc-fc-ha.authz.svc.cluster.local:8081`); **unset means every Check denies** |
| `OPENFGA_API_URL` | must be unset | the retired HTTP endpoint. **Setting it stops the process at boot**, naming the rename — there is no HTTP path left, so a manifest that still carries it would otherwise redact every read while looking configured |
| `OPENFGA_MODEL_ID` `OPENFGA_APP_OBJECT` `OPENFGA_TIMEOUT_MS` | unset / `app:figurecollecting` / `2000` | optional Check settings. `OPENFGA_TIMEOUT_MS` becomes the gRPC call deadline. A `0` is refused and falls back: a deadline of zero has already expired when the call starts and would deny every read instantly |
| `OPENFGA_OIDC_TOKEN_ENDPOINT` `OPENFGA_OIDC_CLIENT_ID` `OPENFGA_OIDC_USERNAME` `OPENFGA_OIDC_PASSWORD` | unset | the minted credential. **Setting any one of them puts the process on the OIDC path**, and a partial set fails closed there rather than degrading to an unauthenticated Check |
| `OPENFGA_OIDC_CLIENT_SECRET` `OPENFGA_OIDC_SCOPE` `OPENFGA_OIDC_REFRESH_SKEW_SECONDS` `OPENFGA_OIDC_TIMEOUT_MS` | unset / `openid` / `120` / `5000` | optional provider settings |
| `OPENFGA_API_TOKEN` | unset | the preshared token, for local runs and break-glass. **Ignored when the OIDC path is configured**, with one warning saying so |
| `ENTITLEMENT_SIGNING_KEY_PEM` or `ENTITLEMENT_SIGNING_KEY_FILE` | unset | the Ed25519 PKCS#8 signing key; **unset means no assertion is ever sent** |
| `ENTITLEMENT_SIGNING_KID` | unset (derived from a key FILE's basename) | the JOSE `kid`; production mints under `ent-2026-09` or the spine silently redacts |
| `ENTITLEMENT_SIGNING_ISSUER` | the contract's `ENTITLEMENT_ISSUER` | the `iss` claim. **Do not set this until ingest-server's verifier has been taught the new value** — see below |
| `ENTITLEMENT_GRANT_CACHE_TTL_MS` `ENTITLEMENT_GRANT_ERROR_TTL_MS` `ENTITLEMENT_GRANT_CACHE_MAX` | `30000` / `5000` / `10000` | grant cache bounds; a value that is not a positive number falls back to the default |

### The route prefix, and why the edge must not rewrite it

Production serves this behind `https://figurecollecting.com/api`, and the
service serves that path **itself**. That is not a style choice.

The DPoP `htu` check compares `COORDINATOR_PUBLIC_ORIGIN` plus the path **this
process received**. A `stripPrefix` at the edge would leave every client signing
a proof for `/api/coordinator.v1.CompareService/Compare` while the server
compared it against `/coordinator.v1.CompareService/Compare`, and every request
would come back 401 naming nothing in particular. So the prefix is served
natively and the tunnel forwards the path unchanged.

`/healthz` is the one exception and stays at the root. Only kubelet and the
image HEALTHCHECK reach it, both in-cluster and both by literal path, and the
public tunnel routes the prefix and nothing else — so leaving it unprefixed is
what keeps the one unauthenticated route off the public surface. A request to
`${prefix}/healthz` matches no route and gets the same 401 as anything else.

`test/connect/prefix.test.ts` pins the failure mode directly: a caller whose
token, key, device and nonce are all valid, but whose proof names the stripped
path, is rejected.

### The OpenFGA wire

The Check is **gRPC**, `openfga.v1.OpenFGAService/Check` on port 8081 over
cleartext h2c, with mesh mTLS added by the Linkerd proxy. It is not a second
API: upstream declares `Check` with a `google.api.http` annotation mapping it to
`POST /stores/{store_id}/check`, so the REST endpoint this service used until
now was a grpc-gateway transcoding **of** this service. Moving to gRPC moves to
the primary definition. (Ross, 2026-09-17: "communications between all api
endpoints … is to be gRPC (with mTLS, whether homegrown, mesh, or both)".)

The wire types are **vendored and generated in-repo**: `proto/openfga/v1/openfga_service.proto`
is a slice of `buf.build/openfga/api` carrying the Check and nothing else, and
the generated TypeScript is committed inside `src/entitlements/gen/` so the
portable directory travels whole. Regenerate with `npm run proto:generate`
(`buf generate`, via the `@bufbuild/buf` and `@bufbuild/protoc-gen-es`
devDependencies); CI compiles the committed output and never runs the generator.

The alternative was the buf registry's npm packages (`@buf/openfga_api.*`),
which would put a second external registry in the install path of every CI run
and every image build and pin the artifact to a protobuf-es version chosen by
the registry rather than by this repo. Vendoring costs a drift risk instead, and
`test/entitlements/openfga-wire.test.ts` is what pays it. The **actual upstream
file** is vendored as `test/fixtures/upstream-openfga_service.proto`, byte for
byte, with its sha256 asserted — the first version of that suite carried a
hand-copied table of field numbers, which is the same class of artifact as the
slice it was checking, and two hand-copies agreeing proves only that one hand
made the same decision twice. The numbers are now **parsed** out of upstream and
compared with the generated descriptor; the reserved set is **derived** as
"upstream's fields minus the ones the slice carries" rather than listed. CI does
not fetch anything, because a suite that goes red when GitHub is slow is a suite
people learn to ignore; the hash is what makes the offline copy evidence.

That test is not theoretical — the proof-of-concept this work was built on
numbered `authorization_model_id` 5, which upstream gives to `bool trace`, and it
passed because both ends of it used the same wrong slice.

### The spine wire, and CatalogService

`SpineRead` (Compare, GetProducts, GetProductImages) is **gRPC over cleartext
h2c** to ingest-server's `READ_H2C_PORT` (:50062), with mesh mTLS added by the
Linkerd proxy (R4d; the shape R4a proved on prod). The client
(`src/spine/spineReadClient.ts`) uses `createGrpcTransport`, which has no
HTTP/1.1 mode, so moving to it is a flag day for this port: the
`SPINE_READ_URL` change to :50062 ships in the same deploy as this image.
`test/helpers/fakeSpineRead.ts` serves gRPC over h2c and nothing else, and
records the content type and HTTP version of every stream.

`coordinator.v1.CatalogService` (`src/connect/catalog.ts`):

- **GetProducts** rejects an empty batch, more than 200 refs, or a blank ref
  with `INVALID_ARGUMENT` before any spine call, mints the entitlement assertion
  as Compare does, and maps each spine record onto a `ProductCard` through
  `CARD_TEXT_ALLOWLIST`. Image URLs, originals and unknown keys cannot reach a
  card because nothing outside that table is read. Each field carries its
  claim's `as_of` as a canonical UTC instant, or an empty `as_of` when the value
  came from a materialized column. A term the spine could not label never
  shows as its bare uuid. `content_level` reads two keys: MFC's `contentLevel`
  and the `r18` adult flag gkloot and solaris record. It is absent only when
  the record's claims hold neither a `contentLevel` claim nor an `r18` claim
  other than exactly `false`. It is `unknown` for a level claim it cannot read,
  a level outside the contract's seven, an `attrs` that is not an object, and
  an `r18` claim other than `false` unless the level already says 18+
  (`explicit`, `controversial`, `nsfw`, `nsfw+`). No other key is read, so a
  store that records adult content under any other key reaches the card with no
  level. Pages pass through one to one.
- **GetProductImages** returns nothing while `MEDIA_PUBLIC_BASE_URL` is unset.
  When it is set, a row is kept only when its URL is exactly
  `<base>/<derivative sha-256>`, and only when no display restriction
  (`display_restriction`, contract 0.4.0 DISPLAY RESTRICTIONS) withholds it from
  the caller; a withheld primary is replaced by the first image shown. Dropped
  rows do not shorten a page: the coordinator reads on (at most 4 spine pages)
  and resumes mid-page from its own `c1.` token. Denials are logged at info.
  A row's mask (only when served at exactly `<base>/<mask sha-256>`), its
  grounding and its thumbhash and colour describe the image as the caller is
  shown it: a withheld mask is not sent, and the grounding and appearance are
  then the derivative's own (no grounding for an opaque one). The spine's
  `topMarginFrac` and opaque box are not sent until CONTRACT-1 adds the fields.
  An image's tiers (contract 0.8.0 `ImageTier`) go out with the image and its
  mask's tiers inside the mask, so whatever withholds either withholds its
  tiers. A tier is kept only when it is WebP, served at exactly
  `<base>/<tier sha-256>`, from 1 to 4,096 px on its long edge and not past the
  image's own long edge when the image's width and height are both known; a
  tier that fails is dropped alone. Each list is sorted by long edge, holds one
  tier per long edge and at most the 8 smallest. Tiers are sent only with
  `MEDIA_IMAGE_TIERS=on`; by default none are.
  List versions (contract 0.11.0, catalog.proto LIST VERSIONS): a head whose
  whole list is in one response carries a version, a hash of the list exactly
  as sent. With `known`, pages are cut only between heads, and a head whose
  version still matches is named in `unchanged_head_ids` instead of being
  sent. A call reads up to 16 spine pages within 5 s; if its first head is
  still open then, it reads on (200 rows a read, at most 64 reads) until that
  head ends. A head is split, with no version, only when it is over
  `page_size` or runs past that cap (about 12,800 rows), never for a head that
  fits `page_size`. Every page token resumes at the same row on an older
  replica. Such a call logs one line of counts, never a head id or a version.
- **SearchProducts** passes one page through to `SpineRead.SearchProducts`
  (WK-17) with the assertion minted as for GetProducts. The query goes as
  typed; an empty one, or one over 256 code points once NFKC-normalized and
  trimmed of Unicode White_Space, is `INVALID_ARGUMENT` before any spine call.
  `page_size` is capped at 50, a spine page over 50 hits is `INTERNAL`, and
  every hit maps through the card allowlist with an empty `requested_as`. A
  stale token (spine `ErrorInfo` `TOKEN_EXPIRED_OR_REBASED` in
  `figurecollecting.com`) is `INVALID_ARGUMENT` carrying that same pair: the
  client restarts from page one. catalog.proto 0.3.0 has no filter fields, so
  `manufacturer` and `release_ym` are never sent.

### OpenFGA's own status numbers

**OpenFGA does not speak canonical gRPC statuses**, and this is the single
sharpest edge on the hop. gRPC defines codes 0–16; OpenFGA writes its own
numbers into the `grpc-status` trailer, from `errors_ignore.proto`:

| | |
|---|---|
| `AuthErrorCode` | 1001 invalid_subject · 1002 invalid_audience · 1003 invalid_issuer · 1004 invalid_claims · 1005 invalid_bearer_token · 1010 bearer_token_missing · 1500 unauthenticated · 1600 forbidden |
| `ErrorCode` | 2000 validation_error · 2001 authorization_model_not_found · … |

Connect-ES refuses a status outside the canonical range and reports
`Code.Internal` with the message `invalid grpc-status: 1010`, handing the raw
trailer through as the error's metadata. So a client that keys its re-mint on
`Code.Unauthenticated` **never re-mints against the real service** — the stale
token that bought one re-mint and a successful Check under REST becomes a
permanent error-deny. `grants.ts` therefore reads the number back off the
metadata **before** mapping anything.

**The rule is the range, not a list of observed codes**, and the measurement is
what forced that. The same seven cases against the real binary, OIDC authn mode:

| case | v1.5.9 | v1.20.0 |
|---|---|---|
| valid token, granted tuple | `0`, allowed | `0`, allowed |
| no bearer | 1010 | 1010 |
| expired token (the rotation shape) | **1005** | **1004** |
| wrong audience | 1002 | 1004 |
| wrong issuer | 1003 | 1004 |
| malformed token | 1005 | 1004 |
| unknown model id | 2001 | 2001 |

The codes **moved between versions**. A fix enumerating the three anyone had
seen would have been right on one version and silently wrong on the other, and
on v1.5.9 the expired-token case — the whole reason the fix exists — emits 1005.
So the boundary is OpenFGA's own, taken from its HTTP transcoding, which is the
behaviour being carried across: every `AuthErrorCode` below `forbidden`
transcodes to 401 and `forbidden` transcodes to 403; the old client retried 401
and never retried 403. **1000–1599 buys one re-mint, 1600 buys none, and
everything else fails closed with the number recorded.**

**The failure text never reaches the log raw.** Connect puts `grpc-message`
verbatim into the error's message for a canonical code, so a service, proxy or
debug build that echoes the Authorization header back would land this process's
credential in the application log. The bearer just presented is removed **by
identity** (this module knows exactly what it sent, so there is no pattern to be
wrong about), a generic `Bearer …` rule catches a credential that is not ours,
and the whole thing is bounded at 200 characters — a 50 KB trailer is otherwise
a 50 KB log line, once per read.

### The OpenFGA credential

The Check presents a **minted** token, not a configured one. The authorization
service authenticates callers against an OIDC provider whose tokens live ten
minutes, so a static environment value is correct for ten minutes and then
denies forever — silently, because an `unauthenticated` is caught, counted as an
error and turned into a deny. Every read would come back redacted with nothing in the log
but a recurring "Check failed".

- `client_credentials` with a **username and password**, which looks wrong and
  is not: the provider models this caller as a service account whose app
  password is presented beside the public client id. Both values are
  url-encoded, so a password containing `&`, `=` or `+` survives the wire.
- **Refreshed ahead of expiry** at `expires_in - OPENFGA_OIDC_REFRESH_SKEW_SECONDS`,
  floored at half the lifetime so a short token cannot schedule its refresh in
  the past and re-mint on every call.
- **Single-flight**: a cold start under load mints once.
- **Fails closed**: a mint failure denies and the Check is never made. Falling
  through to an unauthenticated Check would produce the same redacted read and
  a 401 in the log, sending an operator to the wrong system.
- An **`unauthenticated` from OpenFGA** buys exactly one forced re-mint, then a
  deny. One, not a loop: a credential that is wrong rather than stale must not
  become a request storm against the provider. `permission_denied` buys none —
  that is a decision, and a fresh token cannot change it.
- Two boot lines, because they answer different questions. The credential line
  names which path is active and says `INCOMPLETE` with the missing variable
  when the provider is only half configured. The transport line names the wire:
  `[ENTITLEMENT] openfga: grpc h2c <host>:8081`.

### The entitlement audit line

One structured line per decision, at info level, on `app.log`:

```json
{"event":"entitlement.check","subject":"<uuid>","relation":"inventory_levels",
 "object":"app:figurecollecting","decision":"allow","source":"openfga",
 "latency_ms":7,"model_id":"01K…"}
```

`decision` is `allow` / `deny` / `error` / `unconfigured` / `bad_subject`, and
`source` is `openfga` / `cache` / `coalesced` / `none`. A cache hit is a
decision and says so, replaying the **original** outcome — a cached error-deny
reported as a plain deny reads like a revocation that never happened.

`grpc_code` carries the gRPC status the call ended on, lower-underscore as gRPC
names them (`ok`, `unauthenticated`, `permission_denied`, `unavailable`,
`deadline_exceeded`, `internal`). It is present whenever the call was
**attempted** and absent on the decisions that never reach the wire, and it
**replaces** `http_status` outright rather than sitting beside it. `reason` is
kept for the causes a status cannot express: `bad_body`, `token_mint_failed`,
`rest_url_configured`.

`openfga_code` carries OpenFGA's **own** error number when it sent one — see
the next section. It sits beside `grpc_code` rather than replacing it because
they answer different questions: `grpc_code` is what the transport concluded,
and therefore what the mesh, the proxy and any hop telemetry recorded (always
`internal` for these), while `openfga_code` is what the service actually said
and is the only one that can be looked up.

One distinction is genuinely lost and is better said than hidden: over HTTP a
refused connection had no status and a served error had one, so `transport` and
`http_error` could be told apart. gRPC gives a refused connection and a server
answering "I am unavailable" the same code, and no part of the protocol
separates them, so the record says `unavailable` and does not guess.

**Why it exists here and not in OpenFGA.** OpenFGA logs no authenticated
subject, and the multicluster gateway collapses every caller into one mesh
identity before the request arrives. The decision is per-caller; the record was
not. This is the only place it can be written.

**Why the subject is on it.** The estate's telemetry rule keeps `sub` off spans.
That rule and this line are both right, because they are about different sinks:
the line goes to the application log, behind the same boundary as the process,
and never onto a span. Without the subject the record answers nothing. A subject
that failed the uuid rule is recorded as `(invalid)` rather than verbatim — that
value came from the host and could be an email.

`src/entitlements` is a portable directory, so it cannot import this app's
logger; it exposes a sink and `registerConnect` installs `app.log.info` into it.
Unset, it falls back to the console rather than dropping the trail.

### Fail-closed on the Check

Any answer that is not an explicit `allowed: true` is a deny, and a failure is
an **error**-deny rather than a revocation.

Under HTTP this rule was inherited: the Check was `axios.post` with no
`validateStatus`, and axios's default rejects anything outside 2xx, which is
what turned a sidecar's fast 504 during a partition into a deny. gRPC has
nothing to inherit — a unary call either resolves with a message or throws a
`ConnectError` carrying a `Code` — so the rule is now written out in full, and
written as a **total** one: the only path that returns a grant is the one that
received `allowed === true`, and the catch enumerates no codes at all.
Enumerating them is how the class nobody thought of becomes the class that
fails open.

`test/entitlements/fail-closed.test.ts` pins it so it cannot pass for the wrong
reason: the fake grants every Check it is not told to refuse, so a mutation that
treated an unreachable OpenFGA as a pass turns the suite red — measured, seven
cases including one that minted a signed assertion for a service that was never
reached. Source assertions sit beside it, because behaviour alone cannot catch
the transport quietly coming back: `grants.ts` is asserted to contain no
`axios`, no `maxRedirects`, no `validateStatus`, and exactly one named gRPC code
(`Unauthenticated`, in the retry branch).

`test/entitlements/wire-surprise.test.ts` is the successor to the redirect
finding. gRPC has no redirects, so the specific trap is gone, but the reasoning
that found it was not about redirects — it was that the rule had been verified
against the failures someone thought to list. The question is re-asked on a raw
h2c socket: a middlebox answering 301/302/303/307/308 (denies, and the target
records no request), an ingress answering HTML or the old REST JSON with a 200
(`unknown`), and correct framing carrying bytes that are not a `CheckResponse`
(`internal`).

### Edge authentication (OIDC + DPoP)

Four variables are **required and have no default**. The process refuses to
start without them, which is deliberate: every plausible default is wrong in a
way that only shows up as an accepted token that should have been refused.

| Variable | Default | Meaning |
|---|---|---|
| `OIDC_ISSUER` | **required** | the exact Authentik issuer every access token must carry; or two, separated by a comma with no spaces, while the sign-in host is moving. Each must be `https` unless it is loopback. An empty, repeated or third value stops the start. The boot line lists them as `oidc_issuers` |
| `OIDC_AUDIENCE` | **required** | audience, pinned on every access token |
| `OIDC_JWKS_URI` | **required** | JWKS endpoint; must be `https` unless it is loopback |
| `COORDINATOR_PUBLIC_ORIGIN` | **required** | the origin every DPoP `htu` is compared against — never the `Host` header, which the caller controls |
| `OIDC_ALGORITHMS` | `RS256,ES256,PS256` | accepted access-token algorithms |
| `DPOP_ALGORITHMS` | `ES256,ES384,PS256,RS256` | accepted proof algorithms; symmetric and `none` are refused at startup |
| `DPOP_PROOF_MAX_AGE_SECONDS` | `30` | how old a proof's `iat` may be |
| `DPOP_CLOCK_SKEW_SECONDS` | `5` | how far into the future a proof's `iat` may be |
| `DPOP_NONCE_PERIOD_SECONDS` | `300` | nonce bucket rotation; the current and previous bucket are accepted |
| `DPOP_JTI_MAX_ENTRIES` | `100000` | hard cap on the in-memory replay window |
| `DPOP_REQUIRE_NONCE` | `true` | whether a proof must carry a nonce |
| `DEVICE_CACHE_TTL_SECONDS` | `5` | in-process cache of the device binding |

**Two issuers: image first, then the setting.** A version that knows only one
issuer reads a comma-separated pair as one string that matches no token, and
answers 401 to every member. Before rolling back to such a version, set
`OIDC_ISSUER` back to a single issuer. `OIDC_JWKS_URI` stays one URL: both
issuers are the same Authentik provider and share its keys.

**Going back to one issuer refuses every token of the other host.** Members
whose app still uses that host are signed out. To undo the move, point the app
back to the old host first, and keep both issuers until no installed app version
uses the new one. Someone whose only passkey was made on the new host cannot
sign in on the old one.

The `jti` replay window's TTL is **derived**, not configured: it is always
`DPOP_PROOF_MAX_AGE_SECONDS + DPOP_CLOCK_SKEW_SECONDS`. Letting an operator set
it independently invites a configuration where an evicted `jti` still names a
proof the `iat` check would accept.

**Routes.** `POST /auth/devices` enrols the key that signed the proof (first
sign-in) and is idempotent; `POST /auth/devices/:deviceId/revoke` sets
`revoked_at` and never deletes; `GET /auth/session` returns the verified
identity. Any other route opts in with `{ preHandler: app.dpopGuard }`, after
which `request.identity` carries `{ userId, deviceId, jkt }`.

**The `use_dpop_nonce` round trip.** Every guarded response carries a fresh
`DPoP-Nonce`, success or failure. A client with no nonce gets one `401` with
`WWW-Authenticate: DPoP error="use_dpop_nonce"` and retries the same request
once with the supplied nonce **and a fresh `jti`**. A client that refreshes the
nonce from every response never sees that 401 again, including across a bucket
roll. A coordinator restart invalidates every outstanding nonce by design — that
is what makes the empty replay cache after a restart unexploitable — so each
client pays exactly one extra round trip.

The port follows the estate scheme: the middle digit encodes the stage, so
test, dev and local-container are `5072`, `5092` and `5082`.

`OTEL_TRACES_EXPORTER` is **not read**. Tracing is fc-shared's `startTracing`
(`src/platform/telemetry.ts`), which builds a tracer provider directly and never
NodeSDK: under NodeSDK, `OTEL_TRACES_EXPORTER=none` registers a no-op provider
whose trace id is all zeroes, and every log line silently loses its `trace_id`.
With no collector endpoint only the span *processor* is a no-op, so trace ids
stay real and nothing leaves the pod.

### Log lines

One JSON object per line, in the estate's log shape (fc-shared `server/log`,
`src/platform/logger.ts`): `time level service version event msg`, then
`trace_id` and `span_id` when a span is active, then the line's own fields.
Field keys print in snake_case and every value is a scalar: an object or array
a caller logs is one JSON string on the line (`jq '.ages | fromjson'`).
Redaction is fc-shared's policy plus this service's DPoP key pattern;
`src/platform/redaction-keys.test.ts` lists the keys and proves each is masked.

An `error` or `fatal` line that carries an Error (a 500 is one) has `err`
(`type`, `message`) and `error_stack`: the stack's frames on one line, redacted
as any field is and cut at 1000 characters. The frames only: the stack's header
repeats the message, which is `err.message`.

Every response to a traced request carries a W3C `traceresponse` header,
`00-<trace_id>-<span_id>-<flags>`, naming the same trace its log lines carry
(the span id is the HTTP request span's; a Connect handler's lines carry the
Connect span's id), so a client can quote the trace id of a request that went
wrong. `/healthz` opens no span and carries none.

### Trace propagation (§A.5 rule 3) — complete

Rule 3 is done end to end, and it took both slice-1b branches to close it. Each
half was the other's "still open".

**Inbound HTTP** (`src/platform/http-trace.ts`). An `onRequest` hook opens a
`SERVER` span from the incoming `traceparent` and keeps it active for the whole
request, so every log line a handler emits carries `trace_id` and `span_id`,
joined to the caller's trace. Spans are named by route TEMPLATE, never by concrete
path, and `/healthz` opens no span at all — a liveness probe every second is
noise, not a trace.

**Connect** (`src/connect/interceptors.ts`). The server interceptor continues
the caller's trace into the RPC handler; the client interceptor opens a `CLIENT`
span and injects `traceparent` on the outbound SpineRead hop. Both are on by
default — `SpineReadClient` attaches the client one unless a caller replaces the
list, so the mesh hop cannot be left untraced by forgetting to wire it. The
header is injected only for a host on the propagation allowlist (in-cluster
names by default), so a trace id never goes to a host outside the cluster.

The result is one `traceparent` threading fc-mobile, this service and the spine,
with the coordinator visible in the middle as its own span rather than as a
transparent relay.

Spans record **outcome and counts only** — the rpc name and, on failure, the
Connect status code. Never a subject, never the assertion, never a proof, never
a nonce. `recordException` is deliberately not called: it would copy an upstream
error message onto the span, and a `ConnectError`'s message routinely carries
whatever the upstream said.

## Health

`GET /healthz` returns 200 when the database answers and 503 when it does not.

```json
{
  "status": "ok",
  "service": "fc-coordinator",
  "version": "0.1.0",
  "db": { "reachable": true, "latencyMs": 1.4, "target": "pg-coord-rw.fc:5432/fccoord" },
  "otel": { "registered": true, "exporter": "otlp" }
}
```

The body never carries a credential: the target is stripped of its userinfo, and
a database failure is reported as the driver's error **code**, never its message
(a `pg` connection error routinely echoes the DSN).

## Test

```
npm test              # vitest run
npm run test:coverage # vitest run --coverage, gated at 85% line AND branch
```

The coverage gate lives in `vitest.config.ts`, so it fails locally on the same
thresholds CI uses. The migration suite starts a real `postgres:17-alpine`
through Testcontainers, creates a non-superuser migrator role, and runs the
actual `scripts/migrate.sh` against it. Docker must be running.

## Migrate

Adding a query, table, index or migration? Work through [`docs/SCHEMA-REVIEW.md`](docs/SCHEMA-REVIEW.md) first.

```
PGHOST=... PGUSER=<migrator> PGPASSWORD=... PGDATABASE=fccoord \
  npm run migrate
```

Numbered raw SQL plus `psql`, mirroring fc-aggregation's proven doctrine:

- each file commits **atomically with its ledger row** (`psql -1`), so a crash
  can never leave an applied-but-unrecorded migration;
- the one exception is a file whose first line is `-- migrate: no-transaction`
  (0009: `CREATE INDEX CONCURRENTLY` cannot run in a transaction). It runs
  statement by statement and every statement must be re-runnable (`IF NOT
  EXISTS`): a failure part-way keeps what ran before it and writes no ledger
  row, and the re-run steps over it. The ledger row is written only once no
  index in the schema is left INVALID (exit `7` otherwise, naming each);
- the runner sets its own sessions' `statement_timeout` to 0, so the
  database-wide 30 s limit 0009 sets never cuts a migration short;
- applied files are **immutable** — an edited file refuses the whole run;
- a back-dated numeric prefix refuses the whole run (fix forward, gaps are fine);
- transaction control inside a migration refuses the whole run: the runner owns
  the boundaries;
- it refuses to run as a **superuser** and refuses the maintenance databases;
- re-running is a no-op.

Exit codes: `0` success, `2` preflight refusal, `4` provenance refusal, `5`
transaction control in a pending file, `6` out-of-order file, `7` an INVALID
index after a no-transaction file (no ledger row: `DROP INDEX CONCURRENTLY` it,
once `pg_stat_progress_create_index` shows no build of it in progress, and
re-run).

| Migration | Contents |
|---|---|
| `0001_identity.sql` | `app_user` (id **is** the Authentik uuid), `device` (DPoP `jkt` + public JWK, revoke-never-delete) |
| `0002_collection.sql` | `collection`, `holding` — the HOLDING layer; spine references are TEXT, never foreign keys |
| `0003_sync.sql` | `facet_state` (authoritative), `feed_event`, `feed_cursor`, `mutation_receipt` for SyncService; versions are `TEXT COLLATE "C"` with a grammar CHECK; the app role may not delete from any of them |
| `0004_sync_transactions.sql` | `feed_event.opens_txn` (the first event of each server transaction, backfilled per database transaction) and `held_edit` (Push events answered HELD); the app role appends held edits and never rewrites them |
| `0005_import.sql` | the MFC import's state: `import_run` and `import_frame` (append-only), the row, copy and field bases, and `import_figure_item` (pending conflicts) |
| `0006_import_reimport.sql` | `import_copy_base.import_removed` (a copy an import removed), `import_kept_copy` (knowing keeps), `import_export_row` (the latest export's rows, for the discrepancy report), `import_frame.before` (each figure as the import found it) and, append-only, `import_late_edit` (the late edits a Push replayed and APPLIED) and `import_revision` (the revisions that changed a figure) |
| `0007_display_restriction.sql` | `display_restriction` (rule id, level image/product/source, subject, scope no_display/owner_views_only/no_share/no_mask): data the coordinator reads at the image-list chokepoint; the CHECKs are the writer's rules; the app role may only read it |
| `0008_mask_store_revocation.sql` | MASK-G: a store's cut-out revocation is one `display_restriction` row, held to one shape by a CHECK: rule `mask-store:<site key>`, level `source`, the site key in the spine's grammar `^[a-z0-9]+(-[a-z0-9]+)*$`, scope `no_mask` (written by `scripts/mask-store.sh`) |
| `0009_late_edit_indexes.sql` | No transaction (built `CONCURRENTLY`). The late-edit path's indexes: `feed_event (user_id, facet_key, seq)`, `feed_event (user_id, seq) WHERE opens_txn`, and `(user_id, head_id)` on `import_row_base`, `import_kept_copy` and `import_copy_base`. Two STORED generated columns on `facet_state`, `occ_head` and `occ_origin` (what `figureOccs` compares), each with a partial index, so a score or status edit stays HOT. The database's session limits: `idle_in_transaction_session_timeout` 120 s, `statement_timeout` 30 s |
| `0010_account_pref_retention.sql` | `erase_replaced_account_pref(user, key, seq)`, SECURITY DEFINER, executable by the app role only: it empties the named `pref/theme`, `pref/case` or `pref/recents` feed event of that user only if it is a live value below the one in force (contract 0.9.0 RETENTION). The app role still has no UPDATE or DELETE on `feed_event` |

### A store asks for its cut-outs to be removed (MASK-G)

The coordinator's step of the runbook (media-manager's README has the
media-manager step, fc-infra's docs the whole sequence). Run it as the
coordinator MIGRATOR, with the environment the migrate Job gives
`scripts/migrate.sh`:

```
sh scripts/mask-store.sh revoke <site key>                   # dry run: what it would write
sh scripts/mask-store.sh revoke <site key> --reason '<ref>' --apply
sh scripts/mask-store.sh restore <site key> [--apply]        # the undo
```

The site key is the spine's `source.site` (`amiami`, `hobby-genki`), never a
domain: the script refuses (exit `2`) anything outside `^[a-z0-9]+(-[a-z0-9]+)*$`
once trimmed and folded, and 0008's CHECK refuses the same rows. The grammar is
all it can check: it cannot see the spine, so before `--apply` confirm with a
read-only SELECT that the key is a `source.site` (fc-infra's runbook gives the
command). A key no source has writes a row that withholds nothing, which is why
the script reports only that the rule was written.

`revoke` writes one row (`mask-store:<site key>`, level `source`, scope
`no_mask`; a second run writes nothing). From then on GetProductImages sends
every image captured from that store, a picture it shares with another store
included, with its clean copy and without its mask, grounded and described
without it; the denial is logged at info under the rule `mask-store:<site key>`.
It takes effect within the restriction cache period (30 s per coordinator
process), and a phone drops the masks it kept at its next owned image sync
(fc-mobile, ADDR-1). `restore` removes that row and no other: a takedown or any
other restriction naming the store stays, and the script lists them. Exit
codes: `0` done or nothing to do, `2` refused before connecting, `3` the
database refused or could not be reached (the app role is refused: it may only
read restrictions).

## Shared baseline

`src/platform/shared.ts` is the **only** module that names
`@figurecollecting/fc-shared`, enforced by a test. It re-exports the trace,
redaction and logging surface and deliberately omits the legacy axios client,
fc-mobile's zustand stores and the Mongo-shaped `Figure`/`User` types.

It imports the **stateless subpaths** (`utils/trace`, `utils/sanitize`,
`utils/logger`) and the node-only **server subpaths** (`server/log`,
`server/tracing`, fc-shared 1.10.0, pinned exactly), never the barrel. The
barrel is a single bundle that also holds
the axios client for legacy fc-backend and fc-mobile's zustand stores, so taking
`getTraceContext` from it would load axios, zustand and react into a
Postgres-only service. `test/import-graph.test.ts` measures the real module
graph of the built output in a child process, using Node's own resolver, and
fails if any of the three is ever resolved again.

Those three packages are still **installed** — they remain fc-shared's declared
dependencies, so `npm ci` fetches them and they sit in the runtime image. What
1.7.0 buys is that nothing ever *loads* them. Removing them from the tree would
need fc-shared to make them optional or peer dependencies, which is a change to
that package, not to this one.

`tsconfig.json` `extends` the shipped `@figurecollecting/fc-shared/tsconfig.base.json`,
so the toolchain baseline is inherited mechanically rather than by convention.
**One field is overridden**: the base ships `module: ESNext` with
`moduleResolution: bundler`, which suits a library bundled by esbuild for
browsers. This is a Node ESM service run straight from `dist/`, so it uses
`nodenext` for both — `bundler` would type-check imports that Node then fails to
resolve at runtime. Everything else (target, strict, `esModuleInterop`,
`skipLibCheck`, `forceConsistentCasingInFileNames`) comes from the base.

## CI

The fork shift-left policy: fork **feature** branches run the full core CI, fork
`develop`/`main` mirrors run nothing, and the image build is org-only. A fork
run authenticates to GitHub Packages with a fork-held `read:packages` PAT in
`secrets.NODE_AUTH_TOKEN`; the org falls back to `GITHUB_TOKEN`.

### The image

`ghcr.io/figurecollecting/fc-coordinator`, built by the `Build container image`
job and pushed by a separate `Publish container image` job on **org push events
only**, meaning the two integration branches and a `v*` tag. A pull_request
reaches the build job and not the publish job, so it never logs in to the
registry, and a fork never publishes at all.

**Why two jobs.** GitHub's `permissions:` takes no expression, so one job cannot
hold `packages: write` on a push and `packages: read` on a pull_request. Keeping
the push in its own job is the only way the write scope is absent from the runs
that can never use it. `Build container image` therefore holds `packages: read`
and is the required check; `Publish container image` holds the write scope and
runs on push alone.

Tags: the branch name, the release tag when there is one, and `sha-<short>` on
every publish. The publish job emits the **digest** as a job output and into the
run summary, because fc-infra pins the image by digest rather than by tag, so a
manifest cannot silently follow a retag.

**The non-root assertion is made twice, against two different things.** The
build job asserts it against its own `load: true` output, which is the
pull_request gate. The publish job then **pulls the pushed digest back and
asserts it again**, because the publish is a second buildx invocation and the
claim that it is byte-identical rests on the GHA cache hitting. It normally
will; an eviction, a concurrent run or a failed cache write is enough for it not
to, and an assertion about the published artifact has to be made about the
published artifact.

The package inherits the org's no-public-packages policy, so it is private like
scraper's and ingest-server's. The cluster pulls it with the `ghcr-pull`
`imagePullSecret`, which must exist in the target namespace before the first
rollout.

## `coordinator.v1` — the Compare pass-through

`POST /coordinator.v1.CompareService/Compare`, Connect protocol over plain
HTTP — Connect-Web, so fc-mobile needs no gRPC-Web proxy and this service needs
no second listener. The contract is `@figurecollecting/fc-api-contract`.

```
curl -X POST http://127.0.0.1:5052/coordinator.v1.CompareService/Compare \
  -H 'Content-Type: application/json' \
  -H 'Connect-Protocol-Version: 1' \
  -d '{"gtin14":"04573102591234","nowIso":"2026-09-14T12:00:00.000Z"}'
```

**What the coordinator adds**: authentication (the edge), authorisation (an
OpenFGA Check, then a 60-second Ed25519 assertion minted server-side and
attached to the mesh hop as the `fc-entitlements` header), and nothing else.
The assertion never reaches the client.

**What it never does**: reinterpret the spine's answer. `result_json` crosses
back **byte for byte** — never parsed and reserialised, because read.v1's
fidelity doctrine keeps every scraped token as raw text and a JSON round trip
would undo that at the last hop. `coverage` is a **lift**: the same members of
`redacted` in the same order, and the same `semanticsRev` string, copied out of
`result_json` so a client can decide whether to render an "unavailable to you"
affordance without parsing the blob.

A response whose coverage cannot be lifted is refused with `INTERNAL`, not
returned with an empty `redacted`. Claiming "nothing was withheld" about a
response nobody could read is the confident zero the redaction contract exists
to prevent.

| Case | Answer |
|---|---|
| entitled | `200`, `stockOnHand` present, `coverage.redacted: []` |
| not entitled | `200`, `stockOnHand` absent, `coverage.redacted: ["inventory_levels"]` |
| OpenFGA unconfigured or unreachable | as "not entitled" — **fail closed**, and the correct state until plan decision D4 lands |
| no signing key | as "not entitled" |
| nobody authenticated | as "not entitled" — rejecting is the edge plugin's job, not this handler's |
| neither seed set, or a `now_iso` with no time or no zone | `INVALID_ARGUMENT`, before any mesh call |
| unknown seed | `200` with `heads: []` — not an error |
| spine unconfigured or unreachable | `UNAVAILABLE` |

### Guarded, and how that is known

Compare declares **no `config.auth`**, so the edge's deny-by-default registry
classifies it `guarded`. Absence is the protection — there is no per-route opt-in
to forget. `connect-fastify` registers the RPC as ONE route entry covering nine
methods (`GET HEAD TRACE DELETE OPTIONS PATCH PUT QUERY POST`), and
`test/connect/guarded.test.ts` asserts all nine reject an uncredentialed call and
that neither the spine nor OpenFGA is reached on the way to the refusal. A guard
that only covered POST would leave eight verbs open on an authenticated route
while a URL-only enumeration test still passed.

The same file drives the whole path: enrol a device, then a Connect unary POST
carrying an access token and a DPoP proof, and asserts that **the uuid the proof
was verified for is the uuid OpenFGA was asked about**. That is the first
assertion in which the identity a caller proved and the identity the spine is
told about are the same value, established by two independently built modules.

### The identity seam

The handler needs one thing from authentication: the caller's Authentik uuid.
`CALLER_IDENTITY_DECORATOR` and `CallerIdentity` are declared once in
`src/identity.ts` and imported by both the edge and this module — they used to be
a string literal on each branch, and a mismatch would have been silent and
safe-looking (every caller reads as unauthenticated, every Compare redacted, both
suites green).

`src/connect/identity.ts` keeps the part that is genuinely this side's: turning a
Fastify request into a Connect handler-context value, and an **injected resolver**
so a test can supply an identity without standing up the edge. A resolver that
finds nothing returns `null`, and `null` means no entitlement — a successful,
redacted Compare. Rejecting an unauthenticated caller belongs to the edge,
upstream; if both layers rejected, one rule would have two owners.

### The issuer pin — a two-sided deploy, and a silent failure if you get it wrong

fc-aggregation's verifier **pins `iss`** to a single expected value and rejects
anything else the way it rejects everything else: empty grants, normal 200, no
error and nothing in the spine's logs. A coordinator minting under an issuer the
deployed verifier does not accept therefore looks *exactly* like a coordinator
whose users simply have no grants.

That is fail-closed, which is the right direction, but it is the kind of
fail-closed that can sit in production for weeks looking like a product
decision. So:

- `ENTITLEMENT_SIGNING_ISSUER` **defaults to the contract's `ENTITLEMENT_ISSUER`**,
  which is what the deployed verifier expects today. Out of the box the entitled
  path works and nothing changes.
- Setting it to anything else logs **one warning** naming both the value and the
  consequence, because "reads come back redacted" is the symptom an operator
  will actually be chasing.
- The boot line reports the live value (`iss=…`), so the deployed setting is
  observable without reading a Secret.
- **Order of operations, if the coordinator is ever to stop claiming to be
  fc-backend**: teach ingest-server's verifier the new issuer (or a list),
  deploy that, and only then set this variable. The reverse order redacts
  everything with no signal.
- **In production this is set explicitly to `fc-coordinator`**, and the code
  default deliberately stays the contract's. The spine already accepts
  `fc-backend,fc-coordinator`, so the first half of that order is done and the
  variable can be set today. Setting it in the manifest rather than changing the
  default is what **decouples** the later narrowing: once ingest-server drops
  `fc-backend` from its accepted issuers, nothing here has to change in step. A
  coordinator relying on the default would have minted under `fc-backend` and
  redacted every read from that moment, with a healthy boot line, OpenFGA
  allowing, and the spine saying `wrong_issuer` into the void.

`test/connect/compare.test.ts` pins the failure end to end: with OpenFGA
allowing, a good key, a real uuid and a valid signature, a mismatched issuer
still comes back with `coverage.redacted: ["inventory_levels"]`, and the answer
is byte-for-byte identical to an ordinary denial.

### The ported entitlement module

`src/entitlements/` is a **directory copy** of fc-backend's U6 module (PR #249,
merged at `c82fb05`), whose review defects were already fixed on that head: the
uuid guard now bites in both the Check and the mint, the portability test catches
bare and dynamic imports, `timeout: 0` falls back to the default, and the grant
cache is bounded. The port changed ESM import specifiers and the header comment;
`entitlementSubject.legacy.ts` and the `authentikId` model field were **not**
carried across — the subject comes straight from the identity resolver.

It imports node builtins, `axios` (the OIDC token mint), `@connectrpc/connect`,
`@connectrpc/connect-node` and `@bufbuild/protobuf` (the OpenFGA Check, which is
gRPC), `@figurecollecting/ingest-contract`, and its own generated wire types
under `gen/` — and nothing else, in particular not this app's logger, which is
why it writes to `console`.

Connect was **admitted** to that set rather than hidden behind an injected seam,
and the argument is in the guard's own header. In short: this module's entire
claim is that an answer which is not an explicit `allowed: true` is a deny, and
over gRPC that rule is stated in the transport's vocabulary — the mapping from
`Code` to error-deny **is** the fail-closed guarantee. Behind a seam that
mapping moves into the host, every future host re-implements the one rule the
directory exists to guarantee, and the suite that proves it can no longer prove
it about anything real. The line was never "no transport" (the token mint has
always been axios); it is "no host coupling", and the relative-path rule still
enforces that absolutely. If this module were published outside the estate the
seam would win instead.

`test/entitlements/portability.test.ts` fails the build if that stops being true
— it walks the directory recursively, so the generated types are held to the
same rule, and it forbids Connect's **server** symbols outright because the
module is a client. `test/import-graph.test.ts` asserts the built graph resolves
`axios` **only** from inside `dist/entitlements/`, never as a transitive of the
fc-shared barrel, and that the gRPC client and the generated descriptor really
are in the emitted output.

## `coordinator.v1` — SyncService

Delta, Push and Status over `0003_sync.sql` and `0004_sync_transactions.sql`, behind the same DPoP guard as
Compare. The user is the token `sub` and the device is the DPoP binding.
Push takes a per-user advisory lock first, so per user `seq` order is commit
order and Delta never skips a late commit. Versions are ordered by
fc-api-contract's `compareVersion` in the handler, never by SQL `<`.
`test/sync/` runs on a glibc `en_US` Postgres so a locale comparison would show.

A replayed `client_id` repeats each event's first outcome and reason (APPLIED
as DUPLICATE); `current` is read at the replay. The REJECTED checks run in
sync.proto's listed order, before any STALE, HELD or APPLIED routing, and a payload
over 65,536 UTF-8 bytes is `payload_invalid`. Load bounds: a Push waits at
most 5 s for its user's lock (then UNAVAILABLE), one user may have 8 Pushes
running or queued per replica (then UNAVAILABLE), a queued Push whose client
leaves is dropped, and a Connect request body over 16 MiB is RESOURCE_EXHAUSTED.

Facet keys follow fc-api-contract 0.3.0 (sync.proto rule 6): Push takes the
sixteen user-owned families (`occ/*`, `uf/*`, `coll/*/*/name`, `tag/*/name`,
`res/*/*`, `pref/*/import`) and checks each payload against its family's
schema. A server-owned key (`occ/{occ}/origin`, `imp/*`) and a retired 0.2.x
`holding/*` key are REJECTED `facet_key_not_user_owned`; `holding/*` rows
already stored stay inert. `scripts/holding-audit.sql` counts them in one
read-only transaction (`psql -X -A -f scripts/holding-audit.sql`).

Contract 0.9.0 adds four families that follow the account, not the device:
`photo/{head_id}/pick` (the photo a user picked for a figure), `pref/theme`,
`pref/case` (the look of the display case) and `pref/recents` (the recent
searches). Push checks each against its schema like any facet, and the last
writer wins per key. RETENTION (sync.proto rule 6): the server keeps only the
latest value of `pref/theme`, `pref/case` and `pref/recents`. When a Push
replaces one, `applyEvent` calls `erase_replaced_account_pref`
(`0010_account_pref_retention.sql`), which turns the replaced feed event into a
tombstone at its own version with an empty payload, in place, so no cursor
moves. A DELETE erases the stored value the same way. The receipts hold no
payload. The photo pick keeps its history like every other facet. Erased events
stay in the feed (the contract never removes one), so a new device still pages
through one small tombstone per replaced value. Nothing logs a search or a pick.

Each Push is one server transaction (sync.proto rule 7): its written events
are consecutive in the user's feed and Delta sets `commit_cursor` on the last
one, so a 0.3.0 client applies a Push whole. `feed_event.opens_txn` marks each
transaction's first event; the last is derived when Delta reads, so the feed
stays append-only. Every pushed event needs `SyncEvent.basis`, `''` or a
cursor: none, or one that is not a cursor, is REJECTED `basis_missing`, the
last check. HELD is decided once per Push, before anything else is applied, by a
`HoldPolicy`, which also places an edit a replay decides; a held edit is kept in
`held_edit` with its basis, not applied, answered with `current`, and HELD again
on a replay. Until the import lands there is no frame, every edit is placed by
LWW whatever its basis; the process serves the import's policy (below). The start of a feed has one cursor, `''`:
Status and `next_cursor` answer it while a user's feed is empty, so a client
that has applied nothing compares equal and is not shown as behind.

## `coordinator.v1` — ReportService (the app's error reports)

`Submit` (`src/report/`, fc-api-contract 0.12.0 `report.proto`) takes one report of a failure in
the app, behind the same DPoP guard as Sync. It is one more service in the same Connect
registration, with three options of its own: a 16 KiB body limit (plain or after decompression,
RESOURCE_EXHAUSTED unread), `ignoreUnknownFields: false` (an unknown JSON key is INVALID_ARGUMENT,
where Connect's default drops it), and a `requestGate` that applies the limits before the body is
read: 10 reports an hour from one device, 30 a day from one account, 600 an hour from the pod,
each a sliding window in this process's memory. Past one, the answer is RESOURCE_EXHAUSTED and one
`client.report.limited` line names which limit (`report_limit`). The gate runs before Connect's
interceptor, so a limited line carries the trace of the HTTP request span, not a Connect span.

Every request then goes through the contract's `validateSubmitRequest()`. A refused report is
INVALID_ARGUMENT with the message `invalid report`, the same for every rule, and one
`client.report.rejected` line with the rule id (`report_rule`). An accepted one writes one
`client.report` line whose fields are exactly `reportLogFields()` (the 13 `report_*` keys); a
repeat of a `report_id` the same device already sent is answered OK and not logged again. The
de-duplication is per process: each id is kept 17 days in memory (at most 250,000, the oldest
dropped first), so a restart or a second pod may log one repeat a second time. No line carries the account, the device or any byte of a refused report.
A binary body Connect cannot parse is answered `internal` ("parse binary: ...") by Connect
itself, as on every service, before the handler runs.

## `coordinator.v1` — ImportService (WK-14a/14b: the MFC import and re-import)

`ImportMfcExport` (`src/import/`) reads the export by header (ID and Status
required; `,` or `;`, quoted fields, Price twice, `N/10` scores), resolves the
MFC ids through SpineRead GetProducts, 200 refs a call, and decides each figure
under the user's lock as one server transaction, written through Push's
`applyEvent`, marker `imp/mfc/import` last (`0005_import.sql` keeps runs,
frames, bases and pending figure items; `0006_import_reimport.sql` which copies
an import removed, the knowing keeps and the latest export's rows). Each write
is versioned `<server instant>#<import number>#<server device>` above the
facet's own and displayed at the export date, UTC.

One import plans at most 20,000 copies (`IMPORT_LIMITS`; INVALID_ARGUMENT past
it) and takes a member to at most 80,000 copy facets, removed copies included
(FAILED_PRECONDITION past it); both are checked before planning. Its long loops run in 10 ms slices
(`src/platform/slices.ts`), so other requests are answered meanwhile. A member
has one import running per process: a second is refused (UNAVAILABLE) before it
takes a pooled connection. While another process holds the user's lock, an
import tries it again every 100 ms, holding no connection between tries, for
5 s at most (UNAVAILABLE).

Every figure is decided against its bases (import.proto THE FIGURE DECISION,
`src/import/figure.ts`): MFC's Count changes are split into transitions and
matched with the app's, what only MFC changed is MATERIALIZEd on the copies the
app left untouched (a placeholder first, a copy an import removed restored
before one is created, a status of another kind resets its filing), and each
figure value is compared with its own row's base. A figure new to the import is
added. On a figure an earlier import settled, MFC's change is written and listed
as a change entry `imp/mfc/change/{head}` with its undo (`applied`); where both
sides changed differently nothing of the figure is written and a conflict item
is raised, its rev kept while MFC's side is unchanged. The same export again
writes only its marker. Refused (FAILED_PRECONDITION, nothing written): an
export whose row the spine now resolves to another figure than its row base
names (a merge or a move), and a FAVOR preference that would settle an
unanswered conflict.

Answers (`res/mfc/{head}`) are applied in Push (`src/import/answers.ts`), in the
Push's transaction: accepted only while the named item is pending with that rev
and the choice is one it allows, else STALE with `current` and nothing written.
keep, take and per_copy end the figure item, write what the choice makes true
and realign the bases to MFC's side; undo puts back what a change entry wrote
while every write still holds, and dismiss ends the entry. A keep or per_copy
that leaves live a copy MFC removed, and an undo that restores one, record a
knowing keep (`import_kept_copy`), which ends when the copy leaves its kind or
figure or MFC counts it again. `readDiscrepancyReport` (`src/import/report.ts`)
is the server half of the FULL DISCREPANCY REPORT: every live copy the latest
export cannot account for, knowing keeps included; contract 0.3.0 has no RPC
for it, so nothing serves it yet. `StatusResponse.pending_review` counts the
pending figure items and the held edits.

A Push edit to a figure an import settled, made before its device saw that
import, is LATE (`src/import/holds.ts`,
`replay.ts`); moving a copy into or out of such a figure counts. It is replayed
just before the earliest such import, against the figure as that import found it
(`import_frame.before`). A late edit whose facet a server write followed since
its basis, other than the writes of the imports it is replayed for (each from
its transaction's start to its marker; a revision's write, a re-emission
included, is never one of them), is STALE first: its device had not seen it,
and it neither stands nor changes the import's decision. An import settles a figure when its decision is not a
conflict and writes a facet of the figure's copies or values, or moves a copy or
field base of it (`import_frame.settled`); the figure item it raises, keeps,
rewrites or ends, and the row bases it moves, settle nothing. If the import
decides the figure the same way, the edit is placed as it would have been: STALE
where the import wrote its facet, or where any server write to the facet (an
import's, or a revision's re-emission) followed the edit's basis, since its
device had not seen it; else by LWW at the edit's own version against the device
writes it races there: its facet as its device saw it, each device edit to it
since and each late edit kept for a replay. A late edit is never emitted above
a server write it had not seen, in a revision either. Each edit of the Push ahead of a late edit, to its key, is
placed before it, so every key lands in push order; one that is not late is
placed by plain LWW against the facet as it is, so it can lose to a revision's
server-version write it had not seen. If not, the Push emits each difference
between the figure replayed and as emitted, and moves its bases, item and
knowing keeps to the replay's (a REVISION; `import_revision` keeps one that changed the figure's live copies or
items). A STALE answer is final: only a late edit that stood (APPLIED) is kept
(`import_late_edit`), under the earliest import it is late for, and a later
replay places it before that import and each later one; one answered STALE is
placed by no later replay or revision, and its device may edit again. HELD only
for a reaction to the result the edit
would withdraw: another device's edit to the figure since the import, or one in
the same Push (HELD (i)); an answer on the figure since the edit's basis (HELD
(iii)); an edit made after a revision's import and before the revision, which
reacts to what it withdrew (HELD (ii)). Held too, because the replay is not
built for them: a revision on a figure with any other activity since the import
(reaction or not), an edit late for two settled imports whose replay changes
one, a copy moved between two late figures, an edit whose replay changes
nothing while an answer on the figure followed its basis, a frame recorded
before 0006, a replica without the import key. A held edit has no card yet,
though `pending_review` counts it. A frame that settled nothing (a marker-only
re-import, a figure the import only raised, kept or ended an item on) does not
make an edit late: LWW places it, so a late edit that would have settled such a
conflict leaves the item pending. Not built
yet: divergence items, align-MFC entries and acknowledgements, settlement by a
FAVOR preference and held-edit cards.

## Phase-2 client (`scripts/phase2-client`)

The DPoP client the edge runbook's Phase 2 needs (fc-infra
`docs/EDGE-CUTOVER-RUNBOOK.md`, "The client, honestly"). It signs in once with
authorization code + PKCE against the `fc-coordinator` provider, on a loopback
listener at the registered `http://localhost:5173/callback`, holds an ES256 key
in memory (never exportable), enrols it, and runs B1-B4, B5b, B6-B8 and B9b
against a target origin, then a sync smoke: Status, one Push, Delta shows it.

```
npm run phase2                                    # --plan: prints the run, sends nothing
npm run phase2 -- --target https://fc-api-canary.mindsignals1.com \
                  --confirm fc-api-canary.mindsignals1.com \
                  --b1-request '{"gtin14":"…","nowIso":"…"}' --b1-reference a7-result.json
```

- **`--plan` is the default** and sends zero requests: no discovery, no
  listener, no key. A live run needs `--target` and a `--confirm` that repeats
  the target's host (and port).
- **The person.** A live run prints a sign-in URL; one person opens it and
  signs in. The access token lives 10 minutes with no refresh grant, and the run
  fits inside it.
- **B1** compares `result_json` byte for byte with a reference: the in-cluster
  A7 response, given as the exact request (`--b1-request`) and the bytes
  (`--b1-reference`). Without both, B1 is INCONCLUSIVE, never PASS.
- **B6** waits for the next nonce bucket (up to `--nonce-period-seconds`, 300 by
  default). **B7** needs the operator to restart the coordinator while the
  client polls (each second, and never into the token's last 5 s); it asserts
  both halves (the old nonce is refused on the nonce check, and a jti the old
  process accepted is accepted again).
- **The smoke writes contract 0.3.0 keys**, `occ/{occ}/head` with
  `occ/{occ}/status`, never `holding/*`, built and checked by the installed
  fc-api-contract. A coordinator still on 0.2.x rejects them
  `facet_key_not_user_owned` and the smoke fails, naming WK-05b. Once a Push has applied the copy's status, the smoke tombstones it
  whatever failed after, and the run revokes each device it enrolled; a cleanup
  the coordinator refuses is a FAIL that says what is left. A run cut off
  (exit 2) skips the cleanup still ahead of it: its devices stay enrolled but
  inert (their keys were never exportable and die with the process), and a
  copy pushed before the cut stays live.
- **Nothing secret is printed**: no token, code, verifier, proof, nonce or JWK.
  Every line also passes through a writer that scrubs any registered secret.
- Exit 0 means every case and the smoke PASS, 1 means anything else, and 2
  means the run could not start or was cut off.

This is the client hop, the one fc-mobile makes to the public edge. It adds no
component-to-component traffic. The image ships `dist/` (built from `src/`) only.

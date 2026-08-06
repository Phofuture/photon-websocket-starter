# PROJECT_CONTEXT.md — photon-websocket-starter

Source of truth for this project. Workspace-level rules live in `../common.md`; user-facing usage docs live in `README.md`. This file covers architecture, internals, sharp edges, and development workflow — the things a maintainer needs that the README deliberately leaves out.

Division of labour with the README: the README's version history is written for a consumer deciding whether to upgrade, so it describes released behaviour and omits commits that only corrected still-unreleased work. The History table here tracks every commit, including those.

## What this is

A WebSocket starter for the Photon framework: declarative, per-path `SocketEndpoint` implementations wired into `photon-core-starter`'s lifecycle. Consumers blank-import the module; the starter registers its own `Start` / `Shutdown` and pulls the `*fiber.App` out of the core container.

- Module: `github.com/Phofuture/photon-websocket-starter`
- Go 1.23.0 (toolchain go1.24.7)
- Root package name: `websocketStarter` (not `websocket` — the public package is `websocket/`)
- Published: tags `v1.0.5`, `v1.0.6`, `v1.0.7`. `main` == v1.0.7
- Unreleased local branches heading for v1.0.8, each stacked on the previous: `fix/websocket-heartbeat` → `fix/websocket-close-unblock-read` → `feat/websocket-pong-timeout`
- No CI in this repo (no `.github/workflows/`) — all verification is local

Key dependencies: `github.com/Phofuture/photon-core-starter v1.0.1`, `gofiber/contrib/websocket v1.3.4`, `gofiber/fiber/v2 v2.52.9`, `fasthttp/websocket v1.5.8`, `google/uuid`.

## Layout

| File | Role |
|------|------|
| `starter.go` | `init()` → `core.RegisterCoreDependency(websocket.Start)` + `core.RegisterShutdownCoreDependency(websocket.Shutdown)` |
| `websocket/websocket.go` | `Start` / `Shutdown`, route wiring, per-connection handler, `configureConnHandlers`, ping goroutine, `shallowCopy`, `SocketUpgradeHandler` |
| `websocket/bean.go` | `WSConn`, `SocketEndpoint`, `RegisterSocketEndpoint`, close/OnClose lifecycle |
| `websocket/config.go` | `Config` struct + `configuration.Register(&config)` |
| `websocket/constant.go` | Message-type constants re-exported from `gofiber/contrib/websocket`, plus the `writeWait` deadline |
| `websocket/bean_test.go` | Real client/server harness (`newTestConn`), concurrent-write race tests |
| `websocket/leak_test.go` | `stubEndpoint`, `eventually`, `OnClose`-once and ping-goroutine-exit tests |
| `websocket/heartbeat_test.go` | Listening harness (`newListeningTestConn`), ping-failure teardown and pong-reply tests |
| `websocket/close_test.go` | Read-loop-unblocking tests (peer-gone and healthy-idle) |
| `websocket/pongtimeout_test.go` | Silence detection, every renewal source, callback-duration exclusion, config validation |

## Lifecycle

**Registration (init time).** Consumer packages call `websocket.RegisterSocketEndpoint(&Endpoint{}, middlewares...)` from their own `init()`. It panics on a non-pointer endpoint and on a duplicate `GetEndpointPath()`. Entries land in the package-global `endpointAndHandlersMap`.

**Start.** `Start(ctx)` iterates that map and registers one Fiber GET route per endpoint at `base-path + context-path + GetEndpointPath()`. Handler chain order is:

```
SocketUpgradeHandler → ...user middlewares... → websocket.New(perConnectionHandler)
```

`SocketUpgradeHandler` rejects non-upgrade requests with `fiber.ErrUpgradeRequired`, stashes request headers into `ctx.Locals("headers")` (read later by `generateId`), and recovers/logs panics. User middlewares therefore run **after** the upgrade check and can see that local.

**Per connection.** `shallowCopy(endpoint)` → `newWSConn(...)` → store in the `wsConnections` sync.Map → `serveConn`, which installs the close/ping/pong handlers, runs `onOpen()`, starts the ping goroutine, then enters `startListen()` (blocking read loop). The map entry is deleted via `defer`.

The ordering inside `serveConn` is load-bearing, which is why it is one function shared with the tests rather than steps written out at the call site. In particular the read deadline is armed at the top of `startListen`, *after* `OnOpen` — the pong-timeout safety margin is only `pong-timeout-second - ping-interval-second`, so arming it any earlier lets a slow `OnOpen` consume the margin and kill a healthy connection.

**Shutdown.** `Shutdown(ctx)` ranges `wsConnections`, sends a close frame (`CloseInternalServerErr`, `"server shutdown"`, 3s deadline) and calls `conn.close()` on each.

**Connection ID.** `sha256(uuid + remoteAddr + unixNano + headers)`, hex — 64 chars, opaque, not sortable, not derivable from the request.

## Concurrency model

`WSConn.writeMu` serializes **every** write to the underlying conn and also guards `isClosed`. This exists because `fasthttp/websocket` is not goroutine-safe — concurrent writes panic with `concurrent write to websocket connection`. All of `WriteMessage` / `WriteJSON` / `WriteControl` take the lock and return `nil` early if closed.

`WSConn.done` is closed exactly once by `close()` and is the shutdown signal for background work (currently just the ping goroutine, started via `future.RunAsync`).

`WSConn.closeOnce` guarantees `instance.OnClose` fires **at most once** per connection, whatever the trigger: close frame, `OnMessage` error, `onOpen` failure, `Interrupt`, `Shutdown`, or the `close()` fallback. First caller's code/message wins.

Close paths and the code the endpoint sees:

| Trigger | `OnClose` code |
|---|---|
| Client close frame (graceful) | client's code |
| `onOpen` / `OnMessage` returns error | `CloseUnsupportedData` |
| Non-graceful drop (TCP reset, tab closed) | `CloseAbnormalClosure`, empty message |
| `Interrupt(err)` / `Interrupt(nil)` | whatever `close()`'s fallback supplies — `CloseAbnormalClosure` |
| `Shutdown` | `CloseAbnormalClosure` |

The close **frame** sent on the wire and the code passed to `OnClose` are set independently — e.g. `Interrupt(nil)` writes a `CloseNormalClosure` frame to the client but `OnClose` still receives `CloseAbnormalClosure` from the fallback. Don't treat the `OnClose` code as the wire code.

## Sharp edges

1. **`shallowCopy` silently drops unexported fields.** It skips any field where `CanSet()` is false, which is every unexported field. Per-connection state declared unexported (the README's `userID string`) starts zero-valued — usually what you want. But an unexported **dependency** field (a service handle, a registry) set on the prototype endpoint will be `nil` in every connection's copy. Put injected dependencies in exported fields, or resolve them from a package-level/DI source inside `OnOpen`.
2. **`shallowCopy` assumes pointer-to-struct.** A pointer to a non-struct type reaches `tt.NumField()` and panics. `RegisterSocketEndpoint` only enforces "is a pointer".
3. **Registration must happen before `Start`.** `endpointAndHandlersMap` is a plain map with no lock; registering after `Start` neither routes nor is race-safe. Keep it in `init()`.
3b. **The package panics on configuration errors rather than degrading.** `RegisterSocketEndpoint` panics on a duplicate path or a non-pointer endpoint; `Start` panics when `pong-timeout-second` is not larger than the ping interval. These are start-up-time programmer/config errors whose runtime symptoms are hard to trace, so they fail loudly instead of limping.
4. **`OnClose` does not receive the `*WSConn`.** Its signature is `OnClose(closeType int, message string) error`. To unregister from your own connection registry you must capture the conn (or its `Id()`) in `OnOpen` on the per-connection instance — this is exactly what the endpoint shallow copy is for.
5. **Never call `fireOnClose` while holding `writeMu`.** `OnClose` implementations commonly call `WriteJSON`/`WriteControl`, which grab `writeMu` → deadlock. `close()` deliberately releases the lock before the fallback fire; preserve that ordering in any change.
6. **Writes after close return `nil`, not an error.** Callers cannot distinguish "delivered" from "silently dropped". If a caller needs that distinction, check `Closed()` — and accept the race.
7. **One write lock for data, ping, pong, and close.** A slow/blocked client delays its own heartbeat, pong reply and close frame. No panic, but latency — and since the pong reply is issued from the read goroutine, a broadcast goroutine blocked on a slow client also stalls that connection's read loop. High-fan-out broadcast should move to per-connection writer goroutine + channel (README says the same).
12. **`w.conn.Close()` does not close the socket.** The real `net.Conn` is a `*fasthttp.hijackConn`, whose `Close()` returns `nil` without touching the socket unless `KeepHijackedConns` is set; fasthttp closes it only after the hijack handler returns. `close()` therefore also sets an expired read deadline to force the blocked `ReadMessage` to return — remove that and every close path leaks a goroutine and a `wsConnections` entry. In tests, breaking a connection for real requires `NetConn().(interface{ UnsafeConn() net.Conn }).UnsafeConn().Close()`.
13. **`gofiber/contrib`'s `ErrCloseSent` is not fasthttp's.** contrib declares its own `errors.New` value with the same text. Comparing a write error against the contrib one never matches — always use `github.com/fasthttp/websocket`.`ErrCloseSent`. The same trap applies to `ErrBadHandshake` and `ErrReadLimit`.
14. **A failed write poisons the connection permanently.** `writeFatal` stores the error in `c.writeErr` and every later write returns it. The 3-second `writeWait` only bounds waiting for send-buffer space — it is not a response or ACK timeout, so a vanished peer keeps getting `nil` for minutes. Treat any write error as terminal: tear the connection down rather than retrying.
8. **`Ctx()` is `context.Background()`.** It is not request-scoped and is **not cancelled when the connection closes**. Do not use it as a cancellation signal — it exists only to carry a context into logging calls.
9. **`newWSConn` is the only valid constructor.** A struct literal leaves `done` nil, and `close()` then panics on `close(nil chan)`.
10. **`config` is a package-level global.** `leak_test.go` mutates `config.Websocket.PingIntervalSecond` and restores it in a defer — tests in this package must not run `t.Parallel()`.
11. **Requires a `*fiber.App` in the core container.** `bean.Autowire(&component)` with `autowired:"true"` — the app must be provided by the web/core starter, or `Start` nil-panics.

## Configuration

```yaml
websocket:
  base-path: "/ws"            # route prefix
  context-path: "/v1"         # optional, appended after base-path
  ping-interval-second: 30    # 0 / non-positive → 30
  pong-timeout-second: 0      # 0 → silence detection disabled (default)
```

Final path = `base-path` + `context-path` + `GetEndpointPath()`. No validation, no leading-slash normalization — a missing or doubled `/` produces exactly the route you typed.

`pong-timeout-second` installs a read deadline renewed by anything received from the peer: a pong, a real message, or a ping the peer sent on its own initiative. **Renewal happens after the application callback returns, never before it.** The deadline measures how long the server has been waiting for the peer, and nothing reads the socket while `OnMessage`/`OnPong` runs — arming it before the callback charges server-side work to the client, and a callback slower than the timeout then kills a healthy connection the instant the loop returns to `ReadMessage`. The same rule puts the initial arming inside `startListen` rather than before `OnOpen`. On expiry `ReadMessage` returns, `startListen` ends, and `OnClose` receives `CloseAbnormalClosure` with the message `"pong timeout"`. It ships disabled because a client that does not answer pongs would have every healthy connection dropped. **`Start` panics** when the value is not larger than the ping interval — that combination drops connections before the peer can possibly answer, and it presents as "the service looks healthy but connections keep dying", which is near-impossible to diagnose in production. Suggested value is ping interval × 2 plus headroom.

## Development

```bash
go test -race ./...        # required — several tests only mean anything under -race
go build ./...
go vet ./...
gofmt -l .
```

The test harness (`newTestConn`) starts a **real** Fiber server on `127.0.0.1:0` and a real client, because `*websocket.Conn` is a concrete struct that can't be mocked and the concurrent-write panic only reproduces on the real write path. The client drains continuously so server writes don't block on a full TCP buffer. Tests take ~2s.

Follow the workspace Go pre-commit check set in `../common.md` before committing — with `-race` on the test step.

### Changing the public API

`SocketEndpoint`, `WSConn`'s exported methods, `RegisterSocketEndpoint`, the config keys, and the message-type constants are the public contract for every downstream service. Adding a method to `SocketEndpoint` breaks every existing endpoint implementation at compile time. Flag any such change and confirm before making it.

### Releasing

Tag-driven (`v1.0.x`). **Human only** — AI agents must not tag or push (see `../common.md`).

## History

| Commit | Date | Note |
|---|---|---|
| `4e8b38b` | 2026-08-06 | **Unreleased** — README version history and testing overview |
| `989ac6c` | 2026-08-06 | **Unreleased** — a peer-initiated ping renews the deadline too |
| `8c2f0fb` | 2026-08-06 | **Unreleased** — README: what the pong-timeout clock does and does not cover |
| `012ef1e` | 2026-08-06 | **Unreleased** — deadline renewal moved after `OnMessage`/`OnPong`; callback duration is no longer charged to the peer |
| `4a0c0f0` | 2026-08-06 | **Unreleased** — read deadline arms at the start of the read loop, not before `OnOpen`; per-connection sequence extracted into `serveConn` |
| `25297d2` | 2026-08-06 | **Unreleased** — `Start` panics (was: warned) when the pong timeout is not larger than the ping interval |
| `94a15de` | 2026-08-06 | **Unreleased** — README coverage for `pong-timeout-second` |
| `349e86d` | 2026-08-06 | **Unreleased** — opt-in `pong-timeout-second` silence detection, renewed by pong and by real messages |
| `ae99d1f` | 2026-08-06 | **Unreleased** — `close()` now forces a blocked `ReadMessage` to return; `hijackConn.Close()` is a no-op |
| `9fab533` | 2026-08-06 | **Unreleased** — heartbeat fixes: ping failure tears down the connection, auto-pong restored, ping-goroutine errors logged, `writeWait` const |
| `1e01328` (v1.0.7) | 2026-07-23 | Merge PR #2 |
| `cb63da8` | 2026-07-23 | Fix `OnClose` + ping-goroutine leaks on non-graceful disconnect — added `done`, `closeOnce`, `fireOnClose`, `leak_test.go` |
| `3e3e5e3` (v1.0.6) | 2026-07-23 | Merge PR #1 |
| `07fd03b` | 2026-07-23 | Serialize writes behind `writeMu` to fix concurrent-write panic — added `bean_test.go` |
| `1f383a6` (v1.0.5) | 2025-09-23 | Module path / dependency update |
| `7ae23e2` | 2025-09-22 | Initial import |

The two 2026-07-23 fix commits are released in v1.0.7. Every test file is a regression guard for a specific bug listed above — keep them all passing, and always with `-race`.

### Still open

- **Nobody has enabled `pong-timeout-second` yet.** The mechanism is implemented and tested but ships at 0. Before a consumer turns it on, confirm that consumer's client actually replies to pongs — `grep -c "Pong received" <log>` on a running instance, or the equivalent for that service. Zero pongs means the client does not answer, and enabling the timeout would disconnect every healthy connection; that case needs an application-level JSON heartbeat instead.
- **`Shutdown` sends `CloseInternalServerErr` (1011)** with `"server shutdown"`. `CloseGoingAway` (1001) matches the semantics better, but changing it is visible to clients.

# exchange-process — Architecture

Architecture **as the code stands today**. Decision rationale: [docs/adr/](docs/adr/). Domain terms: [CONTEXT.md](CONTEXT.md). File layout: [STRUCTURE.md](STRUCTURE.md). Setup, run, and everyday commands: [README.md](README.md).

## 1. High-Level Overview

- **Position lifecycle tracker** (feature: position v2). Consumes **`exchange.position.v2.created`** from exchange-adapter v2 (`PlaceMarketOrder` ACK) as a trigger → inserts the mirror row at once (the event already carries `order_link_id`) + starts the account watcher. Keeps a mirror of positions per account (private WS + REST reconcile), writes every change to PostgreSQL, and publishes **`updated`** / **`closed`** back to Kafka through a transactional outbox. Consumers read only Kafka events.
- **No business API and no gRPC** (ADR-0002) — data flows only through Kafka. The only listener is the health probes `/livez` and `/readyz` (ADR-0004).
- **Stateful by design** — owns position state: mirror + event log + long-lived watchers.
- **Identity v2 only** — `user_id` + `exchange_account` (UUID). Credentials never travel on the wire; they live in memory only to open WS/REST sessions against Bybit.

## 2. Repository Structure

Single package (ADR-0003). One directory per layer under `src/`, each with a layer root module `src/<layer>.rs`.

```text
exchange-process/
├── Cargo.toml                         # single package manifest
├── Dockerfile, Makefile, rust-toolchain.toml
├── config.toml                        # local non-secret settings
├── STRUCTURE.md                       # layout reference
├── src/
│   ├── main.rs                        # calls runtime::run()
│   ├── runtime.rs                     # layer root
│   ├── runtime/                       # config.rs (toml + env precedence), run.rs (composition root)
│   ├── domain.rs                      # layer root
│   ├── domain/                        # position.rs (PositionSnapshot, diff engine with seq dedupe, closed-PnL aggregation in exact Decimal), repo.rs (repository + outbox ports); no I/O
│   ├── application.rs                 # layer root
│   ├── application/                   # ingest.rs (MirrorIngestor: diff -> tx mirror + event row), created.rs (CreatedIngestor: created event -> tx open row + audit + idempotency), ports.rs (KafkaPublisher port), fake_repo.rs (in-memory repository for tests)
│   ├── api.rs                         # layer root
│   ├── api/                           # health.rs: health probes only
│   ├── infrastructure.rs              # layer root
│   ├── infrastructure/
│   │   ├── kafka.rs                   # Kafka consumer session, supervisor, DLQ
│   │   ├── outbox_publisher.rs        # outbox publisher + producer adapter
│   │   ├── created_codec.rs           # created-event codec (fixture-pinned)
│   │   ├── crypto.rs                  # AES-256-GCM credential crypto (key shared with the adapter)
│   │   ├── bybit_ws.rs                # untrusted-input mapping of Bybit position payloads
│   │   ├── watcher.rs, supervisor.rs  # per-account watcher (private WS + periodic REST) and its lifecycle
│   │   └── postgres/                  # pool.rs (search_path=process,exchange,public), position_repo.rs, events_repo.rs, accounts.rs (read-only account source), migrations.rs
│   ├── boundary.rs                    # static layer-boundary test
├── migrations/                        # SQLx stream for the `process` migrator; business tables are written fully qualified into exchange.*
├── third_party/
│   ├── bybit-rs/                      # git submodule: low-level Bybit transport
├── docs/
│   ├── adr/                           # decision records
│   ├── process/                       # workflow docs for the non-request/response flows
├── scripts/
│   └── build-image.sh                 # container image build
└── ARCHITECTURE.md, CONTEXT.md, AGENTS.md, README.md
```

## 3. Dependency Rules

```text
domain < application < { api, infrastructure } < runtime < main
```

- Enforced by `src/boundary.rs` (static test: layers import downward only).
- `domain` has no I/O; PostgreSQL, Kafka, Bybit, and crypto live only in `infrastructure`.

## 4. Conventions

- Bybit WS/REST input is untrusted: mapped to exact decimals + a fixed vocabulary, then seq-deduped, then diffed.
- One DB transaction per change: mirror upsert + event row together.
- **Stored-only** fields (`unrealised_pnl`, `position_value`) are written to the DB but never emitted as events; evented changes only.
- Created-event ingestion is idempotent by `order_link_id` (redelivery is skipped).
- `event_id` is the consumer-side dedupe key. Closed events carry `order_link_id` (attribution rules: ADR-0006).

## 5. Runtime and Data Flow

1. **Boot** — pool (`search_path=process,exchange,public`) → migrations (`process._sqlx_migrations`; tables in `exchange.*` fully-qualified) → created-consumer session + outbox publisher + account supervisor (first sweep immediately) → health listener under one `CancellationToken`.
2. **Created event** → decode (fixture-pinned) → `CreatedIngestor`: idempotent on `order_link_id` → one tx: insert `exchange.positions_v2` + `position_events_v2` (kind=opened, not published — the created topic is already an open event) → ensure watcher (fast path) → commit offset.
3. **Watcher per account** — private WS `position` + `execution` (snapshot at subscribe, push on every order action + ~300ms unrealisedPnl) → map → seq dedupe → diff engine → `MirrorIngestor`: no evented change = mirror update only; evented change = one tx: upsert mirror + `updated` event row.
4. **Reconcile** every `reconcile_secs` — fresh `/v5/position/list` → same pipeline as WS. Mirror open but missing from the list → close from the closed-pnl REST (a close missed during a WS drop never escapes the system). Resweep every `account_resweep_secs` as a safety net for accounts whose event was lost.
5. **Close** — size → 0 (WS or reconcile) → fetch `/v5/position/closed-pnl` (short settle retry; exchange-computed values: Σ closedPnl / Σ(openFee+closeFee) / weighted avg) → one tx: set `closed_at_ms` + closed event row. Ledger not yet available → close with mirror values and mark fallback.
6. **Outbox publisher** — drain `published_at IS NULL` (`FOR UPDATE SKIP LOCKED`, poll 200ms) → Kafka (`acks=all`, key = account_id) → mark rows one by one. A failed publish leaves the row for the next poll.

## 6. Storage and Data Ownership

Shared `exchange` namespace with distinct table owners. Infra-managed `trading_admin` owns schema `exchange`; runtime roles own only their own tables. Canonical version `20261012000002` replaces the explicitly reset DEV stream; unrebaselined ledger history fails closed (ADR-0005).

| Schema | Privilege | Content |
| --- | --- | --- |
| `exchange` | read-write, Process-owned tables only | `positions_v2`, `position_events_v2` |
| `process` | read-write | `_sqlx_migrations` of this migrator |
| `exchange` | read-only, two Adapter-owned tables only | `exchange_accounts_v2`, `exchange_account_credentials_v2` — never written; activity never read |

## 7. External Systems and Trust Boundaries

- **PostgreSQL** — shared with exchange-adapter; access scoped as in § 6.
- **Kafka/Redpanda** — consumes `created`, produces `updated` / `closed` (topics and keys: [docs/process/](docs/process/README.md)).
- **Bybit private WS + REST** — per account, with credentials decrypted in memory only (AES-256-GCM key shared with the adapter by deployment).
- **Health listener** (`HEALTH_ADDR`, default `0.0.0.0:8090`) — the only network listener; no other system.

## 8. Failure Handling

- Wrong event type → DLQ (`created_consumer.dlq`); redelivery of a known `order_link_id` → `AlreadyOpen`, offset committed.
- Publish failure → outbox row stays unpublished, retried next poll; consumers dedupe by `event_id`.
- WS drop → bounded reconnect backoff (`reconnect_backoff_min_ms` .. `reconnect_backoff_max_ms`); reconcile + resweep catch missed closes.
- Closed-pnl record not settled → `close_settle_retry_ms` wait, then close on mirror values with a fallback mark; a closed event with no link → WARN `closed_event_unattributed`.
- Legacy ledger not rebaselined → boot fails with `VersionMissing`.

## 9. Configuration

- `config.toml` (non-secret): `[watcher]` `reconcile_secs` (30), `account_resweep_secs` (60), `reconnect_backoff_min_ms` (500), `reconnect_backoff_max_ms` (30000), `close_settle_retry_ms` (500); `[outbox]` `poll_ms` (200); `[created_consumer]` `group` (`exchange-process-created.v1`), `dlq` (`exchange-process.created-dlq.v1`).
- Environment secrets (`.env.local`): `DATABASE_URL`, `KAFKA_BOOTSTRAP`, `CREDENTIAL_DECRYPT_KEY` + `CREDENTIAL_DECRYPT_KEY_ID` (same values as the adapter's storage key), `HEALTH_ADDR`.
- Precedence: **process environment > `.env.local`**. Config file selected by `EXCHANGE_PROCESS_CONFIG` (default `config.toml`); `make run` sources `.env.local`.

## 10. Build and Deployment

- `make run` → sources `.env.local`, runs with `CONFIG` (default `config.toml`).
- `make image` → `localhost/exchange-process:dev`.
- Bootstrap must provision schemas/grants before the boot migration runs.

## 11. Verification

- `make test` — `cargo test --locked`; all unit tests, offline. No live Kafka/PostgreSQL tests.
- `make lint` — clippy with warnings as errors. `src/boundary.rs` pins the layer rule.

## 13. Related Documents

- Setup, run, and everyday commands: [README.md](README.md)
- Agent rules: [AGENTS.md](AGENTS.md) · Domain terms: [CONTEXT.md](CONTEXT.md) · File layout: [STRUCTURE.md](STRUCTURE.md)
- Decision records: [docs/adr/](docs/adr/) · Workflows: [consume created](docs/process/consume-exchange-adapter.md), [publish position events](docs/process/publish-position-events-v2.md)

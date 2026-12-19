# exchange-process

Position lifecycle tracking v2 — sibling of `order-process` / `strategy-process`.

Consumes `exchange.position.v2.created` (from exchange-adapter) → opens the mirror row at once + watches Bybit per account → writes every change to PostgreSQL → publishes `exchange.position.v2.updated` / `.closed` back to Kafka through a transactional outbox. **No API and no gRPC** — Kafka only + health probes.

Architecture, flows, storage ownership, and failure handling: [ARCHITECTURE.md](ARCHITECTURE.md).

## Quickstart

```sh
cp .env.example .env.local        # fill DATABASE_URL, KAFKA_BOOTSTRAP,
                                  # CREDENTIAL_DECRYPT_KEY(+_ID), HEALTH_ADDR
git submodule update --init       # third_party/bybit-rs
make test                         # all unit tests, offline
make run                          # real run (config.toml + .env.local)
```

`make run` sources `.env.local` (`set -a`) and sets `EXCHANGE_PROCESS_CONFIG=$(CONFIG)` (default `config.toml`). Override with `make run CONFIG=other.toml ENV_FILE=.env.other`.

Bootstrap: the shared `exchange` schema and grants must exist before the boot migration runs. See [ARCHITECTURE.md § 6](ARCHITECTURE.md#6-storage-and-data-ownership) and [ADR-0005](docs/adr/0005-shared-exchange-schema.md).

## Make targets

```sh
make help          # list every target
make fmt / fmt-check / check / lint / test / build
make run           # run locally (loads .env.local)
make image         # build localhost/exchange-process:dev
```

## Health

`GET /livez` → `200 live`; `GET /readyz` → `200 ready` when the DB answers and shutdown has not started (default `0.0.0.0:8090`, `HEALTH_ADDR`).

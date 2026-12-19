# Consumer workflow — exchange-adapter (exchange-process)

Consumer ของ event `exchange.position.v2.created` ที่ exchange-adapter publish — `<service>` ในชื่อไฟล์คือ producer

- **สถานะ:** implemented — adapter เป็น producer เดียวของ topic นี้ตาม topic registry (`crates/api/src/kafka.rs` ฝั่ง adapter); process นี้เป็น consumer เดียวและเปิด mirror row ทันที
- **Implemented in:** [src/infrastructure/kafka.rs](../../src/infrastructure/kafka.rs) (`CreatedHandler`, `session_loop`, `consumer_supervisor`, `KafkaTransport`, `KafkaDlq`), [src/infrastructure/created_codec.rs](../../src/infrastructure/created_codec.rs) (decode), `CreatedIngestor` + repository ใน [src/infrastructure/](../../src/infrastructure/) (persist)
- **Verification:** `#[cfg(test)]` ใน kafka.rs (verdict → commit, wrong event type → DLQ, redelivery → `AlreadyOpen` แล้ว commit) และ codec; unit tests ไม่ใช่หลักฐาน live Kafka/PostgreSQL

## Input contract

| Property | ค่า |
| --- | --- |
| Topic | `exchange.position.v2.created` (`created_consumer.topic`, default `CREATED_TOPIC` ใน [src/runtime/config.rs](../../src/runtime/config.rs)) |
| Message key | `partition_key` ที่ adapter กำหนด (per account) — consumer ไม่อ่าน ไม่ตรวจ |
| Schema | JSON `event_type: "exchange.position.v2.created"`, `account_id`, `order_link_id` และฟิลด์อื่นตาม `decode_created_position`; error แยกเป็น `InvalidJson`, `WrongEventType`, `BadField` |
| Producer | exchange-adapter (transactional outbox ฝั่ง adapter) |
| Consumer group | `created_consumer.group` = `exchange-process-created.v1` ([config.toml](../../config.toml)) |
| DLQ | `created_consumer.dlq` = `exchange-process.created-dlq.v1` |
| Env | `KAFKA_BOOTSTRAP`, `KAFKA_CLIENT_ID` |

## Processing flow

```mermaid
flowchart TD
  A[recv] --> B{payload?}
  B -->|tombstone| A
  B -->|bytes| C{UTF-8 + decode_created_position}
  C -->|error| Q[DLQ reason decode_failed]
  C -->|ok| D[ingest: INSERT positions_v2 + position_events_v2]
  D -->|Inserted / Enriched / AlreadyOpen| W[ensure_watcher account]
  W --> K[commit offset+1 sync]
  D -->|Err| X[EndSession]
  Q -->|send ok| K
  Q -->|send error| R[return Err]
  K -->|commit error| R
  X --> S[supervisor: backoff → session ใหม่]
  R --> S
```

1. `CreatedHandler::handle` decode ก่อนแตะ DB; ทุก decode error รวมเป็น reason คงที่ `decode_failed`
2. `CreatedIngestor::ingest` เปิด transaction เดียวกับ `exchange.positions_v2` + `exchange.position_events_v2`; ผลลัพธ์ `Inserted`, `Enriched` (ซ่อม row ที่เปิดจากทางอื่น) และ `AlreadyOpen` (redelivery) ถือว่าตัดสินแล้ว → commit ได้
3. หลัง commit event สำเร็จ `AccountSupervisor::ensure_watcher(account_id)` spawn watcher ของ account นั้นเป็น fast path; sweep ทุก `watcher.account_resweep_secs` (default 60) เป็น safety net
4. repository error ใด ๆ → `MessageVerdict::EndSession`: session คืน `Ok(())` โดยไม่ commit; `consumer_supervisor` restart หลัง `restart_backoff` แล้ว broker redeliver

## Delivery semantics

- **At-least-once:** `enable.auto.commit = false`, `auto.offset.reset = earliest`, `enable.partition.eof = false`; commit sync ที่ `offset+1` หลัง ingest ตัดสินแล้ว หรือ DLQ ส่งสำเร็จเท่านั้น
- **Ordering:** session เดียว handle ทีละ message; ordering รับประกันเฉพาะ partition ของ key เดียวกัน
- **Tombstone:** ข้ามโดยไม่ commit; commit ของ message ถัดไปครอบ offset นี้
- **Redelivery:** ตายหลัง transaction commit ก่อน offset commit → event เดิมมาอีกครั้ง → `AlreadyOpen` → commit ไม่เขียนซ้ำ ไม่ใช่ exactly-once ระหว่าง DB/Kafka
- **Beat:** `KafkaTransport` เขียน `beat` (unix ms) ทุก `beat_tick` ระหว่าง recv; `/readyz` ใช้ beat นี้ (`consumer.readiness_stale_ms` ประกาศไว้ที่ sidecar config เดียวกัน)

## Retry / DLQ

- decode ไม่ผ่าน → DLQ ด้วย reason คงที่ `decode_failed` แล้ว commit; ไม่มี per-message retry budget
- Envelope จาก `encode_dlq_payload`: JSON valid → splice `{"payload_encoding":"json","payload":<bytes เดิม>}`; ไม่ valid/ไม่ใช่ UTF-8 → `payload_encoding: base64` พร้อม headers `dlq.source-topic`, `dlq.source-partition`, `dlq.source-offset`, `dlq.reason`
- DLQ send ล้มเหลว → session return `Err` พร้อม log `DLQ send failed; restarting session for redelivery — this dead-letter may not be re-sent` แล้ว commit; offset ไม่ขยับ แต่ verdict หลัง redelivery อาจไม่ใช่ DLQ อีก
- ingest error ไม่มี DLQ; retry ผ่าน session restart

## Recovery

- transaction ที่ยังไม่ commit rollback เมื่อ session ถูกทิ้ง ไม่มี partial row
- canonical migration version `20261012000002` ต้อง rebaseline ก่อน boot; ledger เก่า fail closed (`VersionMissing`) ตาม [ADR-0005](../adr/0005-shared-exchange-schema.md)

## Shutdown

[src/runtime/run.rs](../../src/runtime/run.rs) รับ SIGINT/SIGTERM → readiness flag เป็น shutdown → cancel token → `consumer_supervisor` ออกผ่าน `select!` (session future ถูก drop ไม่รอ message boundary) → รอ task ภายใน grace เดียวกับ health server เกินแล้ว `shutdown grace elapsed; aborting remaining tasks`; transaction ที่ commit แล้วแต่ offset ยังไม่ commit ใช้ redelivery + `AlreadyOpen`

## Observability

- **Logs:** `kafka consumer session joined` (topics, group), `position created event ingested` (account_id, order_link_id, outcome), `position created event not UTF-8; DLQ`, `position created event undecodable; DLQ`, `created ingest failed; restarting consumer session`, `kafka consumer session failed; restarting`
- **Health:** [src/api/health.rs](../../src/api/health.rs) `/livez` ไม่แตะ dependency; `/readyz` ต้องไม่ shutdown, beat สด และ DB สำเร็จ — ดูขอบเขตใน [ARCHITECTURE.md](../../ARCHITECTURE.md)
- **Lag:** Kafka lag วัดส่วนที่ยังไม่ commit; backlog หลัง ingest ดู watcher ที่ยังไม่ spawn จาก sweep

## Compatibility

- codec รองรับเฉพาะ `event_type = exchange.position.v2.created`; เปลี่ยน producer contract ต้องปรับ codec + fixture ร่วมกับ adapter
- topic/group/DLQ เปลี่ยนได้จาก config; การเปลี่ยน group เปลี่ยน offset history ไม่ใช่การย้าย state DB

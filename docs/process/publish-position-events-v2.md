# Publish workflow — exchange.position.v2.{updated,closed} (exchange-process)

Producer ของ event ตำแหน่งที่เปลี่ยนหลังเปิด — process นี้เป็นเจ้าของ topic ทุกเลย์ position-v2 ยกเว้น `created` ([src/infrastructure/kafka.rs](../../src/infrastructure/kafka.rs) `KafkaEventPublisher`; `CREATED_TOPIC` เป็นของ exchange-adapter)

- **สถานะ:** implemented — เขียนทุก change ลง PostgreSQL ก่อน แล้ว publish ผ่าน transactional outbox
- **Implemented in:** watcher ใน [src/infrastructure/watcher.rs](../../src/infrastructure/watcher.rs) (เขียน `exchange.position_events_v2` ใน transaction เดียวกับ `exchange.positions_v2`), [src/infrastructure/outbox_publisher.rs](../../src/infrastructure/outbox_publisher.rs) (`OutboxPublisher`), `KafkaEventPublisher` ใน kafka.rs
- **Verification:** unit tests ของ watcher/outbox (topic, key, event_type); ไม่มี test live Kafka

## Output contract

| Property | ค่า |
| --- | --- |
| Topics | `exchange.position.v2.updated`, `exchange.position.v2.closed` |
| Message key | `partition_key` = account (ordering ต่อ account) |
| Schema | JSON มี `event_id`, `event_type` ตรงกับ topic, `account_id`, `order_link_id`, ขนาด/ราคา/`updated_at` — payload เก็บใน outbox row ตอนเขียน DB |
| Producer config | `acks = all`, `client.id = KAFKA_CLIENT_ID` |
| Cadence | `outbox.poll_ms` = 200 ([config.toml](../../config.toml)), claim `CLAIM_BATCH = 50` rows/รอบด้วย `FOR UPDATE SKIP LOCKED` |

## Processing flow

```mermaid
flowchart TD
  A[private WS / REST reconcile] --> B[UPDATE positions_v2 + INSERT position_events_v2 + INSERT outbox]
  B -->|commit| C[OutboxPublisher tick]
  C --> D[claim_pending 50 SKIP LOCKED]
  D --> E[publish ตามลำดับ event]
  E -->|ok| F[mark published → next]
  E -->|error| G[หยุด batch ไม่ mark; tick ถัดไปลองใหม่]
  F --> H{batch หมด?}
  H -->|no| E
  H -->|yes| C
```

1. watcher เขียน outbox row ใน transaction เดียวกับ change ของ position — DB commit คือจุดที่ event เกิด
2. `drain_once` claim แล้ว publish ทีละ row **ตามลำดับ**; failure ตัวแรกหยุด batch เพื่อรักษา ordering ต่อ account (ก่อน throughput)
3. event publish สำเร็จถึง mark published; row ที่ค้างถูก tick ถัดไป retry

## Delivery semantics

- **At-least-once:** row อยู่จนกว่า publish สำเร็จ; ตายหลัง publish ก่อน mark → duplicate ที่ downstream ต้อง dedupe ด้วย `event_id`
- **Ordering:** รับประกันภายใน batch ต่อ partition key; ข้าม batch/instance ไม่รับประกัน
- **Failure:** publish ล้มเหลวไม่ drop และไม่ DLQ — row ค้าง `pending` แล้ว retry ทุก `poll_ms`

## Recovery

- `run_forever` วนตาม `poll_ms`; process restart เริ่มจาก row `pending` ที่เก่าที่สุด
- claim ด้วย `SKIP LOCKED` ทำให้หลาย instance ไม่ชนกัน แต่ ordering ต่อ account อาจสลับระหว่าง instance

## Shutdown

cancel token หยุด `run_forever` หลังรอบปัจจุบัน; row ที่ publish แล้วแต่ยังไม่ mark จะ duplicate หลัง restart

## Observability

- **Logs:** `outbox claim failed`, publish error พร้อม `event_id`; `debug` ระดับ row
- **Backlog:** `exchange.position_events_v2`/outbox rows ที่ยังไม่ published คือ lag ที่วัดได้จาก DB

## Compatibility

- topic และ `event_type` เป็น contract กับ downstream (order-process, OMS); เปลี่ยน schema ต้องเพิ่ม version ใหม่ ไม่แก้ v2 in place

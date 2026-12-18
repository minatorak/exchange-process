# docs/process

เอกสาร workflow ของ process ที่ไม่ใช่ request/response ของ exchange-process — service นี้ไม่มี REST และไม่มี gRPC: Kafka + health probes เท่านั้น

| เอกสาร | ขอบเขต |
| --- | --- |
| [consume-exchange-adapter.md](consume-exchange-adapter.md) | Kafka consumer ของ `exchange.position.v2.created` |
| [publish-position-events-v2.md](publish-position-events-v2.md) | Outbox publisher ของ `exchange.position.v2.updated` / `.closed` |

โครงสร้างและกฎชั้นดู [ARCHITECTURE.md](../../ARCHITECTURE.md)

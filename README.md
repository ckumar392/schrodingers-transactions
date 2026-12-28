# Schrödinger's Transactions

[![CI](https://github.com/ckumar392/schrodingers-transactions/actions/workflows/ci.yml/badge.svg)](https://github.com/ckumar392/schrodingers-transactions/actions/workflows/ci.yml)

A live simulator that shows how "exactly-once" delivery breaks under partial failure, and what actually fixes it.

One order event goes through Kafka and Redis Streams to three consumers. Inject a crash, a dropped message or a timeout retry, and the same event ends up in different states depending on where you look:

| Where you look | What it says |
|----------------|--------------|
| Order DB | created |
| Notification | never sent |
| Analytics | counted twice |
| Kafka | offset committed |
| Redis Stream | still pending |

Every system is telling the truth from where it stands. None of them agree.

![Dashboard showing one event in contradictory states](docs/dashboard.png)

## Quick start

Requires Node 22 or newer.

```bash
npm install
npm start          # dashboard at http://localhost:4000
```

Then, in a second terminal, play the guided tour while you watch the dashboard:

```bash
npm run demo
```

The demo runs each scenario through the server, prints what every system believes next to what the scenario expects, and exits non-zero if anything differs. `npm test` runs the same scenarios headless, plus regression tests.

## Guided tour

The dashboard has a guided tour bar with six scenarios. Each one sets up failures, sends one event and checks the outcome. Run them one at a time or press **Play all**.

| # | Scenario | What happens | What you see |
|---|----------|--------------|--------------|
| 1 | Happy path | No failures | Consistent everywhere |
| 2 | Crash after write | The order service writes the row, then crashes before committing its offset, so Kafka redelivers | Order DB has 2 rows, Kafka says committed |
| 3 | One event, three answers | The notification is dropped, the analytics write times out and is retried | Created, never sent, counted twice, Redis still pending |
| 4 | Slow consumer | The notification service stalls for 4 seconds | The systems disagree for 4 seconds, then converge |
| 5 | Observer effect | Scenario 3, then fix the failures and replay the event | The notification is repaired, but Order DB and Analytics now have duplicates |
| 6 | Idempotent consumers | Scenario 3 plus a crash, with idempotency on, then the same replay | Consistent |

You can also drive it by hand: pick a failure per consumer, create orders, flip idempotency on and off, and replay any event from its detail view.

## What it shows

Brokers can make their own part exactly-once. A Kafka transaction can make "consume, produce, commit" atomic inside Kafka. The trouble starts at the edge, where a consumer writes to a database or sends an email. That side effect and the offset commit are two separate steps, and a failure between them leaves the systems disagreeing.

Scenario 5 is the trap most teams fall into. Replaying an event to repair one consumer redelivers it to every consumer, and the ones that already processed it do it again.

Scenario 6 is what works in practice:

- **At-least-once delivery**: nothing is lost. Offsets are committed and entries acked only after the write, so anything unfinished is redelivered, and a replay recovers a dropped message.
- **Idempotent consumers**: redelivery is harmless. Each consumer records an idempotency key in the same step as its write and skips events it has already applied.

Idempotency alone does not recover a lost message, and redelivery alone creates duplicates. Together they give you effectively-once.

## How it is modelled

Everything runs in one Node process, so there is nothing to install beyond `npm install`. The brokers are simulated, but the parts that matter here follow real semantics:

- **Kafka**: one topic consumed by two consumer groups, `order-svc` and `analytics-svc`. Each group commits its own offset after its write. A replay seeks both groups back to the event's offset.
- **Redis Streams**: one stream consumed by the `notification-svc` group. An entry stays in the pending entries list (PEL) until it is XACKed. A replay claims it again.
- **Consumers**: each consumer has exactly one subscription, so every duplicate you see comes from a failure or a replay, never from wiring.

| Failure | Behaviour |
|---------|-----------|
| `crash_after_write` | The write lands, the consumer dies before committing, the broker redelivers |
| `network_delay` | The write lands 4 seconds late |
| `drop` | The message is lost: no write, no commit |
| `retry_after_timeout` | The write succeeds but the reply times out, so it is retried |

## Project layout

```
server/simulation.js   brokers, consumers, failure injection, idempotency
server/scenarios.js    guided tour scenarios and their expected outcomes
server/index.js        HTTP API and WebSocket updates
public/                dashboard (vanilla JS, no build step)
scripts/demo.js        plays the guided tour against a running server
test/                  node:test suite
```

## API

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/api/state` | Configuration, scenarios and all events with their current truth |
| POST | `/api/events` | Create an order event |
| GET | `/api/events/:id` | One event and what each system believes about it |
| POST | `/api/events/:id/replay` | Replay an event through both brokers |
| POST | `/api/config` | Set `idempotency` and per-service `injection` |
| GET | `/api/scenarios` | List the guided tour scenarios |
| POST | `/api/scenarios/:id/run` | Run a scenario and return expected vs actual |
| POST | `/api/reset` | Clear all events |

Live updates are pushed over a WebSocket at `/ws`. The server listens on `127.0.0.1:4000` by default; set `HOST` and `PORT` to change that. `SIM_TIME_SCALE=0.2` makes every delay five times shorter.

## License

MIT

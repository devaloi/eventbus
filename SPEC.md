# G09: eventbus — Type-Safe In-Process Event Bus

**Catalog ID:** G09 | **Size:** S | **Language:** Go
**Repo name:** `eventbus`
**One-liner:** An in-process publish/subscribe event system with typed events using Go generics, async/sync delivery, middleware, wildcard subscriptions, and event replay.

---

## Why This Stands Out

- **Go generics for typed events** — `Subscribe[UserCreated](bus, handler)` with compile-time type safety
- **Dual delivery modes** — synchronous (blocking) and asynchronous (goroutine-per-subscriber) per subscription
- **Middleware chain** — logging, panic recovery, metrics, custom middleware on publish pipeline
- **Wildcard subscriptions** — `user.*` matches `user.created`, `user.updated`, `user.deleted`
- **Event replay** — configurable ring buffer allows late subscribers to replay recent events
- **Dead letter handling** — failed subscriber deliveries captured with error context for inspection
- **Concurrent-safe** — lock-free design using channels where possible, minimal mutex surface
- **Benchmarks** — throughput tests showing events/sec for sync, async, and wildcard paths

---

## Architecture

```
eventbus/
├── bus.go                     # EventBus struct, New(), Publish(), Close()
├── subscribe.go               # Subscribe[T], Unsubscribe, wildcard matching
├── middleware.go               # Middleware type, Use(), built-in middleware
├── delivery.go                # Sync and async delivery engines
├── replay.go                  # Ring buffer for event history and replay
├── deadletter.go              # Dead letter queue for failed deliveries
├── topic.go                   # Topic parsing, wildcard matching logic
├── errors.go                  # Typed errors: TopicClosed, HandlerPanic, DeliveryFailed
├── options.go                 # Functional options: buffer size, async workers, etc.
├── bus_test.go                # Core publish/subscribe tests
├── subscribe_test.go          # Subscription management, wildcard tests
├── middleware_test.go         # Middleware chain tests
├── delivery_test.go           # Sync vs async delivery tests
├── replay_test.go             # Event history and replay tests
├── deadletter_test.go         # Dead letter tests
├── topic_test.go              # Topic matching: exact, wildcard, edge cases
├── bench_test.go              # Benchmarks: throughput, fanout, wildcard
├── examples/
│   ├── basic/main.go          # Simple pub/sub
│   ├── typed/main.go          # Generic typed events
│   ├── wildcard/main.go       # Wildcard subscriptions
│   └── middleware/main.go     # Middleware chain demo
├── go.mod
├── go.sum
├── Makefile
├── .gitignore
├── .golangci.yml
├── LICENSE
└── README.md
```

---

## Event Flow

```
Publish("user.created", event)
       │
       ▼
  ┌──────────┐
  │Middleware │ → logging → metrics → recovery → next
  └────┬─────┘
       │
       ▼
  ┌──────────┐
  │  Router   │ → match exact subscribers ("user.created")
  │           │ → match wildcard subscribers ("user.*")
  └────┬─────┘
       │
       ├── Sync subscribers: call sequentially, block until done
       ├── Async subscribers: dispatch to worker goroutines
       │
       ▼
  ┌──────────┐
  │  Buffer   │ → store in ring buffer for replay
  └──────────┘
       │
  On handler error:
       ▼
  ┌──────────┐
  │Dead Letter│ → capture event + error + subscriber info
  └──────────┘
```

---

## API Surface

```go
// Create bus
bus := eventbus.New(
    eventbus.WithBufferSize(1000),
    eventbus.WithAsyncWorkers(4),
)
defer bus.Close()

// Typed subscribe (generics)
eventbus.Subscribe[UserCreated](bus, "user.created", func(evt UserCreated) error {
    fmt.Println("user created:", evt.Name)
    return nil
})

// Wildcard subscribe
eventbus.Subscribe[Event](bus, "user.*", func(evt Event) error {
    fmt.Println("user event:", evt.Topic())
    return nil
}, eventbus.Async())

// Publish
eventbus.Publish(bus, "user.created", UserCreated{Name: "alice"})

// Middleware
bus.Use(eventbus.LoggingMiddleware(logger))
bus.Use(eventbus.RecoveryMiddleware())
bus.Use(eventbus.MetricsMiddleware(&stats))

// Replay recent events for late subscriber
eventbus.Replay[UserCreated](bus, "user.created", handler, eventbus.Since(5*time.Minute))

// Inspect dead letters
dead := bus.DeadLetters()
for _, dl := range dead {
    fmt.Printf("topic=%s err=%v\n", dl.Topic, dl.Error)
}
```

### Subscription Options

| Option | Description |
|--------|-------------|
| `Async()` | Deliver via goroutine (non-blocking) |
| `Sync()` | Deliver inline (blocking, default) |
| `Priority(n)` | Subscriber ordering (higher = first) |
| `Once()` | Auto-unsubscribe after first delivery |

### Middleware Interface

```go
type Middleware func(next HandlerFunc) HandlerFunc

type HandlerFunc func(topic string, event any) error
```

---

## Tech Stack

| Component | Choice |
|-----------|--------|
| Language | Go 1.26 |
| Concurrency | channels, sync.RWMutex, sync.WaitGroup |
| Testing | stdlib `testing` + `testing/quick` for property tests |
| Benchmarks | stdlib `testing.B` |
| Linting | golangci-lint |

---

## Phased Build Plan

### Phase 1: Core Pub/Sub

**1.1 — Project setup**
- `go mod init github.com/devaloi/eventbus`
- Create directory structure, Makefile, .gitignore, .golangci.yml
- Add LICENSE (MIT)

**1.2 — Topic matching**
- Topic string type with dot-separated segments
- Exact match: `user.created` matches `user.created`
- Wildcard: `user.*` matches `user.created`, `user.updated` (single segment)
- Double wildcard: `user.#` matches `user.created`, `user.profile.updated` (multi-segment)
- Table-driven tests: exact, wildcard, double-wildcard, no-match, edge cases

**1.3 — Bus core and subscriptions**
- `EventBus` struct: topic→subscriber map, mutex
- `Subscribe[T](bus, topic, handler, opts...)` — generic typed subscription
- `Unsubscribe(id)` — remove by subscription ID
- `Publish(bus, topic, event)` — deliver to matching subscribers
- Subscriber struct: ID, topic pattern, handler, options (sync/async, priority)
- Tests: subscribe, publish, receive, unsubscribe, multiple subscribers

**1.4 — Subscriber priority ordering**
- Subscribers sorted by priority (higher first) within a topic
- On publish: deliver in priority order
- Tests: verify ordering, equal priority stability

### Phase 2: Delivery & Middleware

**2.1 — Sync and async delivery**
- Sync delivery: call handlers sequentially, collect errors
- Async delivery: dispatch each handler to a worker goroutine pool
- Worker pool: configurable size, bounded channel, graceful drain
- Tests: sync blocks until done, async returns immediately, verify delivery

**2.2 — Middleware chain**
- `Use(middleware)` — add to global middleware chain
- Middleware wraps handler: `func(next HandlerFunc) HandlerFunc`
- Built-in: `LoggingMiddleware` (log topic + event type), `RecoveryMiddleware` (catch panics), `MetricsMiddleware` (count events, track latency)
- Middleware applied in registration order (first registered = outermost)
- Tests: middleware ordering, recovery catches panic, logging output, metrics incremented

**2.3 — Error handling and dead letters**
- Handler errors captured (don't stop other subscribers)
- `DeadLetter` struct: topic, event, subscriber ID, error, timestamp
- `DeadLetters() []DeadLetter` — inspect failed deliveries
- Configurable dead letter buffer size (ring buffer, drop oldest)
- Tests: handler returns error → dead letter captured, buffer overflow drops oldest

### Phase 3: Replay & Advanced Features

**3.1 — Event history ring buffer**
- Configurable buffer size (default 1000 events)
- Every published event stored with timestamp
- `Replay[T](bus, topic, handler, opts...)` — replay matching events to handler
- Replay options: `Since(duration)`, `Last(n)`
- Tests: publish N events, replay last M, replay since timestamp, buffer overflow

**3.2 — Subscription lifecycle**
- `Once()` option: auto-unsubscribe after first delivery
- `Close()`: drain async workers, unsubscribe all, close channels
- No goroutine leaks after Close (verify with `runtime.NumGoroutine`)
- Tests: once fires only once, close is clean, no leaked goroutines

### Phase 4: Benchmarks & Polish

**4.1 — Benchmarks**
- `BenchmarkPublishSync` — 1 subscriber, sync delivery
- `BenchmarkPublishAsync` — 1 subscriber, async delivery
- `BenchmarkFanout100` — 100 subscribers, single publish
- `BenchmarkWildcard` — wildcard matching vs exact
- Report: events/sec, allocs/op

**4.2 — Examples**
- `basic/` — simple pub/sub with string events
- `typed/` — generic typed events (UserCreated, OrderPlaced)
- `wildcard/` — wildcard subscriptions with logging
- `middleware/` — full middleware chain with metrics

**4.3 — README**
- Badges, install, quick start
- Event flow diagram (ASCII)
- API reference: Subscribe, Publish, Middleware, Replay, DeadLetters
- Subscription options table
- Benchmark results
- Comparison: when to use this vs channels vs external message brokers

**4.4 — Final checks**
- `go build ./...` clean
- `go test -race ./...` all pass
- `go test -bench=. ./...` benchmarks run
- `golangci-lint run` clean
- Fresh clone → build → test works

---

## Commit Plan

1. `feat: scaffold project with topic matching and tests`
2. `feat: add event bus core with generic typed subscriptions`
3. `feat: add subscriber priority ordering`
4. `feat: add sync and async delivery engines`
5. `feat: add middleware chain with logging, recovery, metrics`
6. `feat: add dead letter queue for failed deliveries`
7. `feat: add event history ring buffer and replay`
8. `feat: add Once subscription and clean Close lifecycle`
9. `test: add benchmarks for publish, fanout, and wildcard`
10. `feat: add examples for basic, typed, wildcard, and middleware`
11. `docs: add README with API reference and benchmarks`
12. `chore: final lint pass and cleanup`

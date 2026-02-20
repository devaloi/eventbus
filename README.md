# eventbus

[![CI](https://github.com/devaloi/eventbus/actions/workflows/ci.yml/badge.svg)](https://github.com/devaloi/eventbus/actions/workflows/ci.yml)

[![Go Reference](https://pkg.go.dev/badge/github.com/devaloi/eventbus.svg)](https://pkg.go.dev/github.com/devaloi/eventbus)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A type-safe, in-process publish/subscribe event bus for Go. Uses generics for compile-time type safety, supports wildcard topic matching, dual sync/async delivery, composable middleware, event replay, and dead letter handling.

## Install

```bash
go get github.com/devaloi/eventbus
```

Requires **Go 1.22+**. Zero external dependencies.

## Quick Start

```go
package main

import (
    "fmt"
    "github.com/devaloi/eventbus"
)

type UserCreated struct {
    Name string
}

func main() {
    bus := eventbus.New()
    defer bus.Close()

    eventbus.Subscribe[UserCreated](bus, "user.created", func(e UserCreated) error {
        fmt.Println("user created:", e.Name)
        return nil
    })

    eventbus.Publish(bus, "user.created", UserCreated{Name: "Alice"})
}
```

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

## API Reference

### Creating a Bus

```go
bus := eventbus.New(
    eventbus.WithBufferSize(1000),    // async channel buffer
    eventbus.WithAsyncWorkers(4),     // worker pool size
    eventbus.WithHistorySize(1000),   // replay ring buffer
    eventbus.WithDeadLetterSize(500), // dead letter capacity
)
defer bus.Close()
```

### Subscribe

```go
// Typed subscription with generics
id := eventbus.Subscribe[UserCreated](bus, "user.created", func(e UserCreated) error {
    fmt.Println(e.Name)
    return nil
})

// Unsubscribe
bus.Unsubscribe(id)
```

### Subscription Options

| Option | Description |
|--------|-------------|
| `Async()` | Deliver via goroutine worker pool (non-blocking) |
| `Sync()` | Deliver inline (blocking, default) |
| `Priority(n)` | Subscriber ordering (higher = first) |
| `Once()` | Auto-unsubscribe after first delivery |

```go
eventbus.Subscribe[Event](bus, "user.*", handler, eventbus.Async(), eventbus.Priority(10))
```

### Publish

```go
err := eventbus.Publish(bus, "user.created", UserCreated{Name: "Alice"})
```

### Topic Matching

| Pattern | Topic | Match |
|---------|-------|-------|
| `user.created` | `user.created` | ✅ Exact |
| `user.*` | `user.created` | ✅ Single-segment wildcard |
| `user.*` | `user.profile.updated` | ❌ |
| `user.#` | `user.profile.updated` | ✅ Multi-segment wildcard |
| `#` | `anything.at.all` | ✅ Matches everything |

### Middleware

```go
type Middleware func(next HandlerFunc) HandlerFunc
type HandlerFunc func(topic string, event any) error
```

Built-in middleware:

```go
bus.Use(eventbus.LoggingMiddleware(os.Stdout))
bus.Use(eventbus.RecoveryMiddleware())

var metrics eventbus.Metrics
bus.Use(eventbus.MetricsMiddleware(&metrics))
fmt.Println("events:", metrics.EventCount.Load())
```

### Event Replay

Late subscribers can replay recent events from the ring buffer:

```go
eventbus.Replay[UserCreated](bus, "user.created", handler, eventbus.Since(5*time.Minute))
eventbus.Replay[UserCreated](bus, "user.created", handler, eventbus.Last(10))
```

### Dead Letters

Failed deliveries are captured for inspection:

```go
for _, dl := range bus.DeadLetters() {
    fmt.Printf("topic=%s err=%v\n", dl.Topic, dl.Error)
}
```

Handler panics are recovered and added to the dead letter queue. One handler's failure never blocks delivery to other subscribers.

## Benchmarks

```
goos: darwin
goarch: arm64
cpu: Apple M2
BenchmarkPublishSync-8            10,280,909    114.5 ns/op    40 B/op    3 allocs/op
BenchmarkPublishAsync-8            3,505,828    343.9 ns/op    40 B/op    3 allocs/op
BenchmarkFanout100-8                 872,018   1358   ns/op  2144 B/op    7 allocs/op
BenchmarkWildcard-8                7,677,420    157.4 ns/op   104 B/op    5 allocs/op
BenchmarkPublishNoSubscribers-8   14,960,082     79.6 ns/op    32 B/op    2 allocs/op
```

## When to Use This

| Scenario | Use |
|----------|-----|
| Same-process event decoupling | ✅ **eventbus** |
| Typed events with compile-time safety | ✅ **eventbus** |
| Cross-service messaging | ❌ Use NATS, Kafka, RabbitMQ |
| Persistent event sourcing | ❌ Use a dedicated event store |
| Simple goroutine communication | ❌ Use Go channels directly |

## Examples

See the [examples/](examples/) directory:

- **[basic](examples/basic/)** — Simple string pub/sub
- **[typed](examples/typed/)** — Generic typed events
- **[wildcard](examples/wildcard/)** — Wildcard topic matching
- **[middleware](examples/middleware/)** — Middleware chain with metrics

## Testing

```bash
make test          # go test -race ./...
make bench         # go test -bench=. -benchmem ./...
make lint          # golangci-lint run
```

## License

[MIT](LICENSE)

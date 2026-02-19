# Build eventbus — Type-Safe In-Process Event Bus

You are building a **portfolio project** for a Senior AI Engineer's public GitHub. It must be impressive, clean, and production-grade. Read these docs before writing any code:

1. **`G09-go-event-bus.md`** — Complete project spec: architecture, phases, generic typed events, middleware chain, wildcard matching, replay buffer, commit plan. This is your primary blueprint. Follow it phase by phase.
2. **`github-portfolio.md`** — Portfolio goals and Definition of Done (Level 1 + Level 2). Understand the quality bar.
3. **`github-portfolio-checklist.md`** — Pre-publish checklist. Every item must pass before you're done.

---

## Instructions

### Read first, build second
Read all three docs completely before writing a single line of code. Understand the typed event system with generics, the topic matching with wildcards, the dual sync/async delivery engines, the middleware chain, and the replay ring buffer.

### Follow the phases in order
The project spec has 4 phases. Do them in order:
1. **Core Pub/Sub** — project setup, topic matching with wildcards, bus struct with generic Subscribe/Publish, subscriber priority ordering
2. **Delivery & Middleware** — sync and async delivery engines, middleware chain (logging, recovery, metrics), dead letter queue
3. **Replay & Advanced** — event history ring buffer, Replay[T] with Since/Last options, Once subscription, clean Close lifecycle
4. **Benchmarks & Polish** — throughput benchmarks, examples, comprehensive README with benchmark results

### Commit frequently
Follow the commit plan in the spec. Use **conventional commits**. Each commit should be a logical unit.

### Quality non-negotiables
- **Go generics are mandatory.** `Subscribe[T]` and `Publish[T]` must use generics. Subscribers receive typed events, not `any`. The type safety is the headline feature.
- **Topic matching with wildcards.** `user.*` matches single-segment wildcards, `user.#` matches multi-segment. This must be well-tested with table-driven tests covering all edge cases.
- **Concurrent safety.** Multiple goroutines publishing and subscribing simultaneously must not race. Run `go test -race` and it must pass clean.
- **No goroutine leaks.** After `Close()`, all worker goroutines must exit. Verify with `runtime.NumGoroutine()` in tests.
- **Middleware is composable.** Middleware wraps handlers. Multiple middleware compose left-to-right. The pattern must match standard Go middleware conventions.
- **Dead letter queue.** Handler errors must not stop delivery to other subscribers. Failed deliveries go to a dead letter buffer for inspection.
- **Benchmarks are real.** Run `go test -bench=.` and report meaningful numbers. Include fanout benchmarks (100 subscribers) and wildcard overhead.
- **Lint clean.** `golangci-lint run` and `go vet` must pass with zero warnings.

### What NOT to do
- Don't use any external event/message library. This IS the event bus, built from scratch.
- Don't use `interface{}` for event types. Use Go generics throughout.
- Don't let one subscriber error crash other subscribers. Isolate failures.
- Don't use unbounded goroutine spawning for async delivery. Use a worker pool with configurable size.
- Don't leave `// TODO` or `// FIXME` comments anywhere.
- Don't skip benchmarks. They demonstrate performance awareness.

---

## GitHub Username

The GitHub username is **devaloi**. For Go module paths, use `github.com/devaloi/eventbus`. All internal imports must use this module path.

## Start

Read the three docs. Then begin Phase 1 from `G09-go-event-bus.md`.

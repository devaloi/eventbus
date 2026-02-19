package eventbus

import (
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

func TestOnceSubscription(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	var count atomic.Int32
	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		count.Add(1)
		return nil
	}, Once())

	_ = Publish(bus, "test", testEvent{Name: "first"})
	_ = Publish(bus, "test", testEvent{Name: "second"})
	_ = Publish(bus, "test", testEvent{Name: "third"})

	if count.Load() != 1 {
		t.Fatalf("expected Once to fire exactly 1 time, got %d", count.Load())
	}
}

func TestOnceWithMultipleSubscribers(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	var onceCount, normalCount atomic.Int32
	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		onceCount.Add(1)
		return nil
	}, Once())
	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		normalCount.Add(1)
		return nil
	})

	_ = Publish(bus, "test", testEvent{Name: "a"})
	_ = Publish(bus, "test", testEvent{Name: "b"})

	if onceCount.Load() != 1 {
		t.Fatalf("once expected 1, got %d", onceCount.Load())
	}
	if normalCount.Load() != 2 {
		t.Fatalf("normal expected 2, got %d", normalCount.Load())
	}
}

func TestCloseIsFinal(t *testing.T) {
	bus := New()
	_ = bus.Close()

	err := Publish(bus, "test", testEvent{Name: "after-close"})
	if err == nil {
		t.Fatal("expected error on publish after close")
	}
}

func TestCloseNoGoroutineLeak(t *testing.T) {
	before := runtime.NumGoroutine()

	bus := New(WithAsyncWorkers(8))
	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		return nil
	}, Async())

	for range 100 {
		_ = Publish(bus, "test", testEvent{Name: "leak-test"})
	}

	_ = bus.Close()

	// Allow goroutines to wind down
	time.Sleep(50 * time.Millisecond)
	after := runtime.NumGoroutine()

	// Allow a small margin for runtime goroutines
	if after > before+2 {
		t.Fatalf("goroutine leak: before=%d after=%d", before, after)
	}
}

func TestCloseIdempotent(t *testing.T) {
	bus := New()
	if err := bus.Close(); err != nil {
		t.Fatalf("first close: %v", err)
	}
	if err := bus.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
}

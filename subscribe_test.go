package eventbus

import (
	"sync/atomic"
	"testing"
	"time"
)

func TestWildcardSubscribe(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	var count atomic.Int32
	Subscribe[testEvent](bus, "user.*", func(_ testEvent) error {
		count.Add(1)
		return nil
	})

	_ = Publish(bus, "user.created", testEvent{Name: "a"})
	_ = Publish(bus, "user.updated", testEvent{Name: "b"})
	_ = Publish(bus, "order.created", testEvent{Name: "c"})

	if count.Load() != 2 {
		t.Fatalf("expected 2 wildcard matches, got %d", count.Load())
	}
}

func TestHashWildcardSubscribe(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	var count atomic.Int32
	Subscribe[testEvent](bus, "user.#", func(_ testEvent) error {
		count.Add(1)
		return nil
	})

	_ = Publish(bus, "user.created", testEvent{Name: "a"})
	_ = Publish(bus, "user.profile.updated", testEvent{Name: "b"})
	_ = Publish(bus, "order.created", testEvent{Name: "c"})

	if count.Load() != 2 {
		t.Fatalf("expected 2 hash wildcard matches, got %d", count.Load())
	}
}

func TestMultipleWildcardSubscribers(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	var exact, wild atomic.Int32
	Subscribe[testEvent](bus, "user.created", func(_ testEvent) error {
		exact.Add(1)
		return nil
	})
	Subscribe[testEvent](bus, "user.*", func(_ testEvent) error {
		wild.Add(1)
		return nil
	})

	_ = Publish(bus, "user.created", testEvent{Name: "a"})
	if exact.Load() != 1 {
		t.Fatalf("exact expected 1, got %d", exact.Load())
	}
	if wild.Load() != 1 {
		t.Fatalf("wild expected 1, got %d", wild.Load())
	}
}

func TestAsyncWildcard(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	var count atomic.Int32
	Subscribe[testEvent](bus, "user.*", func(_ testEvent) error {
		count.Add(1)
		return nil
	}, Async())

	_ = Publish(bus, "user.created", testEvent{Name: "async"})

	deadline := time.After(2 * time.Second)
	for count.Load() == 0 {
		select {
		case <-deadline:
			t.Fatal("async wildcard timed out")
		default:
			time.Sleep(time.Millisecond)
		}
	}
}

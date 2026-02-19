package eventbus

import (
	"sync/atomic"
	"testing"
	"time"
)

type testEvent struct {
	Name string
}

func TestPublishSubscribe(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	var received atomic.Value
	Subscribe[testEvent](bus, "user.created", func(e testEvent) error {
		received.Store(e)
		return nil
	})

	err := Publish(bus, "user.created", testEvent{Name: "alice"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got, ok := received.Load().(testEvent)
	if !ok || got.Name != "alice" {
		t.Fatalf("expected testEvent{Name: alice}, got %v", received.Load())
	}
}

func TestPublishNoSubscribers(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	err := Publish(bus, "user.created", testEvent{Name: "bob"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestMultipleSubscribers(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	var count atomic.Int32
	for range 5 {
		Subscribe[testEvent](bus, "user.created", func(_ testEvent) error {
			count.Add(1)
			return nil
		})
	}

	_ = Publish(bus, "user.created", testEvent{Name: "charlie"})
	if count.Load() != 5 {
		t.Fatalf("expected 5 deliveries, got %d", count.Load())
	}
}

func TestUnsubscribe(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	var count atomic.Int32
	id := Subscribe[testEvent](bus, "user.created", func(_ testEvent) error {
		count.Add(1)
		return nil
	})

	_ = Publish(bus, "user.created", testEvent{Name: "dave"})
	if count.Load() != 1 {
		t.Fatalf("expected 1 delivery, got %d", count.Load())
	}

	bus.Unsubscribe(id)
	_ = Publish(bus, "user.created", testEvent{Name: "eve"})
	if count.Load() != 1 {
		t.Fatalf("expected still 1 delivery after unsub, got %d", count.Load())
	}
}

func TestPublishOnClosedBus(t *testing.T) {
	bus := New()
	_ = bus.Close()

	err := Publish(bus, "user.created", testEvent{Name: "fail"})
	if err == nil {
		t.Fatal("expected error on closed bus")
	}
	if _, ok := err.(*ErrBusClosed); !ok {
		t.Fatalf("expected ErrBusClosed, got %T", err)
	}
}

func TestAsyncDelivery(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	var received atomic.Int32
	Subscribe[testEvent](bus, "user.created", func(_ testEvent) error {
		received.Add(1)
		return nil
	}, Async())

	_ = Publish(bus, "user.created", testEvent{Name: "async"})

	// Wait for async delivery
	deadline := time.After(2 * time.Second)
	for received.Load() == 0 {
		select {
		case <-deadline:
			t.Fatal("async delivery timed out")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	if received.Load() != 1 {
		t.Fatalf("expected 1 async delivery, got %d", received.Load())
	}
}

func TestTypeMismatchIgnored(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	var called atomic.Bool
	Subscribe[string](bus, "test", func(_ string) error {
		called.Store(true)
		return nil
	})

	_ = Publish(bus, "test", 42)
	if called.Load() {
		t.Fatal("handler should not be called for mismatched type")
	}
}

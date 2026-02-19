package eventbus

import (
	"sync/atomic"
	"testing"
	"time"
)

func TestSyncDeliveryBlocks(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	var delivered atomic.Bool
	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		time.Sleep(50 * time.Millisecond)
		delivered.Store(true)
		return nil
	})

	_ = Publish(bus, "test", testEvent{Name: "sync"})
	if !delivered.Load() {
		t.Fatal("sync delivery should block until handler completes")
	}
}

func TestAsyncDeliveryNonBlocking(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	started := make(chan struct{})
	done := make(chan struct{})
	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		close(started)
		time.Sleep(100 * time.Millisecond)
		close(done)
		return nil
	}, Async())

	_ = Publish(bus, "test", testEvent{Name: "async"})

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("async handler did not start")
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("async handler did not finish")
	}
}

func TestAsyncWorkerPool(t *testing.T) {
	bus := New(WithAsyncWorkers(2), WithBufferSize(100))
	defer func() { _ = bus.Close() }()

	var count atomic.Int32
	for range 10 {
		Subscribe[testEvent](bus, "test", func(_ testEvent) error {
			count.Add(1)
			return nil
		}, Async())
	}

	_ = Publish(bus, "test", testEvent{Name: "pool"})

	deadline := time.After(5 * time.Second)
	for count.Load() < 10 {
		select {
		case <-deadline:
			t.Fatalf("expected 10, got %d", count.Load())
		default:
			time.Sleep(time.Millisecond)
		}
	}
}

func TestMixedSyncAsync(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	var syncDone atomic.Bool
	var asyncDone atomic.Int32

	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		syncDone.Store(true)
		return nil
	})

	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		asyncDone.Add(1)
		return nil
	}, Async())

	_ = Publish(bus, "test", testEvent{Name: "mixed"})
	if !syncDone.Load() {
		t.Fatal("sync subscriber should have been called")
	}

	deadline := time.After(2 * time.Second)
	for asyncDone.Load() == 0 {
		select {
		case <-deadline:
			t.Fatal("async delivery timed out")
		default:
			time.Sleep(time.Millisecond)
		}
	}
}

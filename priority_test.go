package eventbus

import (
	"sync"
	"testing"
)

func TestPriorityOrdering(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	var mu sync.Mutex
	var order []string

	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		mu.Lock()
		order = append(order, "low")
		mu.Unlock()
		return nil
	}, Priority(1))

	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		mu.Lock()
		order = append(order, "high")
		mu.Unlock()
		return nil
	}, Priority(10))

	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		mu.Lock()
		order = append(order, "mid")
		mu.Unlock()
		return nil
	}, Priority(5))

	_ = Publish(bus, "test", testEvent{Name: "priority"})

	mu.Lock()
	defer mu.Unlock()

	if len(order) != 3 {
		t.Fatalf("expected 3 deliveries, got %d", len(order))
	}
	if order[0] != "high" || order[1] != "mid" || order[2] != "low" {
		t.Fatalf("expected [high mid low], got %v", order)
	}
}

func TestPriorityStability(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	var mu sync.Mutex
	var order []string

	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		mu.Lock()
		order = append(order, "first")
		mu.Unlock()
		return nil
	}, Priority(5))

	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		mu.Lock()
		order = append(order, "second")
		mu.Unlock()
		return nil
	}, Priority(5))

	_ = Publish(bus, "test", testEvent{Name: "stable"})

	mu.Lock()
	defer mu.Unlock()

	if len(order) != 2 {
		t.Fatalf("expected 2 deliveries, got %d", len(order))
	}
	if order[0] != "first" || order[1] != "second" {
		t.Fatalf("expected [first second] for equal priority, got %v", order)
	}
}

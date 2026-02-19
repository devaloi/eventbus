package eventbus

import (
	"bytes"
	"strings"
	"testing"
)

func TestLoggingMiddleware(t *testing.T) {
	var buf bytes.Buffer
	bus := New()
	defer func() { _ = bus.Close() }()

	bus.Use(LoggingMiddleware(&buf))
	Subscribe[testEvent](bus, "test", func(_ testEvent) error { return nil })

	_ = Publish(bus, "test", testEvent{Name: "log"})

	if !strings.Contains(buf.String(), "topic=test") {
		t.Fatalf("expected log output, got %q", buf.String())
	}
}

func TestRecoveryMiddleware(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	bus.Use(RecoveryMiddleware())

	var called bool
	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		panic("boom")
	})
	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		called = true
		return nil
	})

	err := Publish(bus, "test", testEvent{Name: "panic"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !called {
		t.Fatal("second subscriber should still be called after first panics")
	}
	dls := bus.DeadLetters()
	if len(dls) != 1 {
		t.Fatalf("expected 1 dead letter from panic, got %d", len(dls))
	}
}

func TestMetricsMiddleware(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	var m Metrics
	bus.Use(MetricsMiddleware(&m))
	Subscribe[testEvent](bus, "test", func(_ testEvent) error { return nil })

	for range 5 {
		_ = Publish(bus, "test", testEvent{Name: "count"})
	}

	if m.EventCount.Load() != 5 {
		t.Fatalf("expected 5 events, got %d", m.EventCount.Load())
	}
	if m.TotalLatency.Load() <= 0 {
		t.Fatal("expected positive latency")
	}
}

func TestMiddlewareOrdering(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	var order []string
	bus.Use(func(next HandlerFunc) HandlerFunc {
		return func(topic string, event any) error {
			order = append(order, "first-before")
			err := next(topic, event)
			order = append(order, "first-after")
			return err
		}
	})
	bus.Use(func(next HandlerFunc) HandlerFunc {
		return func(topic string, event any) error {
			order = append(order, "second-before")
			err := next(topic, event)
			order = append(order, "second-after")
			return err
		}
	})

	Subscribe[testEvent](bus, "test", func(_ testEvent) error { return nil })
	_ = Publish(bus, "test", testEvent{Name: "order"})

	expected := []string{"first-before", "second-before", "second-after", "first-after"}
	if len(order) != len(expected) {
		t.Fatalf("expected %v, got %v", expected, order)
	}
	for i, v := range expected {
		if order[i] != v {
			t.Fatalf("at index %d: expected %q, got %q", i, v, order[i])
		}
	}
}

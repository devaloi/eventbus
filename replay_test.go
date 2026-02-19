package eventbus

import (
	"testing"
	"time"
)

func TestReplayLast(t *testing.T) {
	bus := New(WithHistorySize(100))
	defer func() { _ = bus.Close() }()

	for i := range 10 {
		_ = Publish(bus, "test", testEvent{Name: itoa(int64(i))})
	}

	var replayed []testEvent
	Replay[testEvent](bus, "test", func(e testEvent) error {
		replayed = append(replayed, e)
		return nil
	}, Last(3))

	if len(replayed) != 3 {
		t.Fatalf("expected 3 replayed events, got %d", len(replayed))
	}
	if replayed[0].Name != "7" || replayed[2].Name != "9" {
		t.Fatalf("expected [7 8 9], got %v", replayed)
	}
}

func TestReplaySince(t *testing.T) {
	bus := New(WithHistorySize(100))
	defer func() { _ = bus.Close() }()

	_ = Publish(bus, "test", testEvent{Name: "old"})
	time.Sleep(50 * time.Millisecond)
	_ = Publish(bus, "test", testEvent{Name: "recent"})

	var replayed []testEvent
	Replay[testEvent](bus, "test", func(e testEvent) error {
		replayed = append(replayed, e)
		return nil
	}, Since(30*time.Millisecond))

	if len(replayed) != 1 {
		t.Fatalf("expected 1 recent event, got %d", len(replayed))
	}
	if replayed[0].Name != "recent" {
		t.Fatalf("expected 'recent', got %q", replayed[0].Name)
	}
}

func TestReplayTopicFilter(t *testing.T) {
	bus := New(WithHistorySize(100))
	defer func() { _ = bus.Close() }()

	_ = Publish(bus, "user.created", testEvent{Name: "user"})
	_ = Publish(bus, "order.created", testEvent{Name: "order"})
	_ = Publish(bus, "user.updated", testEvent{Name: "update"})

	var replayed []testEvent
	Replay[testEvent](bus, "user.*", func(e testEvent) error {
		replayed = append(replayed, e)
		return nil
	})

	if len(replayed) != 2 {
		t.Fatalf("expected 2 user events, got %d", len(replayed))
	}
}

func TestReplayBufferOverflow(t *testing.T) {
	bus := New(WithHistorySize(5))
	defer func() { _ = bus.Close() }()

	for i := range 10 {
		_ = Publish(bus, "test", testEvent{Name: itoa(int64(i))})
	}

	var replayed []testEvent
	Replay[testEvent](bus, "test", func(e testEvent) error {
		replayed = append(replayed, e)
		return nil
	})

	if len(replayed) != 5 {
		t.Fatalf("expected 5 events (buffer size), got %d", len(replayed))
	}
	if replayed[0].Name != "5" {
		t.Fatalf("expected oldest to be '5', got %q", replayed[0].Name)
	}
}

func TestReplayAll(t *testing.T) {
	bus := New(WithHistorySize(100))
	defer func() { _ = bus.Close() }()

	for i := range 5 {
		_ = Publish(bus, "test", testEvent{Name: itoa(int64(i))})
	}

	var replayed []testEvent
	Replay[testEvent](bus, "test", func(e testEvent) error {
		replayed = append(replayed, e)
		return nil
	})

	if len(replayed) != 5 {
		t.Fatalf("expected 5 replayed events, got %d", len(replayed))
	}
}

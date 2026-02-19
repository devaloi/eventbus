package eventbus

import (
	"errors"
	"testing"
)

func TestDeadLetterOnError(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		return errors.New("handler failed")
	})

	_ = Publish(bus, "test", testEvent{Name: "fail"})

	dls := bus.DeadLetters()
	if len(dls) != 1 {
		t.Fatalf("expected 1 dead letter, got %d", len(dls))
	}
	if dls[0].Topic != "test" {
		t.Fatalf("expected topic 'test', got %q", dls[0].Topic)
	}
	if dls[0].Error == nil || dls[0].Error.Error() != "handler failed" {
		t.Fatalf("unexpected error: %v", dls[0].Error)
	}
}

func TestDeadLetterOnPanic(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		panic("explode")
	})

	_ = Publish(bus, "test", testEvent{Name: "panic"})

	dls := bus.DeadLetters()
	if len(dls) != 1 {
		t.Fatalf("expected 1 dead letter from panic, got %d", len(dls))
	}
	var panicErr *ErrHandlerPanic
	if !errors.As(dls[0].Error, &panicErr) {
		t.Fatalf("expected ErrHandlerPanic, got %T", dls[0].Error)
	}
}

func TestDeadLetterDoesNotStopOthers(t *testing.T) {
	bus := New()
	defer func() { _ = bus.Close() }()

	var called bool
	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		return errors.New("fail")
	})
	Subscribe[testEvent](bus, "test", func(_ testEvent) error {
		called = true
		return nil
	})

	_ = Publish(bus, "test", testEvent{Name: "continue"})

	if !called {
		t.Fatal("second subscriber should still be called")
	}
	dls := bus.DeadLetters()
	if len(dls) != 1 {
		t.Fatalf("expected 1 dead letter, got %d", len(dls))
	}
}

func TestDeadLetterBufferOverflow(t *testing.T) {
	bus := New(WithDeadLetterSize(3))
	defer func() { _ = bus.Close() }()

	Subscribe[testEvent](bus, "test", func(e testEvent) error {
		return errors.New(e.Name)
	})

	for i := range 5 {
		_ = Publish(bus, "test", testEvent{Name: itoa(int64(i))})
	}

	dls := bus.DeadLetters()
	if len(dls) != 3 {
		t.Fatalf("expected 3 dead letters (capped), got %d", len(dls))
	}
	// Should have the last 3 (2, 3, 4)
	if dls[0].Error.Error() != "2" {
		t.Fatalf("expected oldest to be '2', got %q", dls[0].Error.Error())
	}
	if dls[2].Error.Error() != "4" {
		t.Fatalf("expected newest to be '4', got %q", dls[2].Error.Error())
	}
}

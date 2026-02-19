package eventbus

import (
	"testing"
)

func BenchmarkPublishSync(b *testing.B) {
	bus := New()
	defer func() { _ = bus.Close() }()

	Subscribe[testEvent](bus, "bench", func(_ testEvent) error {
		return nil
	})

	evt := testEvent{Name: "bench"}
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_ = Publish(bus, "bench", evt)
	}
}

func BenchmarkPublishAsync(b *testing.B) {
	bus := New(WithAsyncWorkers(4), WithBufferSize(4096))
	defer func() { _ = bus.Close() }()

	Subscribe[testEvent](bus, "bench", func(_ testEvent) error {
		return nil
	}, Async())

	evt := testEvent{Name: "bench"}
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_ = Publish(bus, "bench", evt)
	}
}

func BenchmarkFanout100(b *testing.B) {
	bus := New()
	defer func() { _ = bus.Close() }()

	for range 100 {
		Subscribe[testEvent](bus, "bench", func(_ testEvent) error {
			return nil
		})
	}

	evt := testEvent{Name: "bench"}
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_ = Publish(bus, "bench", evt)
	}
}

func BenchmarkWildcard(b *testing.B) {
	bus := New()
	defer func() { _ = bus.Close() }()

	Subscribe[testEvent](bus, "user.*", func(_ testEvent) error {
		return nil
	})

	evt := testEvent{Name: "bench"}
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_ = Publish(bus, "user.created", evt)
	}
}

func BenchmarkPublishNoSubscribers(b *testing.B) {
	bus := New()
	defer func() { _ = bus.Close() }()

	evt := testEvent{Name: "bench"}
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_ = Publish(bus, "bench", evt)
	}
}

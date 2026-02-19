package eventbus

import (
	"fmt"
	"io"
	"sync/atomic"
	"time"
)

// Middleware wraps a HandlerFunc, returning a new HandlerFunc.
type Middleware func(next HandlerFunc) HandlerFunc

// Use adds middleware to the bus. Middleware is applied in registration order
// (first registered = outermost wrapper).
func (b *EventBus) Use(mw Middleware) {
	b.mu.Lock()
	b.middlewares = append(b.middlewares, mw)
	b.mu.Unlock()
}

func (b *EventBus) buildChain(final HandlerFunc) HandlerFunc {
	b.mu.RLock()
	mws := make([]Middleware, len(b.middlewares))
	copy(mws, b.middlewares)
	b.mu.RUnlock()

	h := final
	for i := len(mws) - 1; i >= 0; i-- {
		h = mws[i](h)
	}
	return h
}

// LoggingMiddleware logs each publish to the given writer.
func LoggingMiddleware(w io.Writer) Middleware {
	return func(next HandlerFunc) HandlerFunc {
		return func(topic string, event any) error {
			_, _ = fmt.Fprintf(w, "eventbus: publish topic=%s type=%T\n", topic, event)
			return next(topic, event)
		}
	}
}

// RecoveryMiddleware recovers from panics in downstream handlers and
// converts them to errors.
func RecoveryMiddleware() Middleware {
	return func(next HandlerFunc) HandlerFunc {
		return func(topic string, event any) (err error) {
			defer func() {
				if r := recover(); r != nil {
					err = &ErrHandlerPanic{Topic: topic, Value: r}
				}
			}()
			return next(topic, event)
		}
	}
}

// Metrics holds event bus metrics collected by MetricsMiddleware.
type Metrics struct {
	EventCount   atomic.Int64
	TotalLatency atomic.Int64
}

// MetricsMiddleware counts events and tracks total latency in nanoseconds.
func MetricsMiddleware(m *Metrics) Middleware {
	return func(next HandlerFunc) HandlerFunc {
		return func(topic string, event any) error {
			start := time.Now()
			err := next(topic, event)
			m.TotalLatency.Add(int64(time.Since(start)))
			m.EventCount.Add(1)
			return err
		}
	}
}

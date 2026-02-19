package eventbus

import (
	"sync"
	"sync/atomic"
)

// HandlerFunc is the raw handler type used internally and in middleware.
type HandlerFunc func(topic string, event any) error

// subscriber represents a single subscription.
type subscriber struct {
	id       string
	pattern  string
	handler  HandlerFunc
	async    bool
	priority int
	once     bool
	fired    atomic.Bool
}

// EventBus is a concurrent-safe in-process event bus supporting typed
// subscriptions, wildcard topics, middleware, and event replay.
type EventBus struct {
	mu          sync.RWMutex
	subscribers []*subscriber
	nextID      atomic.Int64
	closed      atomic.Bool
	config      busConfig
	middlewares []Middleware

	// async delivery
	workCh chan asyncWork
	wg     sync.WaitGroup

	// dead letters
	dlMu        sync.Mutex
	deadLetters []DeadLetter

	// event history
	histMu  sync.Mutex
	history []historyEntry
	histPos int
	histLen int
}

type asyncWork struct {
	topic string
	event any
	sub   *subscriber
}

// New creates a new EventBus with the given options.
func New(opts ...Option) *EventBus {
	cfg := defaultConfig()
	for _, o := range opts {
		o(&cfg)
	}
	b := &EventBus{
		config:      cfg,
		deadLetters: make([]DeadLetter, 0, cfg.deadLetterSize),
		history:     make([]historyEntry, cfg.historySize),
	}
	b.workCh = make(chan asyncWork, cfg.bufferSize)
	for range cfg.asyncWorkers {
		b.wg.Add(1)
		go b.asyncWorker()
	}
	return b
}

func (b *EventBus) asyncWorker() {
	defer b.wg.Done()
	for w := range b.workCh {
		b.deliverOne(w.topic, w.event, w.sub)
	}
}

func (b *EventBus) deliverOne(topic string, event any, s *subscriber) {
	defer func() {
		if r := recover(); r != nil {
			b.addDeadLetter(topic, event, s.id, &ErrHandlerPanic{
				Topic:        topic,
				SubscriberID: s.id,
				Value:        r,
			})
		}
	}()
	err := s.handler(topic, event)
	if err != nil {
		b.addDeadLetter(topic, event, s.id, err)
	}
}

func (b *EventBus) nextSubscriberID() string {
	n := b.nextID.Add(1)
	return "sub-" + itoa(n)
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	buf := [20]byte{}
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

// publish delivers an event to all matching subscribers.
func (b *EventBus) publish(topic string, event any) error {
	if b.closed.Load() {
		return &ErrBusClosed{Topic: topic}
	}

	handler := b.buildChain(func(t string, e any) error {
		b.mu.RLock()
		matches := b.matchSubscribers(t)
		b.mu.RUnlock()

		var toRemove []string
		for _, s := range matches {
			if s.once {
				if !s.fired.CompareAndSwap(false, true) {
					continue
				}
				toRemove = append(toRemove, s.id)
			}
			if s.async {
				b.workCh <- asyncWork{topic: t, event: e, sub: s}
			} else {
				b.deliverOne(t, e, s)
			}
		}
		if len(toRemove) > 0 {
			b.removeSubscribers(toRemove)
		}
		return nil
	})

	b.recordHistory(topic, event)
	return handler(topic, event)
}

func (b *EventBus) matchSubscribers(topic string) []*subscriber {
	var matched []*subscriber
	for _, s := range b.subscribers {
		if TopicMatch(s.pattern, topic) {
			matched = append(matched, s)
		}
	}
	return matched
}

func (b *EventBus) removeSubscribers(ids []string) {
	idSet := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		idSet[id] = struct{}{}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, s := range b.subscribers {
		if _, ok := idSet[s.id]; !ok {
			b.subscribers[n] = s
			n++
		}
	}
	// Clear references to allow GC
	for i := n; i < len(b.subscribers); i++ {
		b.subscribers[i] = nil
	}
	b.subscribers = b.subscribers[:n]
}

// Unsubscribe removes a subscription by ID.
func (b *EventBus) Unsubscribe(id string) {
	b.removeSubscribers([]string{id})
}

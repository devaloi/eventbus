package eventbus

import "sort"

// Subscribe registers a typed handler for a topic pattern. Returns a
// subscription ID that can be used with Unsubscribe.
func Subscribe[T any](bus *EventBus, pattern string, handler func(T) error, opts ...SubscribeOption) string {
	cfg := subConfig{}
	for _, o := range opts {
		o(&cfg)
	}

	s := &subscriber{
		id:       bus.nextSubscriberID(),
		pattern:  pattern,
		async:    cfg.async,
		priority: cfg.priority,
		once:     cfg.once,
		handler: func(_ string, event any) error {
			typed, ok := event.(T)
			if !ok {
				return nil
			}
			return handler(typed)
		},
	}

	bus.mu.Lock()
	bus.subscribers = append(bus.subscribers, s)
	sort.SliceStable(bus.subscribers, func(i, j int) bool {
		return bus.subscribers[i].priority > bus.subscribers[j].priority
	})
	bus.mu.Unlock()
	return s.id
}

// Publish sends a typed event to all subscribers matching the topic.
func Publish[T any](bus *EventBus, topic string, event T) error {
	return bus.publish(topic, event)
}

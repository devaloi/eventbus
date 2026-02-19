package eventbus

import "time"

type historyEntry struct {
	topic     string
	event     any
	timestamp time.Time
}

// ReplayOption configures replay behavior.
type ReplayOption func(*replayConfig)

type replayConfig struct {
	since    time.Duration
	last     int
	useSince bool
	useLast  bool
}

// Since replays events published within the given duration.
func Since(d time.Duration) ReplayOption {
	return func(c *replayConfig) {
		c.since = d
		c.useSince = true
	}
}

// Last replays the last n matching events.
func Last(n int) ReplayOption {
	return func(c *replayConfig) {
		c.last = n
		c.useLast = true
	}
}

func (b *EventBus) recordHistory(topic string, event any) {
	b.histMu.Lock()
	defer b.histMu.Unlock()
	entry := historyEntry{
		topic:     topic,
		event:     event,
		timestamp: time.Now(),
	}
	b.history[b.histPos] = entry
	b.histPos = (b.histPos + 1) % len(b.history)
	if b.histLen < len(b.history) {
		b.histLen++
	}
}

func (b *EventBus) getHistory() []historyEntry {
	b.histMu.Lock()
	defer b.histMu.Unlock()
	result := make([]historyEntry, 0, b.histLen)
	size := len(b.history)
	start := (b.histPos - b.histLen + size) % size
	for i := range b.histLen {
		idx := (start + i) % size
		result = append(result, b.history[idx])
	}
	return result
}

// Replay delivers matching historical events to the handler.
func Replay[T any](bus *EventBus, pattern string, handler func(T) error, opts ...ReplayOption) {
	cfg := replayConfig{}
	for _, o := range opts {
		o(&cfg)
	}

	entries := bus.getHistory()
	now := time.Now()
	var filtered []historyEntry
	for _, e := range entries {
		if !TopicMatch(pattern, e.topic) {
			continue
		}
		if cfg.useSince && now.Sub(e.timestamp) > cfg.since {
			continue
		}
		filtered = append(filtered, e)
	}

	if cfg.useLast && len(filtered) > cfg.last {
		filtered = filtered[len(filtered)-cfg.last:]
	}

	for _, e := range filtered {
		if typed, ok := e.event.(T); ok {
			_ = handler(typed)
		}
	}
}

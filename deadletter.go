package eventbus

import "time"

// DeadLetter represents a failed event delivery.
type DeadLetter struct {
	Topic        string
	Event        any
	SubscriberID string
	Error        error
	Timestamp    time.Time
}

// DeadLetters returns a copy of all dead letters.
func (b *EventBus) DeadLetters() []DeadLetter {
	b.dlMu.Lock()
	defer b.dlMu.Unlock()
	out := make([]DeadLetter, len(b.deadLetters))
	copy(out, b.deadLetters)
	return out
}

func (b *EventBus) addDeadLetter(topic string, event any, subID string, err error) {
	dl := DeadLetter{
		Topic:        topic,
		Event:        event,
		SubscriberID: subID,
		Error:        err,
		Timestamp:    time.Now(),
	}
	b.dlMu.Lock()
	defer b.dlMu.Unlock()
	if len(b.deadLetters) >= b.config.deadLetterSize {
		copy(b.deadLetters, b.deadLetters[1:])
		b.deadLetters[len(b.deadLetters)-1] = dl
	} else {
		b.deadLetters = append(b.deadLetters, dl)
	}
}

package eventbus

import "fmt"

// ErrBusClosed is returned when publishing to a closed bus.
type ErrBusClosed struct {
	Topic string
}

func (e *ErrBusClosed) Error() string {
	return fmt.Sprintf("eventbus: bus is closed, cannot publish to %q", e.Topic)
}

// ErrHandlerPanic wraps a panic recovered during handler execution.
type ErrHandlerPanic struct {
	Topic        string
	SubscriberID string
	Value        any
}

func (e *ErrHandlerPanic) Error() string {
	return fmt.Sprintf("eventbus: handler panic on topic %q subscriber %q: %v", e.Topic, e.SubscriberID, e.Value)
}

// ErrDeliveryFailed indicates a handler returned an error.
type ErrDeliveryFailed struct {
	Topic        string
	SubscriberID string
	Err          error
}

func (e *ErrDeliveryFailed) Error() string {
	return fmt.Sprintf("eventbus: delivery failed on topic %q subscriber %q: %v", e.Topic, e.SubscriberID, e.Err)
}

func (e *ErrDeliveryFailed) Unwrap() error {
	return e.Err
}

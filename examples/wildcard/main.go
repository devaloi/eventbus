package main

import (
	"fmt"

	"github.com/devaloi/eventbus"
)

type Event struct {
	Action string
	Data   string
}

func main() {
	bus := eventbus.New()
	defer bus.Close()

	// Single-segment wildcard: matches user.created, user.updated, etc.
	eventbus.Subscribe[Event](bus, "user.*", func(e Event) error {
		fmt.Printf("[user.*] action=%s data=%s\n", e.Action, e.Data)
		return nil
	})

	// Multi-segment wildcard: matches order.created, order.item.added, etc.
	eventbus.Subscribe[Event](bus, "order.#", func(e Event) error {
		fmt.Printf("[order.#] action=%s data=%s\n", e.Action, e.Data)
		return nil
	})

	eventbus.Publish(bus, "user.created", Event{Action: "created", Data: "alice"})
	eventbus.Publish(bus, "user.updated", Event{Action: "updated", Data: "alice"})
	eventbus.Publish(bus, "order.created", Event{Action: "created", Data: "ORD-001"})
	eventbus.Publish(bus, "order.item.added", Event{Action: "item.added", Data: "SKU-42"})
}

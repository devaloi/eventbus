// Package main demonstrates typed event subscriptions using Go generics.
package main

import (
	"fmt"

	"github.com/devaloi/eventbus"
)

// UserCreated represents a user creation event.
type UserCreated struct {
	Name  string
	Email string
}

// OrderPlaced represents an order placement event.
type OrderPlaced struct {
	OrderID string
	Amount  float64
}

func main() {
	bus := eventbus.New()
	defer func() { _ = bus.Close() }()

	eventbus.Subscribe[UserCreated](bus, "user.created", func(e UserCreated) error {
		fmt.Printf("new user: %s (%s)\n", e.Name, e.Email)
		return nil
	})

	eventbus.Subscribe[OrderPlaced](bus, "order.placed", func(e OrderPlaced) error {
		fmt.Printf("order %s: $%.2f\n", e.OrderID, e.Amount)
		return nil
	})

	_ = eventbus.Publish(bus, "user.created", UserCreated{Name: "Alice", Email: "alice@example.com"})
	_ = eventbus.Publish(bus, "order.placed", OrderPlaced{OrderID: "ORD-001", Amount: 99.99})
}

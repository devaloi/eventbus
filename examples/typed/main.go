package main

import (
	"fmt"

	"github.com/devaloi/eventbus"
)

type UserCreated struct {
	Name  string
	Email string
}

type OrderPlaced struct {
	OrderID string
	Amount  float64
}

func main() {
	bus := eventbus.New()
	defer bus.Close()

	eventbus.Subscribe[UserCreated](bus, "user.created", func(e UserCreated) error {
		fmt.Printf("new user: %s (%s)\n", e.Name, e.Email)
		return nil
	})

	eventbus.Subscribe[OrderPlaced](bus, "order.placed", func(e OrderPlaced) error {
		fmt.Printf("order %s: $%.2f\n", e.OrderID, e.Amount)
		return nil
	})

	eventbus.Publish(bus, "user.created", UserCreated{Name: "Alice", Email: "alice@example.com"})
	eventbus.Publish(bus, "order.placed", OrderPlaced{OrderID: "ORD-001", Amount: 99.99})
}

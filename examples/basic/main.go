// Package main demonstrates basic eventbus pub/sub usage.
package main

import (
	"fmt"

	"github.com/devaloi/eventbus"
)

func main() {
	bus := eventbus.New()
	defer func() { _ = bus.Close() }()

	eventbus.Subscribe[string](bus, "greet", func(msg string) error {
		fmt.Println("received:", msg)
		return nil
	})

	_ = eventbus.Publish(bus, "greet", "hello world")
	_ = eventbus.Publish(bus, "greet", "goodbye world")
}

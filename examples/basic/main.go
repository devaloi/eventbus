package main

import (
	"fmt"

	"github.com/devaloi/eventbus"
)

func main() {
	bus := eventbus.New()
	defer bus.Close()

	eventbus.Subscribe[string](bus, "greet", func(msg string) error {
		fmt.Println("received:", msg)
		return nil
	})

	eventbus.Publish(bus, "greet", "hello world")
	eventbus.Publish(bus, "greet", "goodbye world")
}

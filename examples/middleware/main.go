// Package main demonstrates the middleware chain with metrics.
package main

import (
	"fmt"
	"os"

	"github.com/devaloi/eventbus"
)

func main() {
	bus := eventbus.New()
	defer func() { _ = bus.Close() }()

	// Add middleware chain
	bus.Use(eventbus.LoggingMiddleware(os.Stdout))
	bus.Use(eventbus.RecoveryMiddleware())

	var metrics eventbus.Metrics
	bus.Use(eventbus.MetricsMiddleware(&metrics))

	eventbus.Subscribe[string](bus, "demo", func(msg string) error {
		fmt.Println("handler:", msg)
		return nil
	})

	_ = eventbus.Publish(bus, "demo", "first event")
	_ = eventbus.Publish(bus, "demo", "second event")

	fmt.Printf("\nmetrics: events=%d\n", metrics.EventCount.Load())
}

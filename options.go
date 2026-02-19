package eventbus

// Option configures the EventBus.
type Option func(*busConfig)

type busConfig struct {
	asyncWorkers    int
	bufferSize      int
	deadLetterSize  int
	historySize     int
}

func defaultConfig() busConfig {
	return busConfig{
		asyncWorkers:   4,
		bufferSize:     256,
		deadLetterSize: 1000,
		historySize:    1000,
	}
}

// WithAsyncWorkers sets the number of goroutine workers for async delivery.
func WithAsyncWorkers(n int) Option {
	return func(c *busConfig) {
		if n > 0 {
			c.asyncWorkers = n
		}
	}
}

// WithBufferSize sets the channel buffer size for async delivery.
func WithBufferSize(n int) Option {
	return func(c *busConfig) {
		if n > 0 {
			c.bufferSize = n
		}
	}
}

// WithDeadLetterSize sets the maximum number of dead letters retained.
func WithDeadLetterSize(n int) Option {
	return func(c *busConfig) {
		if n > 0 {
			c.deadLetterSize = n
		}
	}
}

// WithHistorySize sets the event history ring buffer size.
func WithHistorySize(n int) Option {
	return func(c *busConfig) {
		if n > 0 {
			c.historySize = n
		}
	}
}

// SubscribeOption configures a subscription.
type SubscribeOption func(*subConfig)

type subConfig struct {
	async    bool
	priority int
	once     bool
}

// Async makes the subscription receive events asynchronously.
func Async() SubscribeOption {
	return func(c *subConfig) {
		c.async = true
	}
}

// Sync makes the subscription receive events synchronously (default).
func Sync() SubscribeOption {
	return func(c *subConfig) {
		c.async = false
	}
}

// Priority sets subscriber ordering. Higher priority subscribers receive events first.
func Priority(n int) SubscribeOption {
	return func(c *subConfig) {
		c.priority = n
	}
}

// Once makes the subscriber auto-unsubscribe after the first delivery.
func Once() SubscribeOption {
	return func(c *subConfig) {
		c.once = true
	}
}

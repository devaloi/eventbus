package eventbus

// Middleware wraps a HandlerFunc, returning a new HandlerFunc.
type Middleware func(next HandlerFunc) HandlerFunc

// Use adds middleware to the bus. Middleware is applied in registration order
// (first registered = outermost wrapper).
func (b *EventBus) Use(mw Middleware) {
	b.mu.Lock()
	b.middlewares = append(b.middlewares, mw)
	b.mu.Unlock()
}

func (b *EventBus) buildChain(final HandlerFunc) HandlerFunc {
	b.mu.RLock()
	mws := make([]Middleware, len(b.middlewares))
	copy(mws, b.middlewares)
	b.mu.RUnlock()

	h := final
	for i := len(mws) - 1; i >= 0; i-- {
		h = mws[i](h)
	}
	return h
}

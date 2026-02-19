package eventbus

// Close shuts down the event bus, draining async workers and cleaning up.
func (b *EventBus) Close() error {
	if !b.closed.CompareAndSwap(false, true) {
		return nil
	}
	close(b.workCh)
	b.wg.Wait()
	b.mu.Lock()
	b.subscribers = nil
	b.mu.Unlock()
	return nil
}

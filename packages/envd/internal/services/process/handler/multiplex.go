package handler

import (
	"sync"
	"sync/atomic"
)

// MultiplexedChannel fans out values written to Source to every subscriber
// obtained via Fork. Each subscriber send is guarded by a done channel so
// a cancelled consumer can never wedge the fan-out loop.
//
// When no subscribers are connected, the fan-out loop blocks instead of
// draining Source.  This lets the Source buffer fill up and back-pressure
// the producer through the pipe.
type MultiplexedChannel[T any] struct {
	Source chan T

	mu       sync.RWMutex
	channels []*subscriber[T]
	exited   atomic.Bool

	subMu     sync.Mutex
	subSignal chan struct{} // closed+recreated on subscriber list change
	closed    atomic.Bool   // true after CloseSource
}

type subscriber[T any] struct {
	ch   chan T
	done chan struct{}
	once sync.Once
}

// cancel marks the subscriber as gone. Idempotent and non-blocking.
func (s *subscriber[T]) cancel() {
	s.once.Do(func() {
		close(s.done)
	})
}

// isCancelled reports whether cancel has been called.
func (s *subscriber[T]) isCancelled() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

func NewMultiplexedChannel[T any](buffer int) *MultiplexedChannel[T] {
	c := &MultiplexedChannel[T]{
		Source:    make(chan T, buffer),
		subSignal: make(chan struct{}),
	}

	go c.run()

	return c
}

// run is the fan-out loop. It delivers each Source value to every live
// subscriber and closes all consumer channels when Source is closed.
//
// When no active subscribers remain after delivering a value, run
// stops consuming from Source until a subscriber appears.  This lets
// Source fill up, which back-pressures the reader goroutine, which
// in turn back-pressures the child process through the pipe.
func (c *MultiplexedChannel[T]) run() {
	for {
		// Wait for either a value from Source or a subscriber to appear.
		v, ok := c.receiveWhenReady()
		if !ok {
			break
		}

		c.mu.RLock()
		subs := c.channels
		c.mu.RUnlock()

		for _, s := range subs {
			// Skip already-cancelled subscribers.
			if s.isCancelled() {
				continue
			}

			select {
			case s.ch <- v:
			case <-s.done:
			}
		}
	}

	c.exited.Store(true)

	// Close all remaining consumer channels so `for range` loops exit.
	c.mu.Lock()
	for _, s := range c.channels {
		s.once.Do(func() {
			close(s.done)
			close(s.ch)
		})
	}
	c.channels = nil
	c.mu.Unlock()
}

// receiveWhenReady reads the next value from Source, but only when at
// least one active subscriber exists.  When there are no subscribers
// it stops consuming so Source fills up and back-pressures the
// producer.  Returns (zero, false) when Source is closed.
//
// Callers that close Source must also call NotifySubscriberChange so
// the fan-out loop wakes up and observes the closed channel.
func (c *MultiplexedChannel[T]) receiveWhenReady() (v T, ok bool) {
	for {
		if c.closed.Load() {
			// Drain any remaining buffered values.
			v, ok = <-c.Source

			return v, ok
		}

		if c.HasSubscribers() {
			v, ok = <-c.Source

			return v, ok
		}

		// No active subscribers — wait for a change notification.
		c.subMu.Lock()
		sig := c.subSignal
		c.subMu.Unlock()

		<-sig
	}
}

// CloseSource closes the Source channel and wakes the fan-out loop.
func (c *MultiplexedChannel[T]) CloseSource() {
	c.closed.Store(true)
	close(c.Source)
	c.NotifySubscriberChange()
}

// NotifySubscriberChange wakes the fan-out if it's waiting.
func (c *MultiplexedChannel[T]) NotifySubscriberChange() {
	c.subMu.Lock()
	close(c.subSignal)
	c.subSignal = make(chan struct{})
	c.subMu.Unlock()
}

// HasSubscribers reports whether any non-cancelled subscriber exists.
func (c *MultiplexedChannel[T]) HasSubscribers() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	for _, s := range c.channels {
		if !s.isCancelled() {
			return true
		}
	}

	return false
}

// Fork registers a new subscriber and returns its channel plus a cancel func.
// If Source is already closed it returns a pre-closed channel and a no-op cancel.
// The channel is bidirectional for backwards compat with start.go which writes
// a bootstrap event into it; new callers should treat it as receive-only.
func (c *MultiplexedChannel[T]) Fork() (chan T, func()) {
	if c.exited.Load() {
		ch := make(chan T)
		close(ch)

		return ch, func() {}
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	// Re-check under lock in case run() finished between the fast path and here.
	if c.exited.Load() {
		ch := make(chan T)
		close(ch)

		return ch, func() {}
	}

	s := &subscriber[T]{
		ch:   make(chan T),
		done: make(chan struct{}),
	}

	c.channels = append(c.channels, s)
	c.NotifySubscriberChange()

	return s.ch, func() {
		c.remove(s)
	}
}

// remove unsubscribes s. Safe to call multiple times.
func (c *MultiplexedChannel[T]) remove(s *subscriber[T]) {
	// Cancel before locking so an in-flight fan-out send can unblock.
	s.cancel()

	c.mu.Lock()

	for i, sub := range c.channels {
		if sub == s {
			c.channels = append(c.channels[:i], c.channels[i+1:]...)
			c.mu.Unlock()
			c.NotifySubscriberChange()

			return
		}
	}

	c.mu.Unlock()
}

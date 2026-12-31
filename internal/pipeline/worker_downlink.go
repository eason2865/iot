package pipeline

import (
	"context"
	"log"
	"sync"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// Only the dispatcher may retry delivery after an admission lease expires.
// Command publications therefore use a clean, single-use connection with no
// automatic replay. Losing it must not tear down the ACK subscription.
type commandDownlink struct {
	options *mqtt.ClientOptions
	current atomic.Pointer[commandSession]
}

type commandSession struct {
	client mqtt.Client
	done   chan struct{}
	once   sync.Once
}

func (s *commandSession) open() bool {
	if s == nil {
		return false
	}
	select {
	case <-s.done:
		return false
	default:
		return s.client.IsConnectionOpen()
	}
}

// Concurrent partitions can time out on the same connection. A late token
// from a retired generation must never close its replacement.
func (s *commandSession) retire() {
	s.once.Do(func() { close(s.done) })
}

func (w *Worker) runDownlink(ctx context.Context) {
	delay := time.Second
	for ctx.Err() == nil {
		s := &commandSession{done: make(chan struct{})}
		opts := *w.downlink.options
		opts.SetConnectionLostHandler(func(mqtt.Client, error) { s.retire() })
		s.client = mqtt.NewClient(&opts)
		token := s.client.Connect()
		select {
		case <-ctx.Done():
		case <-token.Done():
			if err := token.Error(); err != nil {
				log.Printf("mqtt publish error: stage=connect retry=%s err=%v", delay, err)
			} else {
				delay = time.Second
				w.downlink.current.Store(s)
				w.metrics.SetWorkerComponent("mqtt", w.downlinkReady())
				select {
				case <-s.done:
				case <-ctx.Done():
				}
				w.downlink.current.Store(nil)
			}
		}
		w.metrics.SetWorkerComponent("mqtt", false)
		s.retire()
		s.client.Disconnect(250)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
			delay = min(2*delay, 10*time.Second)
		}
	}
}

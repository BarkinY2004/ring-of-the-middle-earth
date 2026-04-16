package service

import (
	"context"
	"log"
	"os"
	"strconv"
	"time"
)

// Coordinator is the single §31-style hub: one select loop multiplexes Kafka validated,
// SSE lifecycle hooks, analysis pings, cache refresh, turn ticks, and shutdown.
type Coordinator struct {
	s *Service

	validated   chan []byte
	newSSE      chan struct{}
	sseGone     chan struct{}
	analysisReq chan struct{}
	cachePing   chan struct{}
}

func newCoordinator(s *Service) *Coordinator {
	return &Coordinator{
		s:           s,
		validated:   make(chan []byte, 512),
		newSSE:      make(chan struct{}, 32),
		sseGone:     make(chan struct{}, 32),
		analysisReq: make(chan struct{}, 32),
		cachePing:   make(chan struct{}, 8),
	}
}

func (c *Coordinator) enqueueValidated(b []byte) {
	select {
	case c.validated <- b:
	default:
		log.Printf("coordinator: validated backlog full, dropping message")
	}
}

func (c *Coordinator) notifyNewSSE() {
	select {
	case c.newSSE <- struct{}{}:
	default:
	}
}

func (c *Coordinator) notifySSEGone() {
	select {
	case c.sseGone <- struct{}{}:
	default:
	}
}

func (c *Coordinator) notifyAnalysis() {
	select {
	case c.analysisReq <- struct{}{}:
	default:
	}
}

func (c *Coordinator) notifyCacheRefresh() {
	select {
	case c.cachePing <- struct{}{}:
	default:
	}
}

func (c *Coordinator) turnTickChannel() (tick *time.Ticker, ch <-chan time.Time) {
	sec, _ := strconv.Atoi(os.Getenv("TURN_TICK_SECONDS"))
	if sec <= 0 {
		return nil, nil
	}
	tick = time.NewTicker(time.Duration(sec) * time.Second)
	return tick, tick.C
}

// Run blocks until ctx is cancelled. It must run in its own goroutine.
func (c *Coordinator) Run(ctx context.Context) {
	tk, tickCh := c.turnTickChannel()
	if tk != nil {
		defer tk.Stop()
	}
	for {
		select {
		case b := <-c.validated:
			c.s.onValidatedRaw(b)
		case <-c.newSSE:
			if c.s.kbus == nil {
				c.s.broadcastSnapshot()
			}
		case <-c.sseGone:
		case <-c.analysisReq:
		case <-c.cachePing:
			if c.s.kbus != nil {
				c.s.PublishGameStateToKafka(context.Background())
			} else {
				c.s.broadcastSnapshot()
			}
		case <-tickCh:
			if err := c.s.EndTurn(context.Background()); err != nil {
				log.Printf("coordinator turn tick: %v", err)
			}
		case <-ctx.Done():
			return
		}
	}
}

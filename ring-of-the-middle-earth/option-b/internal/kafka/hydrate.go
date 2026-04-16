package kafka

import (
	"context"
	"log"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"rotr/option-b/internal/game"
)

// HydrateGame reads KTable-style topics from the beginning once (leader cold start).
// Last record per topic partition wins as polls advance; compact session collapses to latest.
func HydrateGame(ctx context.Context, brokers []string, g *game.Game) error {
	if len(brokers) == 0 || g == nil {
		return nil
	}
	group := "rotr-hydrate-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(
			"game.session",
			"game.events.unit",
			"game.events.region",
			"game.events.path",
			"game.ring.position",
		),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return err
	}
	defer cl.Close()

	deadline := time.Now().Add(12 * time.Second)
	quiet := 0
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		fetches := cl.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				log.Printf("hydrate kafka: %v", e.Err)
			}
		}
		n := 0
		fetches.EachRecord(func(r *kgo.Record) {
			n++
			val := append([]byte(nil), r.Value...)
			if dec, err := DecodeKTablePayload(val); err == nil {
				val = dec
			}
			switch r.Topic {
			case "game.session":
				_ = g.HydrateSessionJSON(val)
			case "game.events.unit":
				id := string(r.Key)
				if id == "" {
					return
				}
				_ = g.HydrateUnitJSON(id, val)
			case "game.events.path":
				id := string(r.Key)
				if id == "" {
					return
				}
				_ = g.HydratePathJSON(id, val)
			case "game.events.region":
				id := string(r.Key)
				if id == "" {
					return
				}
				_ = g.HydrateRegionJSON(id, val)
			case "game.ring.position":
				_ = g.HydrateRingPositionJSON(val)
			}
		})
		if n == 0 {
			quiet++
			if quiet >= 25 {
				break
			}
			time.Sleep(40 * time.Millisecond)
		} else {
			quiet = 0
		}
	}
	return nil
}

package service

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"rotr/option-b/internal/game"
)

func unitSnapshotJSON(g *game.Game, id string, u *game.UnitState) map[string]any {
	c, _ := g.UnitCfg[id]
	region := u.Region
	if c.Class == "RingBearer" {
		region = ""
	}
	return map[string]any{
		"unitId":       id,
		"side":         c.Side,
		"class":        c.Class,
		"region":       region,
		"route":        u.Route,
		"routeIdx":     u.RouteIdx,
		"cooldown":     u.Cooldown,
		"strength":     u.Strength,
		"status":       u.Status,
		"respawnTurns": u.RespawnTurns,
	}
}

func pathSnapshotJSON(p *game.PathState) map[string]any {
	return map[string]any{
		"pathId":            p.ID,
		"status":            p.Status,
		"surveillanceLevel": p.Surveillance,
		"tempOpenTurns":     p.TempOpenTurns,
		"blockedByUnit":     p.BlockedByUnit,
		"from":              p.From,
		"to":                p.To,
	}
}

func regionSnapshotJSON(r *game.RegionState) map[string]any {
	return map[string]any{
		"regionId":     r.ID,
		"controlledBy": r.ControlledBy,
		"threatLevel":  r.ThreatLevel,
		"fortified":    r.Fortified,
		"fortifyTurns": r.FortifyTurns,
		"terrain":      r.Terrain,
	}
}

// PublishGameStateToKafka writes session, all KTable topics, broadcast snapshot, and ring / GameOver channels
// in one transactional batch when the leader transactional client is configured (Part 2 §13 / EOS-style publish).
func (s *Service) PublishGameStateToKafka(ctx context.Context) {
	k := s.kbus
	if k == nil || s.G == nil {
		return
	}
	var recs []*kgo.Record
	add := func(topic, key string, payload []byte) error {
		v, err := k.EncodeKTableValue(topic, payload)
		if err != nil {
			return err
		}
		recs = append(recs, &kgo.Record{Topic: topic, Key: []byte(key), Value: v})
		return nil
	}
	t, lp, dp := s.G.SessionWire()
	sess, err := json.Marshal(map[string]any{"turn": t, "lightPlayerId": lp, "darkPlayerId": dp})
	if err != nil {
		return
	}
	if err := add("game.session", "state", sess); err != nil {
		return
	}
	for id, u := range s.G.UnitsPublicMap() {
		b, err := json.Marshal(unitSnapshotJSON(s.G, id, u))
		if err != nil {
			continue
		}
		if err := add("game.events.unit", id, b); err != nil {
			return
		}
	}
	for id, p := range s.G.PathsPublicMap() {
		b, err := json.Marshal(pathSnapshotJSON(p))
		if err != nil {
			continue
		}
		if err := add("game.events.path", id, b); err != nil {
			return
		}
	}
	for id, r := range s.G.RegionsPublicMap() {
		b, err := json.Marshal(regionSnapshotJSON(r))
		if err != nil {
			continue
		}
		if err := add("game.events.region", id, b); err != nil {
			return
		}
	}
	_, light, _, err := s.G.MarshalSnapshots()
	if err == nil {
		if err := add("game.broadcast", "world-state", light); err != nil {
			return
		}
	}
	ts := time.Now().UnixMilli()
	for _, e := range s.G.EventsSnapshot() {
		switch e.Type {
		case "RingBearerMoved":
			if tr, ok := e.Payload["trueRegion"].(string); ok {
				b, err := json.Marshal(map[string]any{
					"trueRegion": tr, "turn": e.Turn, "timestamp": ts,
				})
				if err != nil {
					continue
				}
				if err := add("game.ring.position", "ring", b); err != nil {
					return
				}
			}
		case "RingBearerDetected", "RingBearerSpotted":
			_, _, darkPID := s.G.SessionWire()
			detKey := darkPID
			if detKey == "" {
				detKey = "dark"
			}
			b, err := json.Marshal(map[string]any{
				"type":        e.Type,
				"pathId":      e.Payload["pathId"],
				"regionId":    e.Payload["regionId"],
				"turn":        e.Turn,
				"timestamp":   ts,
				"payloadJson": e.Payload,
			})
			if err != nil {
				continue
			}
			if err := add("game.ring.detection", detKey, b); err != nil {
				return
			}
		case "GameOver":
			w, _ := e.Payload["winner"].(string)
			c, _ := e.Payload["cause"].(string)
			payload := map[string]any{
				"type": "GameOver", "winner": w, "cause": c, "turn": e.Turn, "timestamp": time.Now().UnixMilli(),
			}
			raw, err := json.Marshal(payload)
			if err != nil {
				continue
			}
			key := "game-over-" + strconv.Itoa(e.Turn)
			if err := add("game.broadcast", key, raw); err != nil {
				return
			}
		}
	}
	_ = k.PublishTxn(ctx, recs)
}

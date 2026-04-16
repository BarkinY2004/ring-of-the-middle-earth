package service

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"rotr/option-b/internal/config"
	"rotr/option-b/internal/game"
	kf "rotr/option-b/internal/kafka"
	"rotr/option-b/internal/router"
)

type SSEClient struct {
	Side string
	Ch   chan []byte
}

type Service struct {
	mu sync.Mutex

	MapFile *config.MapFile
	UnitCfg map[string]config.UnitDef
	G       *game.Game

	pending []game.OrderEnvelope

	kbus *kf.Bundle

	kafkaBootstrap string

	coord *Coordinator

	sseMu   sync.RWMutex
	clients []*SSEClient
}

func New(mf *config.MapFile, uc map[string]config.UnitDef, kafkaSeed string) (*Service, error) {
	g, err := game.NewGame(mf, uc)
	if err != nil {
		return nil, err
	}
	s := &Service{MapFile: mf, UnitCfg: uc, G: g, kafkaBootstrap: strings.TrimSpace(kafkaSeed)}
	s.coord = newCoordinator(s)
	if kafkaSeed != "" {
		bus, err := kf.NewBundle(kf.BundleConfig{
			Brokers:             kf.SplitBrokers(kafkaSeed),
			InstanceID:          kf.InstanceID(),
			EngineLeader:        kf.EngineLeader(),
			SchemaRegistryURL:   strings.TrimSpace(os.Getenv("SCHEMA_REGISTRY_URL")),
			OnValidated:         func(b []byte) { s.coord.enqueueValidated(b) },
			OnFanout:            func(topic string, k, v []byte) { s.onKafkaFanout(topic, k, v) },
		})
		if err != nil {
			return nil, err
		}
		s.kbus = bus
	}
	return s, nil
}

// TryHydrateFromKafka replays KTable topics after StartGame (leader + KAFKA_HYDRATE_ON_START).
func (s *Service) TryHydrateFromKafka(ctx context.Context) error {
	if s.kbus == nil || s.kafkaBootstrap == "" || !kf.EngineLeader() || !isTruthyEnv("KAFKA_HYDRATE_ON_START") {
		return nil
	}
	return kf.HydrateGame(ctx, kf.SplitBrokers(s.kafkaBootstrap), s.G)
}

func isTruthyEnv(k string) bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv(k)))
	return v == "1" || v == "true" || v == "yes"
}

// RunCoordinator runs the §31 hub loop until ctx ends (start one goroutine from main).
func (s *Service) RunCoordinator(ctx context.Context) {
	if s.coord != nil {
		s.coord.Run(ctx)
	}
}

// NotifyAnalysisRequest wakes the hub’s analysis branch (called from heavy HTTP handlers).
func (s *Service) NotifyAnalysisRequest() {
	if s.coord != nil {
		s.coord.notifyAnalysis()
	}
}

// NotifyCacheRefresh republishes world state to Kafka or SSE (optional hooks).
func (s *Service) NotifyCacheRefresh() {
	if s.coord != nil {
		s.coord.notifyCacheRefresh()
	}
}

func (s *Service) onValidatedRaw(b []byte) {
	var check map[string]any
	if json.Unmarshal(b, &check) == nil && check["errorCode"] != nil {
		return
	}
	var o game.OrderEnvelope
	if err := json.Unmarshal(b, &o); err != nil {
		return
	}
	s.mu.Lock()
	s.pending = append(s.pending, o)
	s.mu.Unlock()
}

func (s *Service) StartGame(lightPlayer, darkPlayer string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, err := game.NewGame(s.MapFile, s.UnitCfg)
	if err != nil {
		return err
	}
	g.SetPlayers(lightPlayer, darkPlayer)
	s.G = g
	s.pending = nil
	ctx := context.Background()
	if s.kbus != nil {
		s.PublishGameStateToKafka(ctx)
	}
	if s.kbus == nil {
		s.broadcastSnapshotLocked()
	}
	return nil
}

func (s *Service) SubmitOrder(ctx context.Context, raw []byte) error {
	var o game.OrderEnvelope
	if err := json.Unmarshal(raw, &o); err != nil {
		return err
	}
	if err := s.G.ValidateOrder(o); err != nil {
		return err
	}
	if s.kbus != nil {
		return s.kbus.ProduceRawOrder(ctx, o.PlayerID, raw)
	}
	s.mu.Lock()
	s.pending = append(s.pending, o)
	s.mu.Unlock()
	return nil
}

func (s *Service) EndTurn(ctx context.Context) error {
	s.mu.Lock()
	var batch []game.OrderEnvelope
	var rest []game.OrderEnvelope
	for _, o := range s.pending {
		if o.Turn == s.G.Turn {
			batch = append(batch, o)
		} else {
			rest = append(rest, o)
		}
	}
	s.pending = rest
	s.mu.Unlock()

	if err := s.G.ProcessTurn(batch); err != nil {
		return err
	}
	_ = ctx
	s.publishEvents()
	if s.kbus == nil {
		s.broadcastSnapshot()
	}
	return nil
}

func (s *Service) publishEvents() {
	if s.kbus != nil {
		s.PublishGameStateToKafka(context.Background())
		return
	}
	for _, e := range s.G.EventsSnapshot() {
		b, err := json.Marshal(e)
		if err != nil {
			continue
		}
		s.broadcastFiltered(e.Type, b)
	}
}

func (s *Service) broadcastFiltered(typ string, raw []byte) {
	s.sseMu.RLock()
	defer s.sseMu.RUnlock()
	for _, c := range s.clients {
		if shouldSkipSSE(typ, c.Side) {
			continue
		}
		select {
		case c.Ch <- formatSSE(typ, raw):
		default:
		}
	}
}

func shouldSkipSSE(typ, side string) bool {
	switch typ {
	case "RingBearerMoved":
		return side == "dark"
	case "RingBearerDetected", "RingBearerSpotted":
		return side == "light"
	default:
		return false
	}
}

func formatSSE(typ string, payload []byte) []byte {
	return []byte("event: " + typ + "\ndata: " + string(payload) + "\n\n")
}

func (s *Service) broadcastSnapshot() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.broadcastSnapshotLocked()
}

func (s *Service) broadcastSnapshotLocked() {
	turn, lightB, darkB, err := s.G.MarshalSnapshots()
	if err != nil {
		return
	}
	s.sseMu.RLock()
	defer s.sseMu.RUnlock()
	for _, c := range s.clients {
		pay := lightB
		if c.Side == "dark" {
			pay = darkB
		}
		ev := map[string]any{"type": "WorldStateSnapshot", "turn": turn, "payload": json.RawMessage(pay)}
		raw, _ := json.Marshal(ev)
		select {
		case c.Ch <- formatSSE("WorldStateSnapshot", raw):
		default:
		}
	}
}

func (s *Service) RegisterSSE(side string) *SSEClient {
	ch := make(chan []byte, 64)
	cl := &SSEClient{Side: side, Ch: ch}
	s.sseMu.Lock()
	s.clients = append(s.clients, cl)
	s.sseMu.Unlock()
	if s.coord != nil {
		s.coord.notifyNewSSE()
	}
	return cl
}

func (s *Service) UnregisterSSE(cl *SSEClient) {
	s.sseMu.Lock()
	defer s.sseMu.Unlock()
	var out []*SSEClient
	for _, c := range s.clients {
		if c != cl {
			out = append(out, c)
		}
	}
	s.clients = out
	close(cl.Ch)
	if s.coord != nil {
		s.coord.notifySSEGone()
	}
}

func (s *Service) Close() {
	if s.kbus != nil {
		s.kbus.Close()
	}
}

func (s *Service) onKafkaFanout(topic string, key, value []byte) {
	_ = key
	switch topic {
	case "game.broadcast":
		var meta map[string]any
		if json.Unmarshal(value, &meta) == nil {
			if t, _ := meta["type"].(string); strings.EqualFold(t, "GameOver") {
				s.pushSSEAll("GameOver", value)
				return
			}
		}
		s.pushWorldStateFromKafka(value)
	case "game.ring.position":
		var m map[string]any
		if json.Unmarshal(value, &m) != nil {
			return
		}
		inner, err := json.Marshal(map[string]any{
			"type":        "RingBearerMoved",
			"turn":        m["turn"],
			"timestamp":   m["timestamp"],
			"payload":     map[string]any{"trueRegion": m["trueRegion"]},
		})
		if err != nil {
			return
		}
		s.pushSSESide("light", "RingBearerMoved", inner)
	case "game.ring.detection":
		var m map[string]any
		if json.Unmarshal(value, &m) != nil {
			return
		}
		typ, _ := m["type"].(string)
		if typ == "" {
			typ = "RingBearerDetected"
		}
		payload := m["payloadJson"]
		if payload == nil {
			payload = map[string]any{}
		}
		inner, err := json.Marshal(map[string]any{
			"type": typ, "turn": m["turn"], "timestamp": m["timestamp"],
			"payload": payload,
		})
		if err != nil {
			return
		}
		s.pushSSESide("dark", typ, inner)
	}
}

func (s *Service) pushWorldStateFromKafka(lightView []byte) {
	var root map[string]any
	turn := 0
	if json.Unmarshal(lightView, &root) == nil {
		switch t := root["turn"].(type) {
		case float64:
			turn = int(t)
		}
	}
	s.sseMu.RLock()
	defer s.sseMu.RUnlock()
	for _, c := range s.clients {
		pay := lightView
		if c.Side == "dark" {
			if stripped, err := router.StripRingBearerFromSnapshotBytes(lightView); err == nil {
				pay = stripped
			}
		}
		ev := map[string]any{"type": "WorldStateSnapshot", "turn": turn, "payload": json.RawMessage(pay)}
		raw, err := json.Marshal(ev)
		if err != nil {
			continue
		}
		select {
		case c.Ch <- formatSSE("WorldStateSnapshot", raw):
		default:
		}
	}
}

func (s *Service) pushSSESide(side, evTyp string, data []byte) {
	s.sseMu.RLock()
	defer s.sseMu.RUnlock()
	for _, c := range s.clients {
		if c.Side != side {
			continue
		}
		select {
		case c.Ch <- formatSSE(evTyp, data):
		default:
		}
	}
}

func (s *Service) pushSSEAll(evTyp string, data []byte) {
	s.sseMu.RLock()
	defer s.sseMu.RUnlock()
	for _, c := range s.clients {
		select {
		case c.Ch <- formatSSE(evTyp, data):
		default:
		}
	}
}

func (s *Service) Health() (int, string) {
	if s.G == nil {
		return http.StatusServiceUnavailable, "no game"
	}
	return http.StatusOK, "ok"
}

// AvailableOrders returns legal order types for a unit (§5.1 baseline).
func (s *Service) AvailableOrders(unitID, playerID string) []string {
	u, c, ok := s.G.GetUnitState(unitID)
	if !ok || s.G.PlayerSide(playerID) != c.Side {
		return nil
	}
	if u.Status != game.StatusActive {
		return nil
	}
	var out []string
	out = append(out, "ASSIGN_ROUTE", "REDIRECT_UNIT", "ATTACK_REGION", "REINFORCE_REGION")
	if c.Class == "RingBearer" {
		out = append(out, "DESTROY_RING")
	}
	if c.Maia {
		out = append(out, "MAIA_ABILITY")
	}
	if c.CanFortify {
		out = append(out, "FORTIFY_REGION")
	}
	if c.Side == game.SideShadow {
		out = append(out, "SEARCH_PATH", "DEPLOY_NAZGUL", "BLOCK_PATH")
	}
	_ = strings.Join(out, "")
	return dedupeStrings(out)
}

func dedupeStrings(in []string) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, s := range in {
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}


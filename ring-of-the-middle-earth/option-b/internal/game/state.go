package game

import (
	"fmt"
	"sync"
	"time"

	"rotr/option-b/internal/combat"
	"rotr/option-b/internal/config"
	"rotr/option-b/internal/graph"
)

const (
	StatusActive      = "ACTIVE"
	StatusDestroyed   = "DESTROYED"
	StatusRespawning  = "RESPAWNING"
	PathOpen          = "OPEN"
	PathThreatened    = "THREATENED"
	PathBlocked       = "BLOCKED"
	PathTempOpen      = "TEMPORARILY_OPEN"
	SideFree          = "FREE_PEOPLES"
	SideShadow        = "SHADOW"
)

type UnitState struct {
	ID           string
	Region       string // empty for ring-bearer in exported views; engine uses Game.RingBearerRegion
	Strength     int
	Status       string
	Route        []string
	RouteIdx     int
	Cooldown     int
	RespawnTurns int
}

type PathState struct {
	ID                string
	From              string
	To                string
	Cost              int
	Status            string
	Surveillance      int
	TempOpenTurns     int
	BlockedByUnit     string
}

type RegionState struct {
	ID           string
	Terrain      string
	ControlledBy string
	ThreatLevel  int
	Fortified    bool
	FortifyTurns int
}

type Game struct {
	mu sync.RWMutex

	Map        *config.MapFile
	Graph      *graph.Graph
	UnitCfg    map[string]config.UnitDef
	Units      map[string]*UnitState
	Paths      map[string]*PathState
	Regions    map[string]*RegionState
	Turn       int
	MaxTurns   int
	HiddenTurn int

	LightPlayer string
	DarkPlayer  string

	RingBearerRegion string
	Exposed          bool
	DestroyRingThisTurn bool

	GameOver   bool
	Winner     string
	WinnerCause string

	SarumanDisabled bool

	Events []Event
}

func NewGame(mf *config.MapFile, uc map[string]config.UnitDef) (*Game, error) {
	if mf == nil || len(mf.Regions) == 0 {
		return nil, fmt.Errorf("map config required")
	}
	g := &Game{
		Map:        mf,
		Graph:      graph.New(mf),
		UnitCfg:    uc,
		Units:      make(map[string]*UnitState),
		Paths:      make(map[string]*PathState),
		Regions:    make(map[string]*RegionState),
		Turn:       1,
		MaxTurns:   mf.MaxTurns,
		HiddenTurn: mf.HiddenUntilTurn,
	}
	for _, r := range mf.Regions {
		g.Regions[r.ID] = &RegionState{
			ID: r.ID, Terrain: r.Terrain, ControlledBy: r.StartControl,
			ThreatLevel: r.StartThreat, Fortified: false, FortifyTurns: 0,
		}
	}
	for _, p := range mf.Paths {
		g.Paths[p.ID] = &PathState{
			ID: p.ID, From: p.From, To: p.To, Cost: p.Cost,
			Status: PathOpen, Surveillance: 0, TempOpenTurns: 0, BlockedByUnit: "",
		}
	}
	for id, def := range uc {
		us := &UnitState{
			ID: id, Strength: def.Strength, Status: StatusActive,
			Route: nil, RouteIdx: 0, Cooldown: 0, RespawnTurns: 0,
		}
		if def.Class == "RingBearer" {
			us.Region = ""
			g.RingBearerRegion = def.Start
		} else {
			us.Region = def.Start
		}
		g.Units[id] = us
	}
	return g, nil
}

func (g *Game) SetPlayers(light, dark string) {
	g.LightPlayer = light
	g.DarkPlayer = dark
}

func (g *Game) cfg(id string) (config.UnitDef, bool) {
	c, ok := g.UnitCfg[id]
	return c, ok
}

func (g *Game) unitRegion(u *UnitState) string {
	if c, ok := g.cfg(u.ID); ok && c.Class == "RingBearer" {
		return g.RingBearerRegion
	}
	return u.Region
}

func (g *Game) setRingBearerRegion(r string) {
	g.RingBearerRegion = r
}

func (g *Game) sideOfPlayer(pid string) string {
	if pid == g.LightPlayer {
		return SideFree
	}
	if pid == g.DarkPlayer {
		return SideShadow
	}
	return ""
}

func (g *Game) appendEvent(typ string, payload map[string]any) {
	g.Events = append(g.Events, Event{Type: typ, Turn: g.Turn, Payload: payload, Timestamp: time.Now().UnixMilli()})
}

func (g *Game) ClearEvents() {
	g.Events = nil
}

// EventsSnapshot returns a copy of events emitted during the last ProcessTurn.
func (g *Game) EventsSnapshot() []Event {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]Event(nil), g.Events...)
}

func (g *Game) PlayerSide(pid string) string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.sideOfPlayer(pid)
}

func (g *Game) GetUnitState(id string) (*UnitState, config.UnitDef, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	u, ok := g.Units[id]
	if !ok {
		return nil, config.UnitDef{}, false
	}
	c, ok := g.UnitCfg[id]
	return u, c, ok
}

func (g *Game) CurrentTurn() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.Turn
}

// SessionWire is published to game.session for Kafka Streams validation (Part 2 §11).
func (g *Game) SessionWire() (turn int, lightPlayerID, darkPlayerID string) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.Turn, g.LightPlayer, g.DarkPlayer
}

// UnitsPublicMap returns a shallow copy of the units map (read lock; do not mutate values concurrently).
func (g *Game) UnitsPublicMap() map[string]*UnitState {
	g.mu.RLock()
	defer g.mu.RUnlock()
	m := make(map[string]*UnitState, len(g.Units))
	for k, v := range g.Units {
		m[k] = v
	}
	return m
}

func (g *Game) PathsPublicMap() map[string]*PathState {
	g.mu.RLock()
	defer g.mu.RUnlock()
	m := make(map[string]*PathState, len(g.Paths))
	for k, v := range g.Paths {
		m[k] = v
	}
	return m
}

func (g *Game) RegionsPublicMap() map[string]*RegionState {
	g.mu.RLock()
	defer g.mu.RUnlock()
	m := make(map[string]*RegionState, len(g.Regions))
	for k, v := range g.Regions {
		m[k] = v
	}
	return m
}

// UnitCombat builds combat.Unit from runtime + config (no unit id branching in formulas).
func (g *Game) unitCombat(u *UnitState) combat.Unit {
	c, _ := g.cfg(u.ID)
	return combat.Unit{
		ID:               u.ID,
		Side:             c.Side,
		BaseStrength:     u.Strength,
		Leadership:       c.Leadership,
		LeadershipBonus:  c.LeadershipBonus,
		Indestructible:   c.Indestructible,
		IgnoresFortress:  c.IgnoresFortress,
	}
}

func (g *Game) findMaiaInMordorActive() *UnitState {
	for id, u := range g.Units {
		c, ok := g.cfg(id)
		if !ok || u.Status != StatusActive || !c.Maia {
			continue
		}
		if g.unitRegion(u) == "mordor" && c.Side == SideShadow {
			return u
		}
	}
	return nil
}

func (g *Game) sauronAmplifiesNazgul() bool {
	s := g.findMaiaInMordorActive()
	if s == nil {
		return false
	}
	c, _ := g.cfg(s.ID)
	return c.Side == SideShadow && g.unitRegion(s) == "mordor"
}

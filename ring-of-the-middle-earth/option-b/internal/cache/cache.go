package cache

import (
	"encoding/json"
	"sync"

	"rotr/option-b/internal/config"
)

type UnitSnapshot struct {
	ID             string `json:"id"`
	CurrentRegion  string `json:"currentRegion"`
	Strength       int    `json:"strength"`
	Status         string `json:"status"`
	Side           string `json:"side"`
	Class          string `json:"class"`
	Route          []string `json:"route,omitempty"`
	RouteIdx       int    `json:"routeIdx,omitempty"`
	Cooldown       int    `json:"cooldown,omitempty"`
}

type RegionState struct {
	ID           string `json:"id"`
	ControlledBy string `json:"controlledBy"`
	ThreatLevel  int    `json:"threatLevel"`
	Fortified    bool   `json:"fortified"`
}

type PathState struct {
	ID                 string `json:"id"`
	Status             string `json:"status"`
	SurveillanceLevel  int    `json:"surveillanceLevel"`
	TempOpenTurns      int    `json:"tempOpenTurns"`
}

type LightSideView struct {
	RingBearerRegion string   `json:"ringBearerRegion"`
	AssignedRoute    []string `json:"assignedRoute"`
	RouteIdx         int      `json:"routeIdx"`
}

type DarkSideView struct {
	RingBearerRegion   string `json:"ringBearerRegion"`
	LastDetectedRegion string `json:"lastDetectedRegion"`
	LastDetectedTurn   int    `json:"lastDetectedTurn"`
}

type WorldStateCache struct {
	mu          sync.RWMutex
	Turn        int
	Units       map[string]UnitSnapshot
	Regions     map[string]RegionState
	Paths       map[string]PathState
	UnitConfigs map[string]config.UnitDef
	LightView   LightSideView
	DarkView    DarkSideView
}

func NewWorldStateCache(cfgs map[string]config.UnitDef) *WorldStateCache {
	return &WorldStateCache{
		Units:       map[string]UnitSnapshot{},
		Regions:     map[string]RegionState{},
		Paths:       map[string]PathState{},
		UnitConfigs: cfgs,
		DarkView:    DarkSideView{RingBearerRegion: ""},
	}
}

type snapshotWire struct {
	Turn    int             `json:"turn"`
	Units   []UnitSnapshot  `json:"units"`
	Regions []RegionState   `json:"regions"`
	Paths   []PathState     `json:"paths"`
}

// ApplySnapshotFromJSON updates cache; DarkView.RingBearerRegion is never populated from server truth.
func (c *WorldStateCache) ApplySnapshotFromJSON(raw []byte, forDark bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var s snapshotWire
	if err := json.Unmarshal(raw, &s); err != nil {
		return err
	}
	c.Turn = s.Turn
	for _, u := range s.Units {
		if forDark && u.ID == "ring-bearer" {
			u2 := u
			u2.CurrentRegion = ""
			c.Units[u2.ID] = u2
			continue
		}
		c.Units[u.ID] = u
		if !forDark && u.ID == "ring-bearer" {
			c.LightView.RingBearerRegion = u.CurrentRegion
			c.LightView.AssignedRoute = append([]string(nil), u.Route...)
			c.LightView.RouteIdx = u.RouteIdx
		}
	}
	for _, r := range s.Regions {
		c.Regions[r.ID] = r
	}
	for _, p := range s.Paths {
		c.Paths[p.ID] = p
	}
	c.DarkView.RingBearerRegion = ""
	return nil
}

func (c *WorldStateCache) DarkViewCopy() DarkSideView {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.DarkView
}

// MarshalGameStateJSON returns a JSON object with turn and units; ring bearer region cleared when forDark.
func (c *WorldStateCache) MarshalGameStateJSON(forDark bool) ([]byte, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	type u struct {
		ID            string `json:"id"`
		CurrentRegion string `json:"currentRegion"`
		Strength      int    `json:"strength"`
		Class         string `json:"class"`
		Side          string `json:"side"`
	}
	var units []u
	for id, snap := range c.Units {
		cr := snap.CurrentRegion
		if forDark && id == "ring-bearer" {
			cr = ""
		}
		cfg := c.UnitConfigs[id]
		units = append(units, u{ID: id, CurrentRegion: cr, Strength: snap.Strength, Class: cfg.Class, Side: cfg.Side})
	}
	out := map[string]any{"turn": c.Turn, "units": units}
	return json.Marshal(out)
}

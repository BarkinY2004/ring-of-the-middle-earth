package config

import (
	"encoding/json"
	"os"
	"strings"
)

type MapFile struct {
	Regions               []RegionDef `json:"regions"`
	Paths                 []PathDef   `json:"paths"`
	HiddenUntilTurn       int         `json:"hiddenUntilTurn"`
	MaxTurns              int         `json:"maxTurns"`
	TurnDurationSeconds   int         `json:"turnDurationSeconds"`
}

type RegionDef struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	Terrain       string `json:"terrain"`
	SpecialRole   string `json:"specialRole"`
	StartControl  string `json:"startControl"`
	StartThreat   int    `json:"startThreat"`
}

type PathDef struct {
	ID   string `json:"id"`
	From string `json:"from"`
	To   string `json:"to"`
	Cost int    `json:"cost"`
}

type UnitsFile struct {
	Units []UnitDef `json:"units"`
}

type UnitDef struct {
	ID               string   `json:"id"`
	Name             string   `json:"name"`
	Class            string   `json:"class"`
	Side             string   `json:"side"`
	Start            string   `json:"start"`
	Strength         int      `json:"strength"`
	Leadership       bool     `json:"leadership"`
	LeadershipBonus  int      `json:"leadershipBonus"`
	Indestructible   bool     `json:"indestructible"`
	DetectionRange   int      `json:"detectionRange"`
	Respawns         bool     `json:"respawns"`
	RespawnTurns     int      `json:"respawnTurns"`
	Maia             bool     `json:"maia"`
	MaiaAbilityPaths []string `json:"maiaAbilityPaths"`
	IgnoresFortress  bool     `json:"ignoresFortress"`
	CanFortify       bool     `json:"canFortify"`
	Cooldown         int      `json:"cooldown"`
}

func LoadMap(path string) (*MapFile, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	b = []byte(strings.TrimSpace(string(b)))
	var m MapFile
	if err := json.Unmarshal(b, &m); err == nil && len(m.Regions) > 0 {
		return &m, nil
	}
	return mapFromHOCONString(string(b))
}

func LoadUnits(path string) (map[string]UnitDef, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	b = []byte(strings.TrimSpace(string(b)))
	var f UnitsFile
	if err := json.Unmarshal(b, &f); err == nil && len(f.Units) > 0 {
		return unitsMapFromFile(f), nil
	}
	return unitsFromHOCONString(string(b))
}

func unitsMapFromFile(f UnitsFile) map[string]UnitDef {
	out := make(map[string]UnitDef, len(f.Units))
	for _, u := range f.Units {
		out[u.ID] = u
	}
	return out
}

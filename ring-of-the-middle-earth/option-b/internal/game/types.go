package game

// OrderEnvelope matches §5.3 JSON contracts (field names camelCase in API).
type OrderEnvelope struct {
	OrderType    string   `json:"orderType"`
	PlayerID     string   `json:"playerId"`
	UnitID       string   `json:"unitId"`
	Turn         int      `json:"turn"`
	PathIDs      []string `json:"pathIds,omitempty"`
	NewPathIDs   []string `json:"newPathIds,omitempty"`
	TargetPathID string   `json:"targetPathId,omitempty"`
	PathID       string   `json:"pathId,omitempty"`
	TargetRegion string   `json:"targetRegion,omitempty"`
}

// Event is emitted to SSE / Kafka JSON helpers.
type Event struct {
	Type      string         `json:"type"`
	Turn      int            `json:"turn"`
	Payload   map[string]any `json:"payload,omitempty"`
	Timestamp int64          `json:"timestamp"`
}

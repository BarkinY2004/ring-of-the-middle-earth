package cache

import (
	"testing"

	"rotr/option-b/internal/config"
)

func TestDarkViewRingBearerRegionAlwaysEmpty(t *testing.T) {
	c := NewWorldStateCache(map[string]config.UnitDef{
		"ring-bearer": {ID: "ring-bearer", Class: "RingBearer", Side: "FREE_PEOPLES"},
	})
	raw := `{"turn":1,"units":[{"id":"ring-bearer","currentRegion":"mordor","strength":1,"status":"ACTIVE","side":"FREE_PEOPLES","class":"RingBearer"}],"regions":[],"paths":[]}`
	if err := c.ApplySnapshotFromJSON([]byte(raw), true); err != nil {
		t.Fatal(err)
	}
	dv := c.DarkViewCopy()
	if dv.RingBearerRegion != "" {
		t.Fatalf("dark view must never store true region, got %q", dv.RingBearerRegion)
	}
}

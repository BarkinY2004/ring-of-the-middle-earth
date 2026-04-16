package kafka

import (
	"bytes"
	_ "embed"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	goavro "github.com/linkedin/goavro/v2"
)

//go:embed order_submitted.avsc
var orderSubmittedAvroSchema string

func compactAvroJSON(s string) string {
	var m any
	if json.Unmarshal([]byte(s), &m) != nil {
		return strings.TrimSpace(s)
	}
	b, err := json.Marshal(m)
	if err != nil {
		return strings.TrimSpace(s)
	}
	return string(b)
}

func registerOrderSubmittedSchema(srBase string) (int, error) {
	srBase = strings.TrimRight(strings.TrimSpace(srBase), "/")
	schema := compactAvroJSON(orderSubmittedAvroSchema)
	body, err := json.Marshal(map[string]string{"schema": schema})
	if err != nil {
		return 0, err
	}
	url := srBase + "/subjects/game.orders.raw-value/versions"
	resp, err := http.Post(url, "application/vnd.schemaregistry.v1+json", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return 0, fmt.Errorf("schema registry %s: %s: %s", url, resp.Status, string(raw))
	}
	var out struct {
		ID int `json:"id"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return 0, fmt.Errorf("decode schema response: %w body=%s", err, string(raw))
	}
	if out.ID == 0 {
		return 0, fmt.Errorf("schema id missing: %s", string(raw))
	}
	return out.ID, nil
}

func newOrderCodec() (*goavro.Codec, error) {
	return goavro.NewCodec(orderSubmittedAvroSchema)
}

// EncodeOrderSubmittedConfluent encodes HTTP JSON order body as Confluent wire-format Avro (magic + schema id + payload).
func EncodeOrderSubmittedConfluent(codec *goavro.Codec, schemaID int, jsonOrder []byte) ([]byte, error) {
	var m map[string]any
	if err := json.Unmarshal(jsonOrder, &m); err != nil {
		return nil, err
	}
	pid, _ := m["playerId"].(string)
	uid, _ := m["unitId"].(string)
	ot, _ := m["orderType"].(string)
	turn := int32(0)
	switch v := m["turn"].(type) {
	case float64:
		turn = int32(v)
	case int:
		turn = int32(v)
	case int32:
		turn = v
	}
	ts := time.Now().UnixMilli()
	if v, ok := m["timestamp"].(float64); ok {
		ts = int64(v)
	}
	if v, ok := m["timestamp"].(int64); ok {
		ts = v
	}
	native := map[string]any{
		"playerId":  pid,
		"unitId":    uid,
		"orderType": ot,
		"payload":   goavro.Union("null", "bytes", nil),
		"turn":      int32(turn),
		"timestamp": int64(ts),
	}
	avro, err := codec.BinaryFromNative(nil, native)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 5+len(avro))
	out[0] = 0
	binary.BigEndian.PutUint32(out[1:], uint32(schemaID))
	copy(out[5:], avro)
	return out, nil
}

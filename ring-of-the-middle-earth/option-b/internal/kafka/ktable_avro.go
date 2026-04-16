package kafka

import (
	"bytes"
	"encoding/binary"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	goavro "github.com/linkedin/goavro/v2"
)

//go:embed ktable_envelope.avsc
var ktableEnvelopeAvsc string

// KTableAvro wires Confluent Avro (KTableJsonEnvelope) for KTable topics when Schema Registry is enabled.
type KTableAvro struct {
	codec *goavro.Codec
	ids   map[string]int // topic name (e.g. game.events.unit) -> schema id
}

func newKTableAvro(srBase string) (*KTableAvro, error) {
	srBase = strings.TrimRight(strings.TrimSpace(srBase), "/")
	schema := compactAvroJSON(ktableEnvelopeAvsc)
	codec, err := goavro.NewCodec(ktableEnvelopeAvsc)
	if err != nil {
		return nil, err
	}
	subjects := []string{
		"game.session-value",
		"game.events.unit-value",
		"game.events.path-value",
		"game.events.region-value",
		"game.broadcast-value",
		"game.ring.position-value",
		"game.ring.detection-value",
	}
	ids := make(map[string]int, len(subjects))
	for _, sub := range subjects {
		id, err := postSchema(srBase, sub, schema)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", sub, err)
		}
		topic := strings.TrimSuffix(sub, "-value")
		ids[topic] = id
	}
	return &KTableAvro{codec: codec, ids: ids}, nil
}

func postSchema(srBase, subject, schema string) (int, error) {
	body, err := json.Marshal(map[string]string{"schema": schema})
	if err != nil {
		return 0, err
	}
	url := srBase + "/subjects/" + subject + "/versions"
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
		return 0, err
	}
	if out.ID == 0 {
		return 0, fmt.Errorf("missing schema id: %s", string(raw))
	}
	return out.ID, nil
}

func (k *KTableAvro) encode(topic string, jsonPayload []byte) ([]byte, error) {
	if k == nil || k.codec == nil {
		return jsonPayload, nil
	}
	sid := k.ids[topic]
	if sid == 0 {
		return jsonPayload, nil
	}
	native := map[string]any{"json": string(jsonPayload)}
	avro, err := k.codec.BinaryFromNative(nil, native)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 5+len(avro))
	out[0] = 0
	binary.BigEndian.PutUint32(out[1:], uint32(sid))
	copy(out[5:], avro)
	return out, nil
}

// DecodeKTablePayload returns JSON bytes; if value is not Confluent Avro envelope, returns input unchanged.
func DecodeKTablePayload(value []byte) ([]byte, error) {
	if len(value) < 5 || value[0] != 0 {
		return value, nil
	}
	// Minimal Avro OCF decode: skip 5-byte header, remainder is binary Avro payload without schema.
	// goavro needs codec — use embedded schema.
	codec, err := goavro.NewCodec(ktableEnvelopeAvsc)
	if err != nil {
		return nil, err
	}
	native, _, err := codec.NativeFromBinary(value[5:])
	if err != nil {
		return value, nil // not our envelope; treat as raw JSON
	}
	m, ok := native.(map[string]any)
	if !ok {
		return value, nil
	}
	j, _ := m["json"].(string)
	if j == "" {
		return value, nil
	}
	return []byte(j), nil
}

package kafka

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	goavro "github.com/linkedin/goavro/v2"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Bundle: producer + optional engine consumer + per-instance SSE fan-out consumer.
type Bundle struct {
	prod *kgo.Client
	txn  *kgo.Client // leader-only transactional producer for state batches (§13 EOS-style publish)

	engine *kgo.Client
	fan    *kgo.Client

	OnValidated func([]byte)
	OnFanout    func(topic string, key, value []byte)

	orderCodec    *goavro.Codec
	orderSchemaID int

	ktable *KTableAvro // nil without Schema Registry
}

type BundleConfig struct {
	Brokers             []string
	InstanceID          string
	EngineLeader        bool
	SchemaRegistryURL   string
	OnValidated         func([]byte)
	OnFanout            func(topic string, key, value []byte)
}

func NewBundle(cfg BundleConfig) (*Bundle, error) {
	if len(cfg.Brokers) == 0 {
		return nil, nil
	}
	inst := cfg.InstanceID
	if inst == "" {
		inst = "local"
	}
	prod, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.RequiredAcksAll(),
	)
	if err != nil {
		return nil, err
	}
	b := &Bundle{prod: prod, OnValidated: cfg.OnValidated, OnFanout: cfg.OnFanout}

	if u := strings.TrimSpace(cfg.SchemaRegistryURL); u != "" {
		codec, err := newOrderCodec()
		if err != nil {
			prod.Close()
			return nil, err
		}
		sid, err := registerOrderSubmittedSchema(u)
		if err != nil {
			prod.Close()
			return nil, err
		}
		b.orderCodec = codec
		b.orderSchemaID = sid

		kt, err := newKTableAvro(u)
		if err != nil {
			prod.Close()
			return nil, err
		}
		b.ktable = kt
	}

	if cfg.EngineLeader && strings.TrimSpace(os.Getenv("KAFKA_STATE_TXN_DISABLE")) == "" {
		tid := strings.TrimSpace(os.Getenv("KAFKA_STATE_TXN_ID"))
		if tid == "" {
			tid = "rotr-engine-" + inst
		}
		txnCl, err := kgo.NewClient(
			kgo.SeedBrokers(cfg.Brokers...),
			kgo.TransactionalID(tid),
			kgo.RequiredAcksAll(),
		)
		if err != nil {
			prod.Close()
			return nil, err
		}
		b.txn = txnCl
	}

	if cfg.EngineLeader && cfg.OnValidated != nil {
		ec, err := kgo.NewClient(
			kgo.SeedBrokers(cfg.Brokers...),
			kgo.ConsumerGroup("rotr-engine"),
			kgo.ConsumeTopics("game.orders.validated"),
		)
		if err != nil {
			if b.txn != nil {
				b.txn.Close()
			}
			prod.Close()
			return nil, err
		}
		b.engine = ec
		go b.engineLoop()
	}

	if cfg.OnFanout != nil {
		group := "rotr-sse-" + inst
		fc, err := kgo.NewClient(
			kgo.SeedBrokers(cfg.Brokers...),
			kgo.ConsumerGroup(group),
			kgo.ConsumeTopics(
				"game.broadcast",
				"game.events.unit",
				"game.events.region",
				"game.events.path",
				"game.ring.position",
				"game.ring.detection",
			),
		)
		if err != nil {
			if b.engine != nil {
				b.engine.Close()
			}
			if b.txn != nil {
				b.txn.Close()
			}
			prod.Close()
			return nil, err
		}
		b.fan = fc
		go b.fanoutLoop()
	}

	return b, nil
}

func (b *Bundle) engineLoop() {
	for b.engine != nil {
		fetches := b.engine.PollFetches(context.Background())
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				log.Printf("engine kafka: %v", e.Err)
			}
		}
		fetches.EachRecord(func(r *kgo.Record) {
			if b.OnValidated != nil {
				b.OnValidated(append([]byte(nil), r.Value...))
			}
		})
	}
}

func (b *Bundle) fanoutLoop() {
	for b.fan != nil {
		fetches := b.fan.PollFetches(context.Background())
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				log.Printf("fanout kafka: %v", e.Err)
			}
		}
		fetches.EachRecord(func(r *kgo.Record) {
			if b.OnFanout != nil {
				val := append([]byte(nil), r.Value...)
				if dec, err := DecodeKTablePayload(val); err == nil {
					val = dec
				}
				b.OnFanout(r.Topic, r.Key, val)
			}
		})
	}
}

func (b *Bundle) produce(ctx context.Context, r *kgo.Record) error {
	results := b.prod.ProduceSync(ctx, r)
	for _, pr := range results {
		if pr.Err != nil {
			return pr.Err
		}
	}
	return nil
}

// EncodeKTableValue wraps JSON as KTableJsonEnvelope Avro when Schema Registry is enabled.
func (b *Bundle) EncodeKTableValue(topic string, json []byte) ([]byte, error) {
	if b == nil || b.ktable == nil {
		return json, nil
	}
	return b.ktable.encode(topic, json)
}

// PublishTxn commits a batch of records in one Kafka transaction (leader txn client), or uses the non-transactional producer.
func (b *Bundle) PublishTxn(ctx context.Context, recs []*kgo.Record) error {
	if b == nil || len(recs) == 0 {
		return nil
	}
	cl := b.prod
	useTxn := b.txn != nil
	if useTxn {
		cl = b.txn
		if err := b.txn.BeginTransaction(); err != nil {
			return err
		}
	}
	results := cl.ProduceSync(ctx, recs...)
	for _, pr := range results {
		if pr.Err != nil {
			if useTxn {
				_ = b.txn.EndTransaction(ctx, kgo.TryAbort)
			}
			return pr.Err
		}
	}
	if useTxn {
		if err := cl.Flush(ctx); err != nil {
			_ = b.txn.EndTransaction(ctx, kgo.TryAbort)
			return err
		}
		return b.txn.EndTransaction(ctx, kgo.TryCommit)
	}
	return nil
}

func (b *Bundle) ProduceRawOrder(ctx context.Context, playerID string, jsonPayload []byte) error {
	if b == nil || b.prod == nil {
		return nil
	}
	val := jsonPayload
	if b.orderCodec != nil && b.orderSchemaID > 0 {
		enc, err := EncodeOrderSubmittedConfluent(b.orderCodec, b.orderSchemaID, jsonPayload)
		if err != nil {
			return err
		}
		val = enc
	}
	return b.produce(ctx, &kgo.Record{Topic: "game.orders.raw", Key: []byte(playerID), Value: val})
}

func (b *Bundle) ProduceJSON(ctx context.Context, topic, key string, v any) error {
	if b == nil || b.prod == nil {
		return nil
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	val, err := b.EncodeKTableValue(topic, raw)
	if err != nil {
		return err
	}
	return b.produce(ctx, &kgo.Record{Topic: topic, Key: []byte(key), Value: val})
}

func (b *Bundle) ProduceBytes(ctx context.Context, topic, key string, value []byte) error {
	if b == nil || b.prod == nil {
		return nil
	}
	val, err := b.EncodeKTableValue(topic, value)
	if err != nil {
		return err
	}
	return b.produce(ctx, &kgo.Record{Topic: topic, Key: []byte(key), Value: val})
}

// ProduceGameOverOnce sends a GameOver envelope to game.broadcast (idempotent producer + stable key).
func (b *Bundle) ProduceGameOverOnce(ctx context.Context, turn int, winner, cause string) error {
	if b == nil || b.prod == nil {
		return nil
	}
	payload := map[string]any{
		"type":      "GameOver",
		"winner":    winner,
		"cause":     cause,
		"turn":      turn,
		"timestamp": time.Now().UnixMilli(),
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	key := "game-over-" + strconv.Itoa(turn)
	val, err := b.EncodeKTableValue("game.broadcast", raw)
	if err != nil {
		return err
	}
	return b.produce(ctx, &kgo.Record{Topic: "game.broadcast", Key: []byte(key), Value: val})
}

func (b *Bundle) Close() {
	if b.engine != nil {
		b.engine.Close()
		b.engine = nil
	}
	if b.fan != nil {
		b.fan.Close()
		b.fan = nil
	}
	if b.txn != nil {
		b.txn.Close()
		b.txn = nil
	}
	if b.prod != nil {
		b.prod.Close()
		b.prod = nil
	}
}

func SplitBrokers(seed string) []string {
	seed = strings.TrimSpace(seed)
	if seed == "" {
		return nil
	}
	return strings.Split(seed, ",")
}

func InstanceID() string {
	if v := os.Getenv("INSTANCE_ID"); v != "" {
		return v
	}
	return "local"
}

func EngineLeader() bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv("KAFKA_ENGINE_LEADER")))
	return v != "false" && v != "0"
}

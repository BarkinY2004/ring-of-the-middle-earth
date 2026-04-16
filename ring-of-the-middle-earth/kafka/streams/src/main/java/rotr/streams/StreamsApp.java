package rotr.streams;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.Stores;

/**
 * Topology 1: order validation + duplicate detection + Topology 2 route risk (spec Part 2 §11–§12).
 * When {@code SCHEMA_REGISTRY_URL} is set, {@code game.orders.raw} values are Confluent Avro
 * ({@link OrderSubmitted}); KTable source topics use {@code KTableJsonEnvelope} Avro (json
 * field) per spec Avro on all state topics. Without Schema Registry, all values are UTF-8 JSON
 * strings.
 */
public class StreamsApp {

  public static void main(String[] args) {
    String bootstrap = env("BOOTSTRAP_SERVERS", "localhost:9092");
    String srUrl = env("SCHEMA_REGISTRY_URL", "");
    Map<String, Object> cfg = new HashMap<>();
    cfg.put(StreamsConfig.APPLICATION_ID_CONFIG, "rotr-order-streams");
    cfg.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    cfg.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
    cfg.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
    cfg.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.AT_LEAST_ONCE);

    StreamsBuilder b = new StreamsBuilder();

    var dedupBuilder =
        Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(OrderValidateTransformer.STORE_DEDUP),
            Serdes.String(),
            Serdes.String());
    b.addStateStore(dedupBuilder);

    if (srUrl.isBlank()) {
      addGlobalKvStrings(b, OrderValidateTransformer.STORE_SESSION, "game.session");
      addGlobalKvStrings(b, OrderValidateTransformer.STORE_UNITS, "game.events.unit");
      addGlobalKvStrings(b, OrderValidateTransformer.STORE_PATHS, "game.events.path");
      addGlobalKvStrings(b, OrderValidateTransformer.STORE_REGIONS, "game.events.region");
    } else {
      Map<String, String> serdeCfg =
          Map.of(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, srUrl);
      GenericAvroSerde avroG = new GenericAvroSerde();
      avroG.configure(serdeCfg, false);
      addGlobalKvAvro(b, OrderValidateTransformer.STORE_SESSION, "game.session", avroG);
      addGlobalKvAvro(b, OrderValidateTransformer.STORE_UNITS, "game.events.unit", avroG);
      addGlobalKvAvro(b, OrderValidateTransformer.STORE_PATHS, "game.events.path", avroG);
      addGlobalKvAvro(b, OrderValidateTransformer.STORE_REGIONS, "game.events.region", avroG);
    }

    KStream<String, String> rawJson;
    if (srUrl.isBlank()) {
      rawJson =
          b.stream("game.orders.raw", Consumed.with(Serdes.String(), Serdes.String()));
    } else {
      Map<String, String> serdeCfg =
          Map.of(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, srUrl);
      GenericAvroSerde avroSerde = new GenericAvroSerde();
      avroSerde.configure(serdeCfg, false);
      KStream<String, GenericRecord> avroIn =
          b.stream("game.orders.raw", Consumed.with(Serdes.String(), avroSerde));
      rawJson =
          avroIn.mapValues(
              rec -> {
                try {
                  return AvroConverters.orderSubmittedToJson(rec);
                } catch (Exception e) {
                  return "{\"orderType\":\"\",\"unitId\":\"\",\"playerId\":\"\",\"turn\":-1}";
                }
              });
    }

    KStream<String, String> keyed =
        rawJson.selectKey((k, v) -> JsonUtil.unitId(v).isEmpty() ? k : JsonUtil.unitId(v));

    KStream<String, String> processed =
        keyed.transform(
            OrderValidateTransformer::new,
            OrderValidateTransformer.STORE_DEDUP,
            OrderValidateTransformer.STORE_SESSION,
            OrderValidateTransformer.STORE_UNITS,
            OrderValidateTransformer.STORE_PATHS,
            OrderValidateTransformer.STORE_REGIONS);

    @SuppressWarnings("deprecation")
    KStream<String, String>[] branches =
        processed.branch(
            (k, v) -> v != null && !v.startsWith("DLQ:"),
            (k, v) -> v != null && v.startsWith("DLQ:"));
    branches[0].to("game.orders.validated", Produced.with(Serdes.String(), Serdes.String()));
    branches[1]
        .mapValues(v -> v.substring(4))
        .to("game.dlq", Produced.with(Serdes.String(), Serdes.String()));

    KafkaStreams streams = new KafkaStreams(b.build(), new StreamsConfig(cfg));
    streams.start();
    Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
  }

  private static void addGlobalKvStrings(StreamsBuilder b, String storeName, String topic) {
    var storeBuilder =
        Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(storeName), Serdes.String(), Serdes.String());
    b.addGlobalStore(
        storeBuilder,
        topic,
        Consumed.with(Serdes.String(), Serdes.String()),
        GlobalStoreUpdater.supplier(storeName));
  }

  private static void addGlobalKvAvro(
      StreamsBuilder b, String storeName, String topic, GenericAvroSerde avroSerde) {
    var storeBuilder =
        Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(storeName), Serdes.String(), Serdes.String());
    b.addGlobalStore(
        storeBuilder,
        topic,
        Consumed.with(Serdes.String(), avroSerde),
        GlobalStoreUpdaterAvro.supplier(storeName));
  }

  private static String env(String k, String def) {
    String v = System.getenv(k);
    return v == null || v.isBlank() ? def : v;
  }
}

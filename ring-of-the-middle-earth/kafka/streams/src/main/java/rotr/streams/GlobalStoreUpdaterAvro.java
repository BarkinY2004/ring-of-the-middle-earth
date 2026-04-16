package rotr.streams;

import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;

/** Materializes Avro {@code KTableJsonEnvelope} (json field) into the same UTF-8 JSON string global stores expect. */
final class GlobalStoreUpdaterAvro implements Processor<String, GenericRecord, Void, Void> {
  private final String storeName;
  private KeyValueStore<String, String> store;

  GlobalStoreUpdaterAvro(String storeName) {
    this.storeName = storeName;
  }

  static ProcessorSupplier<String, GenericRecord, Void, Void> supplier(String storeName) {
    return () -> new GlobalStoreUpdaterAvro(storeName);
  }

  @Override
  @SuppressWarnings("unchecked")
  public void init(ProcessorContext<Void, Void> context) {
    store = (KeyValueStore<String, String>) context.getStateStore(storeName);
  }

  @Override
  public void process(Record<String, GenericRecord> record) {
    if (record.key() == null) {
      return;
    }
    GenericRecord gr = record.value();
    if (gr == null) {
      store.delete(record.key());
      return;
    }
    Object j = gr.get("json");
    String json = j == null ? "" : j.toString();
    if (json.isBlank()) {
      store.delete(record.key());
    } else {
      store.put(record.key(), json);
    }
  }

  @Override
  public void close() {}
}

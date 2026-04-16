package rotr.streams;

import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;

/**
 * Keeps a global key-value store in sync with its source topic (Kafka Streams {@code addGlobalStore}
 * pattern).
 */
final class GlobalStoreUpdater implements Processor<String, String, Void, Void> {
  private final String storeName;
  private KeyValueStore<String, String> store;

  GlobalStoreUpdater(String storeName) {
    this.storeName = storeName;
  }

  static ProcessorSupplier<String, String, Void, Void> supplier(String storeName) {
    return () -> new GlobalStoreUpdater(storeName);
  }

  @Override
  @SuppressWarnings("unchecked")
  public void init(ProcessorContext<Void, Void> context) {
    store = (KeyValueStore<String, String>) context.getStateStore(storeName);
  }

  @Override
  public void process(Record<String, String> record) {
    if (record.key() == null) {
      return;
    }
    if (record.value() == null || record.value().isBlank()) {
      store.delete(record.key());
    } else {
      store.put(record.key(), record.value());
    }
  }

  @Override
  public void close() {}
}

/*package com.kafka.kafka_streaming_application.service;

import com.kafka.kafka_streaming_application.model.ActivityKey;
import com.kafka.kafka_streaming_application.model.CombinedResult;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.*;
import org.apache.kafka.streams.state.*;
import org.apache.kafka.streams.processor.api.Transformer;
import java.time.Duration;

public class TTLEvictorTransformer
        implements Transformer<ActivityKey, CombinedResult, KeyValue<ActivityKey, CombinedResult>> {

    private final long ttlMs;
    private KeyValueStore<ActivityKey, CombinedResult> store;

    public TTLEvictorTransformer(Duration ttl) {
        this.ttlMs = ttl.toMillis();
    }

    @Override
    @SuppressWarnings("unchecked")
    public void init(ProcessorContext context) {
        this.store = (KeyValueStore<ActivityKey, CombinedResult>)
                context.getStateStore("combined-store");

        context.schedule(
                Duration.ofSeconds(5),
                PunctuationType.WALL_CLOCK_TIME,
                this::evictExpired
        );
    }

    private void evictExpired(long now) {
        try (KeyValueIterator<ActivityKey, CombinedResult> it = store.all()) {
            while (it.hasNext()) {
                KeyValue<ActivityKey, CombinedResult> kv = it.next();
                if (now - kv.value.getLastUpdatedAt() > ttlMs) {
                    store.delete(kv.key);
                }
            }
        }
    }



    @Override
    public void close() {}

    @Override
    public KeyValue<ActivityKey, CombinedResult> transform(ActivityKey key, CombinedResult value) {
        if (value != null) {
            store.put(key, value);
        }
        return KeyValue.pair(key, value);
    }


}
*/
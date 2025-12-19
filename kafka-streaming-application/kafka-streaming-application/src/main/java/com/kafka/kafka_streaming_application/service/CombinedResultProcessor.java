package com.kafka.kafka_streaming_application.service;

import com.kafka.kafka_streaming_application.model.*;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.*;

import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;

import java.time.Duration;

public class CombinedResultProcessor
        implements Processor<ActivityKey, TaggedPermissionEvent, ActivityKey, CombinedResult> {

    private static final long TTL_MS = Duration.ofSeconds(15).toMillis();

    private ProcessorContext<ActivityKey, CombinedResult> context;
    private KeyValueStore<ActivityKey, CombinedResult> store;

    @Override
    public void init(ProcessorContext<ActivityKey, CombinedResult> context) {
        this.context = context;
        this.store = context.getStateStore("combined-store");

        // 🔥 WALL CLOCK TTL EVICTION
        context.schedule(
                Duration.ofSeconds(5),
                PunctuationType.WALL_CLOCK_TIME,
                this::evictExpired
        );
    }

    @Override
    public void process(Record<ActivityKey, TaggedPermissionEvent> record) {
        ActivityKey key = record.key();
        TaggedPermissionEvent tagged = record.value();

        CombinedResult state = store.get(key);
        if (state == null) {
            state = new CombinedResult();
        }

        Permission p = tagged.getEvent().toPermisssionEnum();

        if (tagged.getSource() == SourceType.EQUITY) {
            state.setEquityPermission(p);
        } else {
            state.setDebtPermission(p);
        }

        state.setPermittedId(tagged.getEvent().getPermittedId());
        state.recalculateScope();
        state.touch();

        store.put(key, state);

        // 🔥 PARTIAL RESULT EMITTED IMMEDIATELY
        context.forward(record.withValue(state));
    }

    private void evictExpired(long now) {
        try (KeyValueIterator<ActivityKey, CombinedResult> it = store.all()) {
            while (it.hasNext()) {
                KeyValue<ActivityKey, CombinedResult> kv = it.next();
                if (now - kv.value.getLastUpdatedAt() > TTL_MS) {
                    store.delete(kv.key);
                }
            }
        }
    }
}

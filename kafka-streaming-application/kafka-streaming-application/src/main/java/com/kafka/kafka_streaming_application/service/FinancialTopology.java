package com.kafka.kafka_streaming_application.service;

import com.kafka.kafka_streaming_application.model.*;
import com.kafka.kafka_streaming_application.serdes.JsonSerde;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.state.Stores;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class FinancialTopology {

    @Bean
    public Topology topology() {
        System.out.println("Topology");
        Topology topology = new Topology();

        topology.addSource(
                "source",
                "equity-act",
                "debt-act"
        );

        topology.addProcessor(
                "combined-processor",
                CombinedResultProcessor::new,
                "source"
        );

        topology.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore("combined-store"),
                        new JsonSerde<>(ActivityKey.class),
                        new JsonSerde<>(CombinedResult.class)
                ),
                "combined-processor"
        );

        topology.addSink(
                "sink",
                "output-act",
                "combined-processor"
        );

        return topology;
    }
}

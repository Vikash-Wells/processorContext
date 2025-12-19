package com.kafka.kafka_streaming_application.config;

import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.KafkaStreamsCustomizer;
import org.springframework.stereotype.Component;

@Component
public class StreamsStateListener {

    @Bean
    public KafkaStreamsCustomizer customizer() {
        return streams ->
                streams.setStateListener((newState, oldState) ->
                        System.out.println(
                                "Kafka Streams state changed from "
                                        + oldState + " to " + newState
                        ));
    }
}

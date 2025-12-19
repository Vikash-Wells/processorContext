package com.kafka.kafka_streaming_application.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class TaggedPermissionEvent {
    private SourceType source;
    private PermissionEvent event;


}

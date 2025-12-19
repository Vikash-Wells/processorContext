package com.kafka.kafka_streaming_application.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ActivityKey {
    private Long permittedTypeId;
    private String dealCompanyId;
}

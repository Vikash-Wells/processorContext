package com.kafka.kafka_streaming_application.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class PermissionEvent {
    @JsonProperty("PermittedID")
    private  Long permittedId;

    @JsonProperty
    private Permission permission;

    @JsonProperty("Scope")
    private Scope scope;

    public Permission toPermisssionEnum(){
        return this.permission;
    }

}

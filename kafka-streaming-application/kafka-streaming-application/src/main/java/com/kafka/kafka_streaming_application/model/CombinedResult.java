package com.kafka.kafka_streaming_application.model;

import lombok.AllArgsConstructor;
import lombok.Data;

@Data
@AllArgsConstructor
public class CombinedResult {
    private Long permittedId;
    private Permission equityPermission;
    private Permission debtPermission;
    private String scope;
    private long lastUpdatedAt;

    // Default constructor
    public CombinedResult() {
        touch();
    }

    // Copy constructor
    public CombinedResult(CombinedResult other) {
        if (other != null) {
            this.equityPermission = other.equityPermission;
            this.debtPermission = other.debtPermission;
            this.permittedId = other.permittedId;
            this.scope = other.scope;
        }
    }

    public void touch() {
        this.lastUpdatedAt = System.currentTimeMillis();
    }



    public void recalculateScope() {
        boolean equityAllowed = equityPermission != null && equityPermission == Permission.PERMITTED;
        boolean debtAllowed = debtPermission != null && debtPermission == Permission.PERMITTED;

        if (equityAllowed && debtAllowed) {
            this.scope = "ALL";
        } else if (equityAllowed) {
            this.scope = "EQ";
        } else if (debtAllowed) {
            this.scope = "FI";
        } else {
            this.scope = "NONE";
        }
    }
}

package com.kafka.kafka_streaming_application.service;


import com.kafka.kafka_streaming_application.model.Permission;
import lombok.AllArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@AllArgsConstructor
public class ScopeCalculator {
    public static String calculatorScope(Permission equityPermission, Permission debtPermission){
        boolean eqPermitted= equityPermission== Permission.PERMITTED;
        boolean debtPermitted= debtPermission== Permission.PERMITTED;

        if(eqPermitted && debtPermitted)
            return "ALL";
        if (eqPermitted)
            return "EQ";
        return "FI";
    }
}

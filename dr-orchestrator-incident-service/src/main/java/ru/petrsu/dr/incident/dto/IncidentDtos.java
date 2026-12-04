package ru.petrsu.dr.incident.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Map;

public final class IncidentDtos {
    private IncidentDtos() {}

    public record IncidentEventDto(
            String outerId,
            @JsonProperty("source_fqdn") String sourceFqdn,
            @JsonProperty("system_code") String systemCode,
            @JsonProperty("source_type") String sourceType,
            String scriptCode,
            String description,
            Map<String, Object> param
    ) {}

    public record ScriptRunCommandDto(
            String runId,
            Long incidentId,
            String systemCode,
            String scriptCode,
            String state,
            String action,
            Map<String, Object> parameters
    ) {}
}

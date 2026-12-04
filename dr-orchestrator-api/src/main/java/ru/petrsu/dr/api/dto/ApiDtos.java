package ru.petrsu.dr.api.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import java.time.Instant;
import java.util.Map;

public final class ApiDtos {
    private ApiDtos() {}

    public record SystemDto(
            Long id,
            @NotBlank String name,
            @NotBlank String systemCode,
            String status,
            Instant createdAt
    ) {}

    public record ScriptStructureDto(
            Long id,
            @NotBlank String name,
            @NotBlank String scriptCode,
            String description,
            Map<String, String> parameterRegexes,
            Map<String, Object> defaultParameters,
            Integer autoRunIntervalMinutes
    ) {}

    public record ManualIncidentRequest(
            @NotBlank String systemCode,
            String sourceType,
            String description,
            String scriptCode,
            Map<String, Object> param
    ) {
        public String resolvedSourceType() {
            return (sourceType == null || sourceType.isBlank()) ? "MANUAL" : sourceType;
        }
    }

    public record IncidentEventDto(
            String outerId,
            String sourceFqdn,
            @JsonProperty("system_code") String systemCode,
            @JsonProperty("source_type") String sourceType,
            String scriptCode,
            String description,
            Map<String, Object> param
    ) {}

    public record AgentRegistrationRequest(
            Long systemId,
            String fqdn,
            String version,
            Map<String, Object> config
    ) {}

    public record AgentRegistrationResponse(
            Long agentId,
            String status,
            String error,
            String message
    ) {}
}

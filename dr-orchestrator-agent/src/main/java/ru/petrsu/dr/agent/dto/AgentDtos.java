package ru.petrsu.dr.agent.dto;

import java.util.Map;

public final class AgentDtos {
    private AgentDtos() {}

    public record AgentCommandDto(
            String commandId,
            String runId,
            String incidentId,
            String targetFqdn,
            String stepId,
            String action,
            Map<String, Object> payload
    ) {}

    public record AgentResponseDto(
            String runId,
            String stepId,
            String agentFqdn,
            String status,
            int executionCode,
            String message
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

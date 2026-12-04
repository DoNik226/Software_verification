package ru.petrsu.dr.processor.dto;

import java.util.Map;

public final class ProcessorDtos {
    private ProcessorDtos() {}

    public enum ScriptRunStatus {
        INITIATED, IN_PROGRESS, COMPLETED, FAILED, ERROR, FINISHED_WITH_DIAG
    }

    public enum StepStatus {
        PENDING, IN_PROGRESS, AWAITING_RESULT, COMPLETED, FAILED, SKIPPED, COLLECT_DIAGNOSTICS
    }

    public record ScriptRunCommandDto(
            String runId,
            Long incidentId,
            String systemCode,
            String scriptCode,
            String state,
            String action,
            Map<String, Object> parameters
    ) {}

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

    public record DiagnosticCompleteDto(
            String runId,
            String incidentId,
            String fileName,
            String s3Bucket,
            String s3ObjectKey,
            long fileSizeBytes,
            String status
    ) {}
}

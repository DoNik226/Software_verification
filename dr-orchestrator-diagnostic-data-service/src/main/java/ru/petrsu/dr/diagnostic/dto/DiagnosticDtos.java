package ru.petrsu.dr.diagnostic.dto;

public final class DiagnosticDtos {
    private DiagnosticDtos() {}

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

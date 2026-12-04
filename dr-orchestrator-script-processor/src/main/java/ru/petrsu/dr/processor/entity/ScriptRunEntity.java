package ru.petrsu.dr.processor.entity;

import jakarta.persistence.*;
import lombok.*;
import java.time.Instant;

@Entity
@Table(name = "composite_script_runs")
@Getter @Setter @NoArgsConstructor @AllArgsConstructor @Builder
public class ScriptRunEntity {
    @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "run_id", nullable = false, unique = true, length = 64)
    private String runId;

    @Column(name = "incident_id", nullable = false)
    private Long incidentId;

    @Column(name = "script_code", nullable = false, length = 100)
    private String scriptCode;

    @Column(nullable = false, length = 64)
    private String action;

    @Column(nullable = false, length = 32)
    private String status;

    @Column(name = "error_reason", columnDefinition = "TEXT")
    private String errorReason;

    @Column(name = "diagnostic_report_ref", length = 512)
    private String diagnosticReportRef;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;
}

package ru.petrsu.dr.processor.entity;

import jakarta.persistence.*;
import lombok.*;
import java.time.Instant;

@Entity
@Table(name = "composite_script_run_steps")
@Getter @Setter @NoArgsConstructor @AllArgsConstructor @Builder
public class ScriptRunStepEntity {
    @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "run_id", nullable = false, length = 64)
    private String runId;

    @Column(name = "step_code", nullable = false, length = 128)
    private String stepCode;

    @Column(name = "step_order", nullable = false)
    private Integer stepOrder;

    @Column(nullable = false, length = 32)
    private String status;

    @Column(name = "skip_reason", columnDefinition = "TEXT")
    private String skipReason;

    @Column(name = "error_details", columnDefinition = "TEXT")
    private String errorDetails;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;
}

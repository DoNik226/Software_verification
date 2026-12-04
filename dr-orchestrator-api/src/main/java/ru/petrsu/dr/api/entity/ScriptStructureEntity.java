package ru.petrsu.dr.api.entity;

import jakarta.persistence.*;
import lombok.*;
import java.time.Instant;

@Entity
@Table(name = "parameter_structures")
@Getter @Setter @NoArgsConstructor @AllArgsConstructor @Builder
public class ScriptStructureEntity {
    @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String name;

    @Column(name = "script_code", nullable = false, unique = true, length = 100)
    private String scriptCode;

    @Column(columnDefinition = "TEXT")
    private String description;

    @Column(name = "parameter_regexes_json", columnDefinition = "TEXT")
    private String parameterRegexesJson;

    @Column(name = "default_parameters_json", columnDefinition = "TEXT")
    private String defaultParametersJson;

    @Column(name = "auto_run_interval_minutes")
    private Integer autoRunIntervalMinutes;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;
}

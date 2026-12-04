package ru.petrsu.dr.incident.entity;

import jakarta.persistence.*;
import lombok.*;
import java.time.Instant;

@Entity
@Table(name = "incidents")
@Getter @Setter @NoArgsConstructor @AllArgsConstructor @Builder
public class IncidentEntity {
    @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "outer_id", unique = true, length = 128)
    private String outerId;

    @Column(name = "source_fqdn")
    private String sourceFqdn;

    @Column(name = "system_id", nullable = false)
    private Long systemId;

    @Column(name = "system_code", nullable = false, length = 100)
    private String systemCode;

    @Column(name = "source_type", nullable = false, length = 32)
    private String sourceType;

    @Column(name = "script_code", length = 100)
    private String scriptCode;

    @Column(columnDefinition = "TEXT")
    private String description;

    @Column(name = "parameters_json", columnDefinition = "TEXT")
    private String parametersJson;

    @Column(nullable = false, length = 32)
    private String status;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;
}

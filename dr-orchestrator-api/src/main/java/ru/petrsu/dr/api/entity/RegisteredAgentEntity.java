package ru.petrsu.dr.api.entity;

import jakarta.persistence.*;
import lombok.*;
import java.time.Instant;

@Entity
@Table(name = "registered_agents")
@Getter @Setter @NoArgsConstructor @AllArgsConstructor @Builder
public class RegisteredAgentEntity {
    @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "system_id", nullable = false)
    private Long systemId;

    @Column(nullable = false)
    private String fqdn;

    @Column(nullable = false, length = 64)
    private String version;

    @Column(name = "config_json", columnDefinition = "TEXT")
    private String configJson;

    @Column(nullable = false, length = 32)
    private String status;

    @Column(name = "last_seen_at", nullable = false)
    private Instant lastSeenAt;
}

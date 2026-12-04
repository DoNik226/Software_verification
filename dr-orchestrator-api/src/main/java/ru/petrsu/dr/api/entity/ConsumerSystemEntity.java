package ru.petrsu.dr.api.entity;

import jakarta.persistence.*;
import lombok.*;
import java.time.Instant;

@Entity
@Table(name = "consumer_systems")
@Getter @Setter @NoArgsConstructor @AllArgsConstructor @Builder
public class ConsumerSystemEntity {
    @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String name;

    @Column(name = "system_code", nullable = false, unique = true, length = 100)
    private String systemCode;

    @Column(nullable = false, length = 32)
    private String status;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;
}

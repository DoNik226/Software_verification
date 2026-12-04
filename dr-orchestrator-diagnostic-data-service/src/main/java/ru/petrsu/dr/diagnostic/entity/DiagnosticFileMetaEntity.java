package ru.petrsu.dr.diagnostic.entity;

import jakarta.persistence.*;
import lombok.*;
import java.time.Instant;

@Entity
@Table(name = "diagnostic_files_meta")
@Getter @Setter @NoArgsConstructor @AllArgsConstructor @Builder
public class DiagnosticFileMetaEntity {
    @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "run_id", nullable = false, length = 64)
    private String runId;

    @Column(name = "incident_id", length = 128)
    private String incidentId;

    @Column(name = "file_name", nullable = false)
    private String fileName;

    @Column(name = "s3_bucket", nullable = false, length = 128)
    private String s3Bucket;

    @Column(name = "s3_object_key", nullable = false, length = 512)
    private String s3ObjectKey;

    @Column(name = "file_size_bytes", nullable = false)
    private Long fileSizeBytes;

    @Column(nullable = false, length = 32)
    private String status;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;
}

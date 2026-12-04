package ru.petrsu.dr.diagnostic.service;

import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.petrsu.dr.diagnostic.dto.DiagnosticDtos.DiagnosticCompleteDto;
import ru.petrsu.dr.diagnostic.entity.DiagnosticFileMetaEntity;
import ru.petrsu.dr.diagnostic.repository.DiagnosticFileMetaRepository;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;

import java.time.Instant;

@Service
@RequiredArgsConstructor
public class DiagnosticStorageService {

    private final S3Client s3Client;
    private final DiagnosticFileMetaRepository metaRepository;

    @Value("${dr.s3.bucket:dr-diagnostics}")
    private String bucket;

    public static class DiagnosticFileNotFoundException extends RuntimeException {
        public DiagnosticFileNotFoundException(String message) { super(message); }
    }

    @Transactional
    public DiagnosticCompleteDto uploadDiagnosticArchive(String runId, String incidentId, String fileName, byte[] content) {
        ensureBucketExists();
        String objectKey = runId + "/" + fileName;

        PutObjectRequest putReq = PutObjectRequest.builder()
                .bucket(bucket)
                .key(objectKey)
                .contentType("application/gzip")
                .build();
        s3Client.putObject(putReq, RequestBody.fromBytes(content));

        DiagnosticFileMetaEntity meta = metaRepository.save(DiagnosticFileMetaEntity.builder()
                .runId(runId)
                .incidentId(incidentId)
                .fileName(fileName)
                .s3Bucket(bucket)
                .s3ObjectKey(objectKey)
                .fileSizeBytes((long) content.length)
                .status("UPLOADED")
                .createdAt(Instant.now())
                .build());

        return new DiagnosticCompleteDto(
                runId, incidentId, fileName, bucket, objectKey, meta.getFileSizeBytes(), meta.getStatus()
        );
    }

    @Transactional(readOnly = true)
    public byte[] downloadDiagnosticArchive(Long metadataId) {
        DiagnosticFileMetaEntity meta = metaRepository.findById(metadataId)
                .orElseThrow(() -> new DiagnosticFileNotFoundException("Diagnostic metadata not found: " + metadataId));
        try {
            GetObjectRequest getReq = GetObjectRequest.builder()
                    .bucket(meta.getS3Bucket())
                    .key(meta.getS3ObjectKey())
                    .build();
            ResponseBytes<GetObjectResponse> bytes = s3Client.getObjectAsBytes(getReq);
            return bytes.asByteArray();
        } catch (S3Exception ex) {
            throw new DiagnosticFileNotFoundException("File not found in S3 storage: " + meta.getS3ObjectKey());
        }
    }

    private void ensureBucketExists() {
        try {
            s3Client.headBucket(HeadBucketRequest.builder().bucket(bucket).build());
        } catch (NoSuchBucketException ex) {
            s3Client.createBucket(CreateBucketRequest.builder().bucket(bucket).build());
        }
    }
}

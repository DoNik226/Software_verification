package ru.petrsu.dr.diagnostic.controller;

import lombok.RequiredArgsConstructor;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;
import ru.petrsu.dr.diagnostic.dto.DiagnosticDtos.DiagnosticCompleteDto;
import ru.petrsu.dr.diagnostic.service.DiagnosticStorageService;
import ru.petrsu.dr.diagnostic.service.DiagnosticStorageService.DiagnosticFileNotFoundException;

import java.io.IOException;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/diagnostics")
@RequiredArgsConstructor
public class DiagnosticController {

    private final DiagnosticStorageService storageService;

    @PostMapping("/upload")
    public ResponseEntity<DiagnosticCompleteDto> upload(
            @RequestParam String runId,
            @RequestParam(required = false) String incidentId,
            @RequestPart("file") MultipartFile file
    ) throws IOException {
        DiagnosticCompleteDto dto = storageService.uploadDiagnosticArchive(
                runId,
                incidentId,
                file.getOriginalFilename() != null ? file.getOriginalFilename() : "diagnostic.tar.gz",
                file.getBytes()
        );
        return ResponseEntity.status(HttpStatus.CREATED).body(dto);
    }

    @GetMapping("/{metadataId}/download")
    public ResponseEntity<byte[]> download(@PathVariable Long metadataId) {
        byte[] content = storageService.downloadDiagnosticArchive(metadataId);
        return ResponseEntity.ok()
                .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"diagnostic-" + metadataId + ".tar.gz\"")
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .body(content);
    }

    @ExceptionHandler(DiagnosticFileNotFoundException.class)
    public ResponseEntity<Map<String, String>> handleNotFound(DiagnosticFileNotFoundException ex) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of("error", ex.getMessage()));
    }
}

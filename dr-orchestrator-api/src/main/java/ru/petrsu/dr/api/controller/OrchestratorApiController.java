package ru.petrsu.dr.api.controller;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import ru.petrsu.dr.api.dto.ApiDtos.*;
import ru.petrsu.dr.api.exception.ApiExceptions.*;
import ru.petrsu.dr.api.service.OrchestratorApiService;

import java.util.Map;

@RestController
@RequestMapping("/api/v1")
@RequiredArgsConstructor
public class OrchestratorApiController {

    private final OrchestratorApiService service;

    @PostMapping("/systems")
    public ResponseEntity<SystemDto> registerSystem(@Valid @RequestBody SystemDto request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(service.registerSystem(request));
    }

    @GetMapping("/systems/{id}")
    public ResponseEntity<SystemDto> getSystemById(@PathVariable Long id) {
        return ResponseEntity.ok(service.getSystemById(id));
    }

    @PutMapping("/systems/{id}")
    public ResponseEntity<SystemDto> updateSystem(@PathVariable Long id, @RequestBody SystemDto request) {
        return ResponseEntity.ok(service.updateSystem(id, request));
    }

    @DeleteMapping("/systems/{id}")
    public ResponseEntity<Void> deleteSystem(@PathVariable Long id) {
        service.deleteSystem(id);
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/script-structures")
    public ResponseEntity<ScriptStructureDto> createScriptStructure(@Valid @RequestBody ScriptStructureDto request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(service.createScriptStructure(request));
    }

    @GetMapping("/script-structures/{id}")
    public ResponseEntity<ScriptStructureDto> getScriptStructure(@PathVariable Long id) {
        return ResponseEntity.ok(service.getScriptStructure(id));
    }

    @PutMapping("/script-structures/{id}")
    public ResponseEntity<ScriptStructureDto> updateScriptStructure(@PathVariable Long id, @RequestBody ScriptStructureDto request) {
        return ResponseEntity.ok(service.updateScriptStructure(id, request));
    }

    @DeleteMapping("/script-structures/{id}")
    public ResponseEntity<Void> deleteScriptStructure(@PathVariable Long id) {
        service.deleteScriptStructure(id);
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/incidents/manual")
    public ResponseEntity<Map<String, Object>> registerIncidentManual(@Valid @RequestBody ManualIncidentRequest request) {
        return ResponseEntity.ok(service.registerIncidentManual(request));
    }

    @PostMapping("/agents/register")
    public ResponseEntity<AgentRegistrationResponse> registerAgent(@RequestBody AgentRegistrationRequest request) {
        AgentRegistrationResponse response = service.registerAgent(request);
        if ("REJECTED".equals(response.status())) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(response);
        }
        return ResponseEntity.ok(response);
    }

    @ExceptionHandler(DuplicateSystemCodeException.class)
    public ResponseEntity<Map<String, String>> handleConflict(RuntimeException ex) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("error_message", ex.getMessage()));
    }

    @ExceptionHandler(SystemHasActiveIncidentsException.class)
    public ResponseEntity<Map<String, String>> handleActiveIncidents(SystemHasActiveIncidentsException ex) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("error_message", ex.getMessage()));
    }

    @ExceptionHandler({SystemNotFoundException.class, ScriptStructureNotFoundException.class})
    public ResponseEntity<Map<String, String>> handleNotFound(RuntimeException ex) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of("error_message", ex.getMessage()));
    }
}

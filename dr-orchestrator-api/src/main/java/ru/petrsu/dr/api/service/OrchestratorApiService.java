package ru.petrsu.dr.api.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.petrsu.dr.api.config.KafkaTopicsConfig;
import ru.petrsu.dr.api.dto.ApiDtos.*;
import ru.petrsu.dr.api.entity.ConsumerSystemEntity;
import ru.petrsu.dr.api.entity.RegisteredAgentEntity;
import ru.petrsu.dr.api.entity.ScriptStructureEntity;
import ru.petrsu.dr.api.exception.ApiExceptions.*;
import ru.petrsu.dr.api.repository.ConsumerSystemRepository;
import ru.petrsu.dr.api.repository.RegisteredAgentRepository;
import ru.petrsu.dr.api.repository.ScriptStructureRepository;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class OrchestratorApiService {

    private final ConsumerSystemRepository systemRepository;
    private final ScriptStructureRepository scriptStructureRepository;
    private final RegisteredAgentRepository agentRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    // Б1, Б2
    @Transactional
    public SystemDto registerSystem(SystemDto systemData) {
        if (systemRepository.existsBySystemCode(systemData.systemCode())) {
            throw new DuplicateSystemCodeException("System code already exists");
        }
        ConsumerSystemEntity saved = systemRepository.save(ConsumerSystemEntity.builder()
                .name(systemData.name())
                .systemCode(systemData.systemCode())
                .status(systemData.status() != null ? systemData.status() : "ACTIVE")
                .createdAt(Instant.now())
                .build());
        return toDto(saved);
    }

    // Б3, Б4
    @Transactional(readOnly = true)
    public SystemDto getSystemById(Long systemId) {
        ConsumerSystemEntity entity = systemRepository.findById(systemId)
                .orElseThrow(() -> new SystemNotFoundException("System not found"));
        return toDto(entity);
    }

    // Б5
    @Transactional
    public SystemDto updateSystem(Long systemId, SystemDto updateData) {
        ConsumerSystemEntity entity = systemRepository.findById(systemId)
                .orElseThrow(() -> new SystemNotFoundException("System not found"));
        if (updateData.name() != null && !updateData.name().isBlank()) {
            entity.setName(updateData.name());
        }
        if (updateData.status() != null && !updateData.status().isBlank()) {
            entity.setStatus(updateData.status());
        }
        return toDto(systemRepository.save(entity));
    }

    // Б6, Б7 (ОШ-01)
    @Transactional
    public void deleteSystem(Long systemId) {
        ConsumerSystemEntity entity = systemRepository.findById(systemId)
                .orElseThrow(() -> new SystemNotFoundException("System not found"));
        Integer activeCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM incidents WHERE system_id = ?",
                Integer.class,
                systemId
        );
        if (activeCount != null && activeCount > 0) {
            throw new SystemHasActiveIncidentsException("Cannot delete system with active incidents");
        }
        systemRepository.delete(entity);
    }

    // Б8
    @Transactional
    public ScriptStructureDto createScriptStructure(ScriptStructureDto templateData) {
        if (scriptStructureRepository.existsByScriptCode(templateData.scriptCode())) {
            throw new DuplicateSystemCodeException("Script code already exists");
        }
        ScriptStructureEntity saved = scriptStructureRepository.save(ScriptStructureEntity.builder()
                .name(templateData.name())
                .scriptCode(templateData.scriptCode())
                .description(templateData.description())
                .parameterRegexesJson(writeJson(templateData.parameterRegexes()))
                .defaultParametersJson(writeJson(templateData.defaultParameters()))
                .autoRunIntervalMinutes(templateData.autoRunIntervalMinutes())
                .createdAt(Instant.now())
                .build());
        return toStructureDto(saved);
    }

    // Б9
    @Transactional(readOnly = true)
    public ScriptStructureDto getScriptStructure(Long structureId) {
        ScriptStructureEntity entity = scriptStructureRepository.findById(structureId)
                .orElseThrow(() -> new ScriptStructureNotFoundException("Script structure not found"));
        return toStructureDto(entity);
    }

    // Б10
    @Transactional
    public ScriptStructureDto updateScriptStructure(Long structureId, ScriptStructureDto updateData) {
        ScriptStructureEntity entity = scriptStructureRepository.findById(structureId)
                .orElseThrow(() -> new ScriptStructureNotFoundException("Script structure not found"));
        if (updateData.name() != null) {
            entity.setName(updateData.name());
        }
        if (updateData.description() != null) {
            entity.setDescription(updateData.description());
        }
        if (updateData.parameterRegexes() != null) {
            entity.setParameterRegexesJson(writeJson(updateData.parameterRegexes()));
        }
        if (updateData.defaultParameters() != null) {
            entity.setDefaultParametersJson(writeJson(updateData.defaultParameters()));
        }
        if (updateData.autoRunIntervalMinutes() != null) {
            entity.setAutoRunIntervalMinutes(updateData.autoRunIntervalMinutes());
        }
        return toStructureDto(scriptStructureRepository.save(entity));
    }

    // Б11
    @Transactional
    public void deleteScriptStructure(Long structureId) {
        ScriptStructureEntity entity = scriptStructureRepository.findById(structureId)
                .orElseThrow(() -> new ScriptStructureNotFoundException("Script structure not found"));
        scriptStructureRepository.delete(entity);
    }

    // Б12, И3
    public Map<String, Object> registerIncidentManual(ManualIncidentRequest payload) {
        String outerId = "INC-MANUAL-" + UUID.randomUUID().toString().substring(0, 8);
        IncidentEventDto event = new IncidentEventDto(
                outerId,
                "manual-console",
                payload.systemCode(),
                payload.resolvedSourceType(),
                payload.scriptCode() != null ? payload.scriptCode() : "PG_FO_V1",
                payload.description(),
                payload.param()
        );
        kafkaTemplate.send(KafkaTopicsConfig.TOPIC_INCIDENTS, payload.systemCode(), writeJson(event));
        return Map.of(
                "outerId", outerId,
                "systemCode", payload.systemCode(),
                "sourceType", payload.resolvedSourceType(),
                "status", "CREATED"
        );
    }

    // Б24, Б25
    @Transactional
    public AgentRegistrationResponse registerAgent(AgentRegistrationRequest request) {
        if (request.systemId() == null || request.systemId() <= 0 || !systemRepository.existsById(request.systemId())) {
            return new AgentRegistrationResponse(null, "REJECTED", "InvalidSystemReference", "Unknown system_id");
        }
        RegisteredAgentEntity saved = agentRepository.save(RegisteredAgentEntity.builder()
                .systemId(request.systemId())
                .fqdn(request.fqdn())
                .version(request.version())
                .configJson(writeJson(request.config()))
                .status("ACTIVE")
                .lastSeenAt(Instant.now())
                .build());
        return new AgentRegistrationResponse(saved.getId(), "SUCCESS", null, "Agent registered");
    }

    private String writeJson(Object value) {
        if (value == null) return null;
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("JSON serialization error", e);
        }
    }

    private SystemDto toDto(ConsumerSystemEntity e) {
        return new SystemDto(e.getId(), e.getName(), e.getSystemCode(), e.getStatus(), e.getCreatedAt());
    }

    private ScriptStructureDto toStructureDto(ScriptStructureEntity e) {
        return new ScriptStructureDto(e.getId(), e.getName(), e.getScriptCode(), e.getDescription(), null, null, e.getAutoRunIntervalMinutes());
    }
}

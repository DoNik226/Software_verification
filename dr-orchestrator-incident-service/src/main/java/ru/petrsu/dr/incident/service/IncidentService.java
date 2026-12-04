package ru.petrsu.dr.incident.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.petrsu.dr.incident.config.KafkaTopicsConfig;
import ru.petrsu.dr.incident.dto.IncidentDtos.*;
import ru.petrsu.dr.incident.entity.IncidentEntity;
import ru.petrsu.dr.incident.exception.IncidentExceptions.*;
import ru.petrsu.dr.incident.repository.IncidentRepository;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class IncidentService {

    private final IncidentRepository incidentRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    // Б13, Б14
    // Б13, Б14
    public IncidentEventDto parseAndValidateIncident(byte[] rawMessage) {
        if (rawMessage == null || rawMessage.length == 0) {
            throw new InvalidIncidentJsonException("JSONDecodeError: empty payload", null);
        }
        try {
            IncidentEventDto dto = objectMapper.readValue(rawMessage, IncidentEventDto.class);
            if (dto.systemCode() == null || dto.systemCode().isBlank()) {
                throw new InvalidIncidentJsonException("JSONDecodeError: missing system_code", null);
            }
            return dto;
        } catch (java.io.IOException ex) {
            throw new InvalidIncidentJsonException("JSONDecodeError: malformed JSON", ex);
        }
    }

    // Б15, Б16
    @Transactional(readOnly = true)
    public IncidentEntity getIncidentById(Long incidentId) {
        if (incidentId == null || incidentId <= 0) {
            throw new IncidentNotFoundException("IncidentNotFoundException: invalid id " + incidentId);
        }
        return incidentRepository.findById(incidentId)
                .orElseThrow(() -> new IncidentNotFoundException("IncidentNotFoundException: not found " + incidentId));
    }

    @KafkaListener(
            topics = KafkaTopicsConfig.TOPIC_INCIDENTS,
            groupId = "${spring.kafka.consumer.group-id:dr-incident-service-group}"
    )
    @Transactional
    public void onIncidentMessage(byte[] rawMessage) {
        try {
            IncidentEventDto event = parseAndValidateIncident(rawMessage);
            Long systemId = resolveOrCreateSystemId(event.systemCode());
            String scriptCode = (event.scriptCode() != null && !event.scriptCode().isBlank())
                    ? event.scriptCode()
                    : "PG_FO_V1";

            IncidentEntity saved = incidentRepository.save(IncidentEntity.builder()
                    .outerId(event.outerId())
                    .sourceFqdn(event.sourceFqdn())
                    .systemId(systemId)
                    .systemCode(event.systemCode())
                    .sourceType(event.sourceType() != null ? event.sourceType() : "AUTO")
                    .scriptCode(scriptCode)
                    .description(event.description())
                    .parametersJson(writeJson(event.param()))
                    .status("CREATED")
                    .createdAt(Instant.now())
                    .build());

            String runId = UUID.randomUUID().toString();
            ScriptRunCommandDto runCommand = new ScriptRunCommandDto(
                    runId,
                    saved.getId(),
                    saved.getSystemCode(),
                    scriptCode,
                    "INITIATED",
                    "FAILOVER",
                    event.param() != null ? event.param() : Map.of()
            );
            kafkaTemplate.send(KafkaTopicsConfig.TOPIC_SCRIPT_RUNS, runId, writeJson(runCommand));
        } catch (InvalidIncidentJsonException ex) {
            log.warn("Routing malformed incident message to DLQ: {}", ex.getMessage());
            String dlqPayload = rawMessage == null ? "" : new String(rawMessage, StandardCharsets.UTF_8);
            kafkaTemplate.send(KafkaTopicsConfig.TOPIC_INCIDENTS_DLQ, dlqPayload);
        }
    }

    private Long resolveOrCreateSystemId(String systemCode) {
        Long existingId = jdbcTemplate.query(
                "SELECT id FROM consumer_systems WHERE system_code = ?",
                rs -> rs.next() ? rs.getLong("id") : null,
                systemCode
        );
        if (existingId != null) {
            return existingId;
        }
        jdbcTemplate.update(
                "INSERT INTO consumer_systems (name, system_code, status, created_at) VALUES (?, ?, 'ACTIVE', NOW()) ON CONFLICT (system_code) DO NOTHING",
                systemCode, systemCode
        );
        Long id = jdbcTemplate.queryForObject(
                "SELECT id FROM consumer_systems WHERE system_code = ?",
                Long.class,
                systemCode
        );
        return id != null ? id : 1L;
    }

    private String writeJson(Object value) {
        if (value == null) return null;
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}

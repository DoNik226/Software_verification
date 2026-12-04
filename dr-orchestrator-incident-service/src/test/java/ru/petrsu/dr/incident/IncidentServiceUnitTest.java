package ru.petrsu.dr.incident;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import ru.petrsu.dr.incident.config.KafkaTopicsConfig;
import ru.petrsu.dr.incident.dto.IncidentDtos.IncidentEventDto;
import ru.petrsu.dr.incident.entity.IncidentEntity;
import ru.petrsu.dr.incident.exception.IncidentExceptions.*;
import ru.petrsu.dr.incident.repository.IncidentRepository;
import ru.petrsu.dr.incident.service.IncidentService;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class IncidentServiceUnitTest {

    @Mock private IncidentRepository incidentRepository;
    @Mock private KafkaTemplate<String, String> kafkaTemplate;
    @Mock private JdbcTemplate jdbcTemplate;

    private IncidentService service;

    @BeforeEach
    void setUp() {
        service = new IncidentService(incidentRepository, kafkaTemplate, jdbcTemplate, new ObjectMapper());
    }

    @Test
    void b13_parseAndValidateIncident_validJson() {
        byte[] raw = "{\"source_fqdn\":\"db-node-01.local\",\"system_code\":\"SYS001\",\"source_type\":\"AUTO\"}".getBytes(StandardCharsets.UTF_8);

        IncidentEventDto dto = service.parseAndValidateIncident(raw);

        assertThat(dto.systemCode()).isEqualTo("SYS001");
    }

    @Test
    void b14_parseAndValidateIncident_invalidJsonRoutesToDlq() {
        byte[] raw = "{\"system_code\": \"SYS001\", corrupt_data".getBytes(StandardCharsets.UTF_8);

        assertThatThrownBy(() -> service.parseAndValidateIncident(raw))
                .isInstanceOf(InvalidIncidentJsonException.class)
                .hasMessageContaining("JSONDecodeError");

        service.onIncidentMessage(raw);
        verify(kafkaTemplate, times(1)).send(eq(KafkaTopicsConfig.TOPIC_INCIDENTS_DLQ), eq(new String(raw, StandardCharsets.UTF_8)));
    }

    @Test
    void b15_getIncidentById_found() {
        IncidentEntity entity = IncidentEntity.builder().id(101L).systemCode("SYS001").createdAt(Instant.now()).build();
        when(incidentRepository.findById(101L)).thenReturn(Optional.of(entity));

        IncidentEntity found = service.getIncidentById(101L);

        assertThat(found.getId()).isEqualTo(101L);
        assertThat(found.getSystemCode()).isEqualTo("SYS001");
    }

    @Test
    void b16_getIncidentById_invalidIdThrowsException() {
        assertThatThrownBy(() -> service.getIncidentById(-1L))
                .isInstanceOf(IncidentNotFoundException.class);
    }
}

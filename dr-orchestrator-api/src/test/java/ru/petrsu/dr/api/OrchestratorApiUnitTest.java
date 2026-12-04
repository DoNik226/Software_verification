package ru.petrsu.dr.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import ru.petrsu.dr.api.config.KafkaTopicsConfig;
import ru.petrsu.dr.api.dto.ApiDtos.*;
import ru.petrsu.dr.api.entity.ConsumerSystemEntity;
import ru.petrsu.dr.api.entity.ScriptStructureEntity;
import ru.petrsu.dr.api.exception.ApiExceptions.*;
import ru.petrsu.dr.api.repository.ConsumerSystemRepository;
import ru.petrsu.dr.api.repository.RegisteredAgentRepository;
import ru.petrsu.dr.api.repository.ScriptStructureRepository;
import ru.petrsu.dr.api.service.OrchestratorApiService;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class OrchestratorApiUnitTest {

    @Mock private ConsumerSystemRepository systemRepository;
    @Mock private ScriptStructureRepository scriptStructureRepository;
    @Mock private RegisteredAgentRepository agentRepository;
    @Mock private KafkaTemplate<String, String> kafkaTemplate;
    @Mock private JdbcTemplate jdbcTemplate;

    private OrchestratorApiService service;

    @BeforeEach
    void setUp() {
        service = new OrchestratorApiService(
                systemRepository, scriptStructureRepository, agentRepository, kafkaTemplate, jdbcTemplate, new ObjectMapper()
        );
    }

    @Test
    void b1_registerSystem_success() {
        when(systemRepository.existsBySystemCode("SYS001")).thenReturn(false);
        when(systemRepository.save(any())).thenAnswer(inv -> {
            ConsumerSystemEntity e = inv.getArgument(0);
            e.setId(1L);
            return e;
        });

        SystemDto res = service.registerSystem(new SystemDto(null, "Billing-Core", "SYS001", null, null));

        assertThat(res.id()).isGreaterThan(0L);
        assertThat(res.systemCode()).isEqualTo("SYS001");
    }

    @Test
    void b2_registerSystem_duplicateCodeThrowsConflict() {
        when(systemRepository.existsBySystemCode("SYS001")).thenReturn(true);

        assertThatThrownBy(() -> service.registerSystem(new SystemDto(null, "Billing-Duplicate", "SYS001", null, null)))
                .isInstanceOf(DuplicateSystemCodeException.class)
                .hasMessage("System code already exists");
    }

    @Test
    void b3_getSystemById_found() {
        when(systemRepository.findById(1L)).thenReturn(Optional.of(
                new ConsumerSystemEntity(1L, "Billing-Core", "SYS001", "ACTIVE", Instant.now())
        ));

        SystemDto res = service.getSystemById(1L);

        assertThat(res.systemCode()).isEqualTo("SYS001");
    }

    @Test
    void b4_getSystemById_notFound() {
        when(systemRepository.findById(999999L)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.getSystemById(999999L))
                .isInstanceOf(SystemNotFoundException.class)
                .hasMessage("System not found");
    }

    @Test
    void b5_updateSystem_updatesName() {
        ConsumerSystemEntity existing = new ConsumerSystemEntity(1L, "Billing-Core", "SYS001", "ACTIVE", Instant.now());
        when(systemRepository.findById(1L)).thenReturn(Optional.of(existing));
        when(systemRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        SystemDto updated = service.updateSystem(1L, new SystemDto(null, "Billing-Core-New", null, null, null));

        assertThat(updated.name()).isEqualTo("Billing-Core-New");
    }

    @Test
    void b6_deleteSystem_withoutActiveIncidents() {
        ConsumerSystemEntity existing = new ConsumerSystemEntity(1L, "Billing-Core", "SYS001", "ACTIVE", Instant.now());
        when(systemRepository.findById(1L)).thenReturn(Optional.of(existing));
        when(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM incidents WHERE system_id = ?", Integer.class, 1L)).thenReturn(0);

        service.deleteSystem(1L);

        verify(systemRepository).delete(existing);
    }

    @Test
    void b7_deleteSystem_withActiveIncidentsThrows409() {
        ConsumerSystemEntity existing = new ConsumerSystemEntity(2L, "Billing-Core", "SYS002", "ACTIVE", Instant.now());
        when(systemRepository.findById(2L)).thenReturn(Optional.of(existing));
        when(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM incidents WHERE system_id = ?", Integer.class, 2L)).thenReturn(1);

        assertThatThrownBy(() -> service.deleteSystem(2L))
                .isInstanceOf(SystemHasActiveIncidentsException.class)
                .hasMessage("Cannot delete system with active incidents");
        verify(systemRepository, never()).delete(any());
    }

    @Test
    void b8_createScriptStructure_success() {
        when(scriptStructureRepository.existsByScriptCode("PG_FO_V1")).thenReturn(false);
        when(scriptStructureRepository.save(any())).thenAnswer(inv -> {
            ScriptStructureEntity e = inv.getArgument(0);
            e.setId(10L);
            return e;
        });

        ScriptStructureDto res = service.createScriptStructure(
                new ScriptStructureDto(null, "Postgres-Failover", "PG_FO_V1", "Auto standby promotion", null, null, null)
        );

        assertThat(res.id()).isGreaterThan(0L);
    }

    @Test
    void b9_getScriptStructure_success() {
        when(scriptStructureRepository.findById(1L)).thenReturn(Optional.of(
                ScriptStructureEntity.builder().id(1L).name("Postgres-Failover").scriptCode("PG_FO_V1").createdAt(Instant.now()).build()
        ));

        ScriptStructureDto res = service.getScriptStructure(1L);

        assertThat(res.scriptCode()).isEqualTo("PG_FO_V1");
    }

    @Test
    void b10_updateScriptStructure_success() {
        ScriptStructureEntity existing = ScriptStructureEntity.builder()
                .id(1L).name("Postgres-Failover").scriptCode("PG_FO_V1").description("Old").createdAt(Instant.now()).build();
        when(scriptStructureRepository.findById(1L)).thenReturn(Optional.of(existing));
        when(scriptStructureRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        ScriptStructureDto res = service.updateScriptStructure(1L,
                new ScriptStructureDto(null, null, null, "Updated standby failover", null, null, null));

        assertThat(res.description()).isEqualTo("Updated standby failover");
    }

    @Test
    void b11_deleteScriptStructure_success() {
        ScriptStructureEntity existing = ScriptStructureEntity.builder()
                .id(1L).name("Postgres-Failover").scriptCode("PG_FO_V1").createdAt(Instant.now()).build();
        when(scriptStructureRepository.findById(1L)).thenReturn(Optional.of(existing));

        service.deleteScriptStructure(1L);

        verify(scriptStructureRepository).delete(existing);
    }

    @Test
    void b12_registerIncidentManual_publishesToKafka() {
        ManualIncidentRequest req = new ManualIncidentRequest("SYS001", "MANUAL", null, "PG_FO_V1", Map.of("db_role", "master"));

        Map<String, Object> res = service.registerIncidentManual(req);

        assertThat(res.get("status")).isEqualTo("CREATED");
        verify(kafkaTemplate, times(1)).send(eq(KafkaTopicsConfig.TOPIC_INCIDENTS), eq("SYS001"), anyString());
    }
}

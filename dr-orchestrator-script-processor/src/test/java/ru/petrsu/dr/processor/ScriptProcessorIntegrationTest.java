package ru.petrsu.dr.processor;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import ru.petrsu.dr.processor.entity.ScriptRunEntity;
import ru.petrsu.dr.processor.repository.ScriptRunRepository;
import ru.petrsu.dr.processor.repository.ScriptRunStepRepository;
import ru.petrsu.dr.processor.service.ScriptProcessorService;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.*;

@SpringBootTest
@Testcontainers
class ScriptProcessorIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("dr_orchestrator")
            .withUsername("dr_user")
            .withPassword("dr_password");

    @Container
    static final KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.1")
    );

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired private JdbcTemplate jdbcTemplate;
    @Autowired private ScriptRunRepository runRepository;
    @Autowired private ScriptRunStepRepository stepRepository;
    @Autowired private ScriptProcessorService processorService;

    // И1: проверка каскадной целостности incidents -> composite_script_runs -> composite_script_run_steps
    @Test
    void i1_cascadeIntegrityAcrossIncidentRunAndSteps() {
        Long systemId = jdbcTemplate.queryForObject(
                "INSERT INTO consumer_systems (name, system_code, status) VALUES ('Billing', 'SYS001', 'ACTIVE') RETURNING id",
                Long.class
        );
        Long incidentId = jdbcTemplate.queryForObject(
                "INSERT INTO incidents (outer_id, system_id, system_code, source_type, script_code, status) VALUES ('INC-TEST-01', ?, 'SYS001', 'AUTO', 'PG_FO_V1', 'CREATED') RETURNING id",
                Long.class,
                systemId
        );
        ScriptRunEntity run = runRepository.save(ScriptRunEntity.builder()
                .runId("run-i1-001")
                .incidentId(incidentId)
                .scriptCode("PG_FO_V1")
                .action("FAILOVER")
                .status("IN_PROGRESS")
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build());

        processorService.initializeStepsBatch(run.getRunId(), List.of("STEP_1", "STEP_2", "STEP_3"));

        assertThat(run.getIncidentId()).isEqualTo(incidentId);
        assertThat(stepRepository.findByRunIdOrderByStepOrderAsc(run.getRunId())).hasSize(3);
    }

    // И2: транзакционный откат при нарушении уникальности на 2-м шаге
    @Test
    void i2_rollbackOnDuplicateStepOrderMarksRunError() {
        Long systemId = jdbcTemplate.queryForObject(
                "INSERT INTO consumer_systems (name, system_code, status) VALUES ('Billing2', 'SYS002', 'ACTIVE') RETURNING id",
                Long.class
        );
        Long incidentId = jdbcTemplate.queryForObject(
                "INSERT INTO incidents (outer_id, system_id, system_code, source_type, script_code, status) VALUES ('INC-TEST-02', ?, 'SYS002', 'AUTO', 'PG_FO_V1', 'CREATED') RETURNING id",
                Long.class,
                systemId
        );
        String runId = "run-i2-rollback";
        runRepository.save(ScriptRunEntity.builder()
                .runId(runId)
                .incidentId(incidentId)
                .scriptCode("PG_FO_V1")
                .action("FAILOVER")
                .status("IN_PROGRESS")
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build());

        jdbcTemplate.update(
                "INSERT INTO composite_script_run_steps (run_id, step_code, step_order, status) VALUES (?, 'PREEXISTING', 2, 'PENDING')",
                runId
        );

        assertThatThrownBy(() -> processorService.initializeStepsBatch(runId, List.of("STEP_A", "STEP_B", "STEP_C")))
                .isInstanceOf(DataIntegrityViolationException.class);
        processorService.markRunError(runId, "Unique constraint violation on step 2");

        assertThat(stepRepository.findByRunIdOrderByStepOrderAsc(runId))
                .noneMatch(s -> "STEP_A".equals(s.getStepCode()));
        assertThat(runRepository.findByRunId(runId)).get().extracting(ScriptRunEntity::getStatus).isEqualTo("ERROR");
    }
}

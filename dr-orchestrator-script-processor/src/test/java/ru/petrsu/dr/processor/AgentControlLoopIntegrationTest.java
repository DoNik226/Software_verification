package ru.petrsu.dr.processor;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import ru.petrsu.dr.processor.config.KafkaTopicsConfig;
import ru.petrsu.dr.processor.dto.ProcessorDtos.*;
import ru.petrsu.dr.processor.entity.ScriptRunEntity;
import ru.petrsu.dr.processor.entity.ScriptRunStepEntity;
import ru.petrsu.dr.processor.repository.ScriptRunRepository;
import ru.petrsu.dr.processor.repository.ScriptRunStepRepository;
import ru.petrsu.dr.processor.service.ScriptProcessorService;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.*;

@SpringBootTest
@Testcontainers
class AgentControlLoopIntegrationTest {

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
    @Autowired private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired private ObjectMapper objectMapper;

    // И4: сквозной цикл команды PROMOTE_STANDBY через Kafka и перевод шага в COMPLETED
    @Test
    void i4_commandAndResponseCycleUpdatesStepToCompleted() throws Exception {
        Long systemId = jdbcTemplate.queryForObject(
                "INSERT INTO consumer_systems (name, system_code, status) VALUES ('PG Cluster', 'SYS_PG', 'ACTIVE') RETURNING id",
                Long.class
        );
        Long incidentId = jdbcTemplate.queryForObject(
                "INSERT INTO incidents (outer_id, system_id, system_code, source_type, script_code, status) VALUES ('INC-I4', ?, 'SYS_PG', 'AUTO', 'PG_FO_V1', 'CREATED') RETURNING id",
                Long.class,
                systemId
        );
        String runId = "d3b07384-d113-4611-a8bb-b8478479e001";
        runRepository.save(ScriptRunEntity.builder()
                .runId(runId)
                .incidentId(incidentId)
                .scriptCode("PG_FO_V1")
                .action("PROMOTE_STANDBY")
                .status("INITIATED")
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build());

        BlockingQueue<String> commands = new LinkedBlockingQueue<>();
        Map<String, Object> consumerProps = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-i4-agent-sim",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class
        );
        ContainerProperties props = new ContainerProperties(KafkaTopicsConfig.TOPIC_AGENT_COMMANDS);
        props.setMessageListener((MessageListener<String, String>) rec -> commands.add(rec.value()));
        KafkaMessageListenerContainer<String, String> container =
                new KafkaMessageListenerContainer<>(new DefaultKafkaConsumerFactory<>(consumerProps), props);
        container.start();

        try {
            processorService.processScriptRun(runId, "INITIATED", "PROMOTE_STANDBY");

            String rawCmd = commands.poll(10, TimeUnit.SECONDS);
            assertThat(rawCmd).isNotNull();
            AgentCommandDto cmd = objectMapper.readValue(rawCmd, AgentCommandDto.class);
            assertThat(cmd.action()).isEqualTo("PROMOTE_STANDBY");

            AgentResponseDto response = new AgentResponseDto(runId, cmd.stepId(), "pg-node-02", "SUCCESS", 0, "Promoted");
            kafkaTemplate.send(KafkaTopicsConfig.TOPIC_AGENT_RESPONSES, runId, objectMapper.writeValueAsString(response));

            Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                ScriptRunStepEntity step = stepRepository.findByRunIdAndStepCode(runId, "STEP_PROMOTE_STANDBY").orElseThrow();
                assertThat(step.getStatus()).isEqualTo(StepStatus.COMPLETED.name());
            });
        } finally {
            container.stop();
        }
    }
}

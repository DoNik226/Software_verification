package ru.petrsu.dr.api;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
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
import ru.petrsu.dr.api.config.KafkaTopicsConfig;
import ru.petrsu.dr.api.dto.ApiDtos.ManualIncidentRequest;

import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class IncidentKafkaIntegrationTest {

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

    @Autowired
    private TestRestTemplate restTemplate;

    // И3: публикация POST /api/v1/incidents/manual -> топик dr.incidents
    @Test
    void i3_manualIncidentPublishedToKafkaTopic() throws InterruptedException {
        BlockingQueue<ConsumerRecord<String, String>> records = new LinkedBlockingQueue<>();
        Map<String, Object> consumerProps = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-i3-consumer",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class
        );
        ContainerProperties props = new ContainerProperties(KafkaTopicsConfig.TOPIC_INCIDENTS);
        props.setMessageListener((MessageListener<String, String>) records::add);
        KafkaMessageListenerContainer<String, String> container =
                new KafkaMessageListenerContainer<>(new DefaultKafkaConsumerFactory<>(consumerProps), props);
        container.start();

        try {
            ResponseEntity<Map> resp = restTemplate.postForEntity(
                    "/api/v1/incidents/manual",
                    new ManualIncidentRequest("SYS001", "MANUAL", "Failover test", "PG_FO_V1", null),
                    Map.class
            );
            assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);

            ConsumerRecord<String, String> received = records.poll(10, TimeUnit.SECONDS);
            assertThat(received).isNotNull();
            assertThat(received.value()).contains("SYS001").contains("MANUAL");
        } finally {
            container.stop();
        }
    }
}

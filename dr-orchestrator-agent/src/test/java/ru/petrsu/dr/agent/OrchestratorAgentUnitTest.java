package ru.petrsu.dr.agent;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;
import ru.petrsu.dr.agent.dto.AgentDtos.*;
import ru.petrsu.dr.agent.service.OrchestratorAgentService;

import java.util.Map;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.*;

class OrchestratorAgentUnitTest {

    @Test
    void b24_sendRegistration_validSystemIdSucceeds() {
        RestClient.Builder builder = RestClient.builder().baseUrl("http://localhost:8080");
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        server.expect(requestTo("http://localhost:8080/api/v1/agents/register"))
                .andRespond(withSuccess("{\"agentId\":1,\"status\":\"SUCCESS\",\"error\":null,\"message\":\"OK\"}", MediaType.APPLICATION_JSON));

        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
        OrchestratorAgentService agent = new OrchestratorAgentService(builder.build(), kafkaTemplate, new ObjectMapper());

        AgentRegistrationResponse res = agent.sendRegistration(
                new AgentRegistrationRequest(1L, "pg-node-standby.consul", "v1.4.0", Map.of("port", 5432))
        );

        assertThat(res.status()).isEqualTo("SUCCESS");
        assertThat(agent.isRegistered()).isTrue();
    }

    @Test
    void b25_sendRegistration_invalidSystemIdRejected() {
        RestClient.Builder builder = RestClient.builder().baseUrl("http://localhost:8080");
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        server.expect(requestTo("http://localhost:8080/api/v1/agents/register"))
                .andRespond(withBadRequest().contentType(MediaType.APPLICATION_JSON)
                        .body("{\"agentId\":null,\"status\":\"REJECTED\",\"error\":\"InvalidSystemReference\",\"message\":\"Unknown system_id\"}"));

        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
        OrchestratorAgentService agent = new OrchestratorAgentService(builder.build(), kafkaTemplate, new ObjectMapper());

        AgentRegistrationResponse res = agent.sendRegistration(
                new AgentRegistrationRequest(-99L, "unknown.host", "v1.4.0", null)
        );

        assertThat(res.status()).isEqualTo("REJECTED");
        assertThat(res.error()).isEqualTo("InvalidSystemReference");
        assertThat(agent.isRegistered()).isFalse();
    }
}

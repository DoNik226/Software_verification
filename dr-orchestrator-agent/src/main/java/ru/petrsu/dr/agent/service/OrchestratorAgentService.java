package ru.petrsu.dr.agent.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;
import ru.petrsu.dr.agent.config.KafkaTopicsConfig;
import ru.petrsu.dr.agent.dto.AgentDtos.*;

import java.util.concurrent.atomic.AtomicBoolean;

@Service
@RequiredArgsConstructor
public class OrchestratorAgentService {

    private final RestClient restClient;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${dr.agent.fqdn:pg-node-02.local}")
    private String localFqdn;

    private final AtomicBoolean registered = new AtomicBoolean(false);

    // Б24, Б25
    public AgentRegistrationResponse sendRegistration(AgentRegistrationRequest metadata) {
        try {
            AgentRegistrationResponse response = restClient.post()
                    .uri("/api/v1/agents/register")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(metadata)
                    .retrieve()
                    .body(AgentRegistrationResponse.class);

            if (response != null && "SUCCESS".equals(response.status())) {
                registered.set(true);
            } else {
                registered.set(false);
            }
            return response;
        } catch (RestClientResponseException ex) {
            registered.set(false);
            try {
                return objectMapper.readValue(ex.getResponseBodyAsString(), AgentRegistrationResponse.class);
            } catch (JsonProcessingException parseEx) {
                return new AgentRegistrationResponse(null, "REJECTED", "HttpError_" + ex.getStatusCode().value(), ex.getMessage());
            }
        }
    }

    public boolean isRegistered() {
        return registered.get();
    }

    @KafkaListener(
            topics = KafkaTopicsConfig.TOPIC_AGENT_COMMANDS,
            groupId = "${spring.kafka.consumer.group-id:dr-agent-group}"
    )
    public void onCommand(String rawCommand) {
        try {
            AgentCommandDto cmd = objectMapper.readValue(rawCommand, AgentCommandDto.class);
            AgentResponseDto result = executeAction(cmd);
            kafkaTemplate.send(KafkaTopicsConfig.TOPIC_AGENT_RESPONSES, cmd.runId(), objectMapper.writeValueAsString(result));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to process agent command", e);
        }
    }

    private AgentResponseDto executeAction(AgentCommandDto cmd) {
        return new AgentResponseDto(
                cmd.runId(),
                cmd.stepId(),
                localFqdn,
                "SUCCESS",
                0,
                "Executed action " + cmd.action() + " on " + localFqdn
        );
    }
}

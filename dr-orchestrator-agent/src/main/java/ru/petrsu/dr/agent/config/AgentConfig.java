package ru.petrsu.dr.agent.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.client.RestClient;

@Configuration
public class AgentConfig {

    @Bean
    public RestClient orchestratorRestClient(@Value("${dr.orchestrator.api-url:http://localhost:8080}") String apiUrl) {
        return RestClient.builder().baseUrl(apiUrl).build();
    }
}

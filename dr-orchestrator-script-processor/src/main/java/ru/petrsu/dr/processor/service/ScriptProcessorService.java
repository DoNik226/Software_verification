package ru.petrsu.dr.processor.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.petrsu.dr.processor.config.KafkaTopicsConfig;
import ru.petrsu.dr.processor.dto.ProcessorDtos.*;
import ru.petrsu.dr.processor.entity.ScriptRunEntity;
import ru.petrsu.dr.processor.entity.ScriptRunStepEntity;
import ru.petrsu.dr.processor.repository.ScriptRunRepository;
import ru.petrsu.dr.processor.repository.ScriptRunStepRepository;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

@Service
@RequiredArgsConstructor
public class ScriptProcessorService {

    private final ScriptRunRepository runRepository;
    private final ScriptRunStepRepository stepRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    private final Map<String, AgentResponseDto> latestResponsesByStep = new ConcurrentHashMap<>();

    // Б17
    @Transactional
    public ScriptRunEntity processScriptRun(String runId, String state, String action) {
        ScriptRunEntity run = runRepository.findByRunId(runId)
                .orElseThrow(() -> new IllegalArgumentException("Run not found: " + runId));

        if ("INITIATED".equals(state)) {
            run.setStatus(ScriptRunStatus.IN_PROGRESS.name());
            run.setUpdatedAt(Instant.now());
            runRepository.save(run);

            if (stepRepository.findByRunIdOrderByStepOrderAsc(runId).isEmpty()) {
                stepRepository.save(ScriptRunStepEntity.builder()
                        .runId(runId)
                        .stepCode("STEP_PROMOTE_STANDBY")
                        .stepOrder(1)
                        .status(StepStatus.AWAITING_RESULT.name())
                        .updatedAt(Instant.now())
                        .build());
            }

            AgentCommandDto command = new AgentCommandDto(
                    UUID.randomUUID().toString(),
                    runId,
                    String.valueOf(run.getIncidentId()),
                    "pg-node-02",
                    "STEP_PROMOTE_STANDBY",
                    action != null ? action : run.getAction(),
                    Map.of("action", action != null ? action : run.getAction())
            );
            kafkaTemplate.send(KafkaTopicsConfig.TOPIC_AGENT_COMMANDS, runId, writeJson(command));
        }
        return run;
    }

    // Б18, Б20 (исправление ОШ-03)
    @Transactional
    public StepStatus waitStepResult(String stepId, int timeoutSeconds) {
        ScriptRunStepEntity step = stepRepository.findTopByStepCodeOrderByIdDesc(stepId)
                .orElseGet(() -> ScriptRunStepEntity.builder()
                        .runId("UNKNOWN")
                        .stepCode(stepId)
                        .stepOrder(1)
                        .status(StepStatus.PENDING.name())
                        .updatedAt(Instant.now())
                        .build());

        AgentResponseDto response = latestResponsesByStep.remove(stepId);
        if (response != null) {
            StepStatus next = "SUCCESS".equalsIgnoreCase(response.status()) && response.executionCode() == 0
                    ? StepStatus.COMPLETED
                    : StepStatus.FAILED;
            step.setStatus(next.name());
            step.setUpdatedAt(Instant.now());
            if (!"UNKNOWN".equals(step.getRunId())) {
                stepRepository.save(step);
            }
            return next;
        }

        if (timeoutSeconds <= 0) {
            step.setStatus(StepStatus.FAILED.name());
            step.setErrorDetails("Timeout waiting for agent response");
            step.setUpdatedAt(Instant.now());
            if (!"UNKNOWN".equals(step.getRunId())) {
                stepRepository.save(step);
                runRepository.findByRunId(step.getRunId()).ifPresent(run -> {
                    run.setStatus(ScriptRunStatus.FAILED.name());
                    run.setErrorReason("Step timeout: " + stepId);
                    run.setUpdatedAt(Instant.now());
                    runRepository.save(run);
                });
            }
            return StepStatus.FAILED;
        }

        step.setStatus(StepStatus.AWAITING_RESULT.name());
        step.setUpdatedAt(Instant.now());
        if (!"UNKNOWN".equals(step.getRunId())) {
            stepRepository.save(step);
        }
        return StepStatus.AWAITING_RESULT;
    }

    // Б19, И4
    @Transactional
    public ScriptRunStepEntity handleAgentResponse(AgentResponseDto response) {
        latestResponsesByStep.put(response.stepId(), response);
        ScriptRunStepEntity step = stepRepository.findTopByStepCodeOrderByIdDesc(response.stepId())
                .orElseGet(() -> ScriptRunStepEntity.builder()
                        .runId(response.runId())
                        .stepCode(response.stepId())
                        .stepOrder(1)
                        .status(StepStatus.IN_PROGRESS.name())
                        .updatedAt(Instant.now())
                        .build());

        if ("SUCCESS".equalsIgnoreCase(response.status()) && response.executionCode() == 0) {
            step.setStatus(StepStatus.COMPLETED.name());
        } else {
            step.setStatus(StepStatus.FAILED.name());
            step.setErrorDetails(response.message() != null ? response.message() : "Agent error code " + response.executionCode());
        }
        step.setUpdatedAt(Instant.now());
        ScriptRunStepEntity savedStep = stepRepository.save(step);

        if (!"UNKNOWN".equals(savedStep.getRunId())) {
            runRepository.findByRunId(savedStep.getRunId()).ifPresent(run -> {
                if (StepStatus.COMPLETED.name().equals(savedStep.getStatus())) {
                    run.setStatus(ScriptRunStatus.COMPLETED.name());
                } else {
                    run.setStatus(ScriptRunStatus.FAILED.name());
                    run.setErrorReason(savedStep.getErrorDetails());
                }
                run.setUpdatedAt(Instant.now());
                runRepository.save(run);
            });
        }
        return savedStep;
    }

    // Б21
    @Transactional
    public ScriptRunEntity updateAgentConfig(Long agentId, Map<String, Object> newConfig) {
        AgentCommandDto cfgCommand = new AgentCommandDto(
                UUID.randomUUID().toString(),
                "CONFIG-UPDATE-" + agentId,
                null,
                "agent-" + agentId,
                "UPDATE_CONFIG",
                "UPDATE_CONFIG",
                newConfig
        );
        kafkaTemplate.send(KafkaTopicsConfig.TOPIC_AGENT_COMMANDS, String.valueOf(agentId), writeJson(cfgCommand));

        return runRepository.findTopByOrderByIdDesc()
                .map(run -> {
                    run.setStatus(ScriptRunStatus.IN_PROGRESS.name());
                    run.setUpdatedAt(Instant.now());
                    return runRepository.save(run);
                })
                .orElseThrow(() -> new IllegalStateException("No active script run found for agent " + agentId));
    }

    // Б22
    @Transactional
    public ScriptRunStepEntity triggerDiagnosticStep(String incidentId, String runId) {
        ScriptRunStepEntity diagStep = stepRepository.save(ScriptRunStepEntity.builder()
                .runId(runId)
                .stepCode("STEP_COLLECT_DIAGNOSTICS")
                .stepOrder(99)
                .status(StepStatus.COLLECT_DIAGNOSTICS.name())
                .updatedAt(Instant.now())
                .build());

        AgentCommandDto diagCommand = new AgentCommandDto(
                UUID.randomUUID().toString(),
                runId,
                incidentId,
                "pg-node-02",
                "STEP_COLLECT_DIAGNOSTICS",
                "COLLECT_DIAGNOSTICS",
                Map.of("incidentId", incidentId)
        );
        kafkaTemplate.send(KafkaTopicsConfig.TOPIC_AGENT_COMMANDS, runId, writeJson(diagCommand));
        return diagStep;
    }

    // Б23
    @Transactional
    public ScriptRunEntity handleDiagnosticComplete(String runId, DiagnosticCompleteDto fileMeta) {
        ScriptRunEntity run = runRepository.findByRunId(runId)
                .orElseThrow(() -> new IllegalArgumentException("Run not found: " + runId));
        run.setDiagnosticReportRef(fileMeta.s3ObjectKey() != null ? fileMeta.s3ObjectKey() : fileMeta.fileName());
        run.setStatus(ScriptRunStatus.FINISHED_WITH_DIAG.name());
        run.setUpdatedAt(Instant.now());
        return runRepository.save(run);
    }

    // И2: инициализация пакета шагов с контролем транзакционного отката
    @Transactional
    public void initializeStepsBatch(String runId, List<String> stepCodes) {
        int order = 1;
        for (String code : stepCodes) {
            stepRepository.saveAndFlush(ScriptRunStepEntity.builder()
                    .runId(runId)
                    .stepCode(code)
                    .stepOrder(order++)
                    .status(StepStatus.PENDING.name())
                    .updatedAt(Instant.now())
                    .build());
        }
    }

    @Transactional
    public void markRunError(String runId, String reason) {
        runRepository.findByRunId(runId).ifPresent(run -> {
            run.setStatus(ScriptRunStatus.ERROR.name());
            run.setErrorReason(reason);
            run.setUpdatedAt(Instant.now());
            runRepository.save(run);
        });
    }

    @KafkaListener(
            topics = KafkaTopicsConfig.TOPIC_SCRIPT_RUNS,
            groupId = "${spring.kafka.consumer.group-id:dr-script-processor-group}"
    )
    @Transactional
    public void onScriptRunEvent(String payload) {
        try {
            ScriptRunCommandDto cmd = objectMapper.readValue(payload, ScriptRunCommandDto.class);
            if (runRepository.findByRunId(cmd.runId()).isEmpty()) {
                runRepository.save(ScriptRunEntity.builder()
                        .runId(cmd.runId())
                        .incidentId(cmd.incidentId())
                        .scriptCode(cmd.scriptCode() != null ? cmd.scriptCode() : "PG_FO_V1")
                        .action(cmd.action() != null ? cmd.action() : "FAILOVER")
                        .status(cmd.state() != null ? cmd.state() : "INITIATED")
                        .createdAt(Instant.now())
                        .updatedAt(Instant.now())
                        .build());
            }
            processScriptRun(cmd.runId(), cmd.state(), cmd.action());
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Invalid script run payload", e);
        }
    }

    @KafkaListener(
            topics = KafkaTopicsConfig.TOPIC_AGENT_RESPONSES,
            groupId = "${spring.kafka.consumer.group-id:dr-script-processor-group}"
    )
    public void onAgentResponseEvent(String payload) {
        try {
            AgentResponseDto resp = objectMapper.readValue(payload, AgentResponseDto.class);
            handleAgentResponse(resp);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Invalid agent response payload", e);
        }
    }

    private String writeJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}

package ru.petrsu.dr.processor;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import ru.petrsu.dr.processor.config.KafkaTopicsConfig;
import ru.petrsu.dr.processor.dto.ProcessorDtos.*;
import ru.petrsu.dr.processor.entity.ScriptRunEntity;
import ru.petrsu.dr.processor.entity.ScriptRunStepEntity;
import ru.petrsu.dr.processor.repository.ScriptRunRepository;
import ru.petrsu.dr.processor.repository.ScriptRunStepRepository;
import ru.petrsu.dr.processor.service.ScriptProcessorService;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ScriptProcessorUnitTest {

    @Mock private ScriptRunRepository runRepository;
    @Mock private ScriptRunStepRepository stepRepository;
    @Mock private KafkaTemplate<String, String> kafkaTemplate;

    private ScriptProcessorService service;

    @BeforeEach
    void setUp() {
        service = new ScriptProcessorService(runRepository, stepRepository, kafkaTemplate, new ObjectMapper());
    }

    @Test
    void b17_processScriptRun_setsInProgressAndSendsCommand() {
        String runId = "d3b07384-d113-4611-a8bb-b8478479e001";
        ScriptRunEntity run = ScriptRunEntity.builder()
                .id(1L).runId(runId).incidentId(10L).scriptCode("PG_FO_V1").action("FAILOVER").status("INITIATED").createdAt(Instant.now()).updatedAt(Instant.now()).build();
        when(runRepository.findByRunId(runId)).thenReturn(Optional.of(run));
        when(runRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        ScriptRunEntity updated = service.processScriptRun(runId, "INITIATED", "FAILOVER");

        assertThat(updated.getStatus()).isEqualTo(ScriptRunStatus.IN_PROGRESS.name());
        verify(kafkaTemplate, times(1)).send(eq(KafkaTopicsConfig.TOPIC_AGENT_COMMANDS), eq(runId), anyString());
    }

    @Test
    void b18_waitStepResult_timeout60SetsAwaitingResult() {
        ScriptRunStepEntity step = ScriptRunStepEntity.builder()
                .id(1L).runId("run-1").stepCode("STEP_PROMOTE_STANDBY").stepOrder(1).status("IN_PROGRESS").updatedAt(Instant.now()).build();
        when(stepRepository.findTopByStepCodeOrderByIdDesc("STEP_PROMOTE_STANDBY")).thenReturn(Optional.of(step));

        StepStatus status = service.waitStepResult("STEP_PROMOTE_STANDBY", 60);

        assertThat(status).isEqualTo(StepStatus.AWAITING_RESULT);
    }

    @Test
    void b19_handleAgentResponse_successSetsCompleted() {
        ScriptRunStepEntity step = ScriptRunStepEntity.builder()
                .id(1L).runId("run-1").stepCode("STEP_PROMOTE_STANDBY").stepOrder(1).status("AWAITING_RESULT").updatedAt(Instant.now()).build();
        when(stepRepository.findTopByStepCodeOrderByIdDesc("STEP_PROMOTE_STANDBY")).thenReturn(Optional.of(step));
        when(stepRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        ScriptRunStepEntity res = service.handleAgentResponse(new AgentResponseDto("run-1", "STEP_PROMOTE_STANDBY", "pg-node-02", "SUCCESS", 0, "OK"));

        assertThat(res.getStatus()).isEqualTo(StepStatus.COMPLETED.name());
    }

    @Test
    void b20_waitStepResult_zeroTimeoutMarksRunFailed() {
        ScriptRunStepEntity step = ScriptRunStepEntity.builder()
                .id(1L).runId("run-1").stepCode("STEP_PROMOTE_STANDBY").stepOrder(1).status("AWAITING_RESULT").updatedAt(Instant.now()).build();
        ScriptRunEntity run = ScriptRunEntity.builder()
                .id(1L).runId("run-1").incidentId(10L).scriptCode("PG_FO_V1").action("FAILOVER").status("IN_PROGRESS").createdAt(Instant.now()).updatedAt(Instant.now()).build();
        when(stepRepository.findTopByStepCodeOrderByIdDesc("STEP_PROMOTE_STANDBY")).thenReturn(Optional.of(step));
        when(runRepository.findByRunId("run-1")).thenReturn(Optional.of(run));

        StepStatus status = service.waitStepResult("STEP_PROMOTE_STANDBY", 0);

        assertThat(status).isEqualTo(StepStatus.FAILED);
        assertThat(run.getStatus()).isEqualTo(ScriptRunStatus.FAILED.name());
    }

    @Test
    void b21_updateAgentConfig_keepsRunInProgress() {
        ScriptRunEntity run = ScriptRunEntity.builder()
                .id(1L).runId("run-1").incidentId(10L).scriptCode("PG_FO_V1").action("FAILOVER").status("COMPLETED").createdAt(Instant.now()).updatedAt(Instant.now()).build();
        when(runRepository.findTopByOrderByIdDesc()).thenReturn(Optional.of(run));
        when(runRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        ScriptRunEntity updated = service.updateAgentConfig(10L, Map.of("target_role", "PRIMARY", "check_interval_sec", 5));

        assertThat(updated.getStatus()).isEqualTo(ScriptRunStatus.IN_PROGRESS.name());
    }

    @Test
    void b22_triggerDiagnosticStep_setsCollectDiagnostics() {
        when(stepRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        ScriptRunStepEntity step = service.triggerDiagnosticStep("INC-991", "d3b07384-d113-4611-a8bb-b8478479e001");

        assertThat(step.getStatus()).isEqualTo(StepStatus.COLLECT_DIAGNOSTICS.name());
    }

    @Test
    void b23_handleDiagnosticComplete_setsFinishedWithDiag() {
        String runId = "d3b07384-d113-4611-a8bb-b8478479e001";
        ScriptRunEntity run = ScriptRunEntity.builder()
                .id(1L).runId(runId).incidentId(10L).scriptCode("PG_FO_V1").action("FAILOVER").status("FAILED").createdAt(Instant.now()).updatedAt(Instant.now()).build();
        when(runRepository.findByRunId(runId)).thenReturn(Optional.of(run));
        when(runRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        ScriptRunEntity updated = service.handleDiagnosticComplete(runId,
                new DiagnosticCompleteDto(runId, "INC-991", "diag_dump_01.tar.gz", "dr-diagnostics", runId + "/diag_dump_01.tar.gz", 1024L, "UPLOADED"));

        assertThat(updated.getStatus()).isEqualTo(ScriptRunStatus.FINISHED_WITH_DIAG.name());
    }
}

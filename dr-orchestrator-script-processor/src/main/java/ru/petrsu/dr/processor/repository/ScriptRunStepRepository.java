package ru.petrsu.dr.processor.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.petrsu.dr.processor.entity.ScriptRunStepEntity;
import java.util.List;
import java.util.Optional;

public interface ScriptRunStepRepository extends JpaRepository<ScriptRunStepEntity, Long> {
    List<ScriptRunStepEntity> findByRunIdOrderByStepOrderAsc(String runId);
    Optional<ScriptRunStepEntity> findByRunIdAndStepCode(String runId, String stepCode);
    Optional<ScriptRunStepEntity> findTopByStepCodeOrderByIdDesc(String stepCode);
}

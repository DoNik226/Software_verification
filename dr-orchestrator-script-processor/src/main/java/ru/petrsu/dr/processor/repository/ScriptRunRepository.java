package ru.petrsu.dr.processor.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.petrsu.dr.processor.entity.ScriptRunEntity;
import java.util.Optional;

public interface ScriptRunRepository extends JpaRepository<ScriptRunEntity, Long> {
    Optional<ScriptRunEntity> findByRunId(String runId);
    Optional<ScriptRunEntity> findTopByOrderByIdDesc();
}

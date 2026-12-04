package ru.petrsu.dr.api.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.petrsu.dr.api.entity.ScriptStructureEntity;
import java.util.Optional;

public interface ScriptStructureRepository extends JpaRepository<ScriptStructureEntity, Long> {
    boolean existsByScriptCode(String scriptCode);
    Optional<ScriptStructureEntity> findByScriptCode(String scriptCode);
}

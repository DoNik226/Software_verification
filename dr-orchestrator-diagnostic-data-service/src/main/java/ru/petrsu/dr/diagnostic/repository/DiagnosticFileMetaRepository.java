package ru.petrsu.dr.diagnostic.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.petrsu.dr.diagnostic.entity.DiagnosticFileMetaEntity;

public interface DiagnosticFileMetaRepository extends JpaRepository<DiagnosticFileMetaEntity, Long> {
}

package ru.petrsu.dr.incident.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.petrsu.dr.incident.entity.IncidentEntity;
import java.util.Optional;

public interface IncidentRepository extends JpaRepository<IncidentEntity, Long> {
    Optional<IncidentEntity> findByOuterId(String outerId);
}

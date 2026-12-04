package ru.petrsu.dr.api.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.petrsu.dr.api.entity.ConsumerSystemEntity;
import java.util.Optional;

public interface ConsumerSystemRepository extends JpaRepository<ConsumerSystemEntity, Long> {
    boolean existsBySystemCode(String systemCode);
    Optional<ConsumerSystemEntity> findBySystemCode(String systemCode);
}

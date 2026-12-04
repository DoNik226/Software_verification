package ru.petrsu.dr.api.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.petrsu.dr.api.entity.RegisteredAgentEntity;

public interface RegisteredAgentRepository extends JpaRepository<RegisteredAgentEntity, Long> {
}

package ru.yandex.practicum.analyzer;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.util.List;
import java.util.Optional;

interface ScenarioRepository extends JpaRepository<Scenario, Long> {
    Optional<Scenario> findByHubIdAndName(String hubId, String name);

    @Query("select distinct s from Scenario s left join fetch s.conditions left join fetch s.actions where s.hubId = :hubId")
    List<Scenario> findByHubId(String hubId);

    @Query("""
            select distinct s from Scenario s left join s.conditions c left join s.actions a
            where s.hubId = :hubId and (c.sensorId = :sensorId or a.sensorId = :sensorId)
            """)
    List<Scenario> referencing(String hubId, String sensorId);
}

package ru.yandex.practicum.analyzer;

import org.springframework.data.jpa.repository.JpaRepository;

interface SensorRepository extends JpaRepository<Sensor, String> {
    long countByHubIdAndIdIn(String hubId, java.util.Set<String> ids);
}

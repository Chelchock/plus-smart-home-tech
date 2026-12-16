package ru.yandex.practicum.analyzer;

import jakarta.persistence.*;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;

@Entity
@Table(name = "conditions")
@SecondaryTable(name = "scenario_conditions", pkJoinColumns = @PrimaryKeyJoinColumn(name = "condition_id"))
class Condition {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    Long id;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(table = "scenario_conditions", name = "scenario_id")
    Scenario scenario;

    @Column(table = "scenario_conditions", name = "sensor_id")
    String sensorId;

    @Enumerated(EnumType.STRING)
    ConditionTypeAvro type;
    @Enumerated(EnumType.STRING)
    ConditionOperationAvro operation;
    Integer value;
}

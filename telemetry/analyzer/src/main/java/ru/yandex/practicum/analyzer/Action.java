package ru.yandex.practicum.analyzer;

import jakarta.persistence.*;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;

@Entity
@Table(name = "actions")
@SecondaryTable(name = "scenario_actions", pkJoinColumns = @PrimaryKeyJoinColumn(name = "action_id"))
class Action {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    Long id;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(table = "scenario_actions", name = "scenario_id")
    Scenario scenario;

    @Column(table = "scenario_actions", name = "sensor_id")
    String sensorId;

    @Enumerated(EnumType.STRING)
    ActionTypeAvro type;
    Integer value;
}

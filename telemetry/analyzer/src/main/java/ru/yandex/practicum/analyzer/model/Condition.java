package ru.yandex.practicum.analyzer.model;

import jakarta.persistence.*;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;

@Entity
@Table(name = "conditions")
@SecondaryTable(name = "scenario_conditions", pkJoinColumns = @PrimaryKeyJoinColumn(name = "condition_id"))
public class Condition {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(table = "scenario_conditions", name = "scenario_id")
    private Scenario scenario;

    @Column(table = "scenario_conditions", name = "sensor_id")
    private String sensorId;

    @Enumerated(EnumType.STRING)
    private ConditionTypeAvro type;
    @Enumerated(EnumType.STRING)
    private ConditionOperationAvro operation;
    private Integer value;

    protected Condition() {
    }

    public Condition(Scenario scenario, String sensorId, ConditionTypeAvro type, ConditionOperationAvro operation, Integer value) {
        this.scenario = scenario;
        this.sensorId = sensorId;
        this.type = type;
        this.operation = operation;
        this.value = value;
    }

    public String getSensorId() {
        return sensorId;
    }

    public ConditionTypeAvro getType() {
        return type;
    }

    public ConditionOperationAvro getOperation() {
        return operation;
    }

    public Integer getValue() {
        return value;
    }
}

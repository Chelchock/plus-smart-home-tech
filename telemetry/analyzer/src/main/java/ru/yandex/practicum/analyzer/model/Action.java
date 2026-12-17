package ru.yandex.practicum.analyzer.model;

import jakarta.persistence.*;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;

@Entity
@Table(name = "actions")
@SecondaryTable(name = "scenario_actions", pkJoinColumns = @PrimaryKeyJoinColumn(name = "action_id"))
public class Action {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(table = "scenario_actions", name = "scenario_id")
    private Scenario scenario;

    @Column(table = "scenario_actions", name = "sensor_id")
    private String sensorId;

    @Enumerated(EnumType.STRING)
    private ActionTypeAvro type;
    private Integer value;

    protected Action() {
    }

    public Action(Scenario scenario, String sensorId, ActionTypeAvro type, Integer value) {
        this.scenario = scenario;
        this.sensorId = sensorId;
        this.type = type;
        this.value = value;
    }

    public String getSensorId() {
        return sensorId;
    }

    public ActionTypeAvro getType() {
        return type;
    }

    public Integer getValue() {
        return value;
    }
}

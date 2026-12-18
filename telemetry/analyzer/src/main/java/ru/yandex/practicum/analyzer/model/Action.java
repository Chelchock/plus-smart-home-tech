package ru.yandex.practicum.analyzer.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.PrimaryKeyJoinColumn;
import jakarta.persistence.SecondaryTable;
import jakarta.persistence.Table;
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

    // Required by JPA when loading persisted entities.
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

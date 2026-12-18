package ru.yandex.practicum.analyzer.model;

import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;

@Entity
@Table(name = "sensors")
public class Sensor {
    @Id
    private String id;
    private String hubId;
    @Enumerated(EnumType.STRING)
    private DeviceTypeAvro type;

    // Required by JPA when loading persisted entities.
    protected Sensor() {
    }

    public Sensor(String id, String hubId, DeviceTypeAvro type) {
        this.id = id;
        this.hubId = hubId;
        this.type = type;
    }

    public String getId() {
        return id;
    }

    public String getHubId() {
        return hubId;
    }

    public DeviceTypeAvro getType() {
        return type;
    }
}

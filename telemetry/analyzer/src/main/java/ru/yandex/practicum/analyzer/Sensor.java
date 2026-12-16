package ru.yandex.practicum.analyzer;

import jakarta.persistence.*;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;

@Entity
@Table(name = "sensors")
class Sensor {
    @Id
    String id;
    String hubId;
    @Enumerated(EnumType.STRING)
    DeviceTypeAvro type;
}

package ru.yandex.practicum.aggregator;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.HashMap;
import java.util.Map;

@ConfigurationProperties("spring.kafka")
record KafkaSettings(String bootstrapServers, Map<String, String> consumer, Map<String, String> producer) {
    Map<String, Object> consumerConfig() {
        var config = config(consumer);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        return config;
    }

    Map<String, Object> producerConfig() {
        return config(producer);
    }

    private Map<String, Object> config(Map<String, String> properties) {
        Map<String, Object> config = new HashMap<>(properties);
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        return config;
    }
}

package org.kafka.producer;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;

import java.util.HashMap;
import java.util.Map;

final class ProducerProps {
    private ProducerProps() {}

    static Map<String, Object> from(KafkaProperties kafkaProperties, String clientIdSuffix) {
        // Boot 3.2+. On older Boot use buildProducerProperties() with no args.
        Map<String, Object> props = new HashMap<>(kafkaProperties.buildProducerProperties(null));
        // unique client.id per factory, otherwise duplicate JMX app-info warnings
        props.computeIfPresent(ProducerConfig.CLIENT_ID_CONFIG, (k, v) -> v + "-" + clientIdSuffix);
        // defaults that have no yml equivalent
        props.putIfAbsent(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, 1048576);
        props.putIfAbsent(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);
        props.putIfAbsent(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.putIfAbsent(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        return props;
    }
}
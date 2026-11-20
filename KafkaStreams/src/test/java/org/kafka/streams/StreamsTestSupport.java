package org.kafka.streams;

import com.google.protobuf.Message;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializerConfig;
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import io.confluent.kafka.streams.serdes.protobuf.KafkaProtobufSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/** Shared helpers for TopologyTestDriver tests. Uses the in-memory mock:// schema registry. */
final class StreamsTestSupport {

    private StreamsTestSupport() {}

    static String registryUrl(String scope) {
        return "mock://" + scope;
    }

    /** Mirrors RealTimeStream: String default serdes, so a missing Grouped/Produced serde shows up as a failure here too. */
    static Properties streamsProps(String scope) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-" + scope);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        try {
            props.put(StreamsConfig.STATE_DIR_CONFIG, Files.createTempDirectory("kstreams-" + scope).toString());
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        return props;
    }

    static <T extends Message> KafkaProtobufSerde<T> protobufSerde(Class<T> type, String registryUrl) {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put("schema.registry.url", registryUrl);
        cfg.put(KafkaProtobufDeserializerConfig.SPECIFIC_PROTOBUF_VALUE_TYPE, type.getName());
        KafkaProtobufSerde<T> serde = new KafkaProtobufSerde<>();
        serde.configure(cfg, false);
        return serde;
    }

    static GenericAvroSerde avroSerde(String registryUrl) {
        GenericAvroSerde serde = new GenericAvroSerde();
        serde.configure(Map.of("schema.registry.url", registryUrl), false);
        return serde;
    }

    /** Sets a private @Value field, like the existing tests do. */
    static void setField(Object target, String name, Object value) {
        try {
            Field f = target.getClass().getDeclaredField(name);
            f.setAccessible(true);
            f.set(target, value);
        } catch (Exception e) {
            throw new IllegalStateException("Cannot set " + name, e);
        }
    }
}

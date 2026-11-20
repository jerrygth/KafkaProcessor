package org.kafka.consumer.listener;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.support.Acknowledgment;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Consumer review item: the Avro listeners swallow processing exceptions (log + counter, no ack, no rethrow).
 * With AckMode.MANUAL the next successful record then commits a later offset, so the failed record is lost
 * without ever reaching a retry or dead-letter handler.
 *
 * Expected behaviour after the fix: the exception propagates to Spring's DefaultErrorHandler
 * (retry with backoff, then DeadLetterPublishingRecoverer), the record is not acknowledged,
 * and the error counter is still incremented.
 */
@ExtendWith(MockitoExtension.class)
class KafkaConsumerErrorHandlingTest {

    @Mock private Acknowledgment ack;

    private SimpleMeterRegistry registry;
    private KafkaConsumer consumer;

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        consumer = new KafkaConsumer(registry);
    }

    /** "value" is not stubbed, so the unboxing in processSensorData throws. */
    private GenericRecord brokenRecord() {
        GenericRecord record = mock(GenericRecord.class);
        when(record.get("timestamp")).thenReturn(System.currentTimeMillis());
        return record;
    }

    @Test
    void sensorProcessingFailure_isPropagated_andNotAcknowledged() {
        GenericRecord record = brokenRecord();

        assertThrows(RuntimeException.class, () ->
                consumer.consumeSensorDataAvro(record, "iot-sensors-avro", 0, 1L, System.currentTimeMillis(), ack));

        verify(ack, never()).acknowledge();
    }

    @Test
    void weatherProcessingFailure_isPropagated_andNotAcknowledged() {
        GenericRecord record = brokenRecord();

        assertThrows(RuntimeException.class, () ->
                consumer.consumeWeatherDataAvro(record, "weather-data-avro", 0, 1L, System.currentTimeMillis(), ack));

        verify(ack, never()).acknowledge();
    }

    @Test
    void sensorProcessingFailure_stillIncrementsErrorCounter() {
        GenericRecord record = brokenRecord();

        try {
            consumer.consumeSensorDataAvro(record, "iot-sensors-avro", 0, 1L, System.currentTimeMillis(), ack);
        } catch (RuntimeException expectedAfterFix) {
            // propagation is verified in the tests above; here only the metric matters
        }

        Counter errors = registry.find("kafka.consumer.errors").counter();
        assertNotNull(errors, "error counter must be registered");
        assertTrue(errors.count() > 0);
    }
}

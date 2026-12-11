package org.kafka.producer;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.kafka.producer.model.protobuf.StockPriceProto;
import org.kafka.producer.model.protobuf.UserEventProto;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Contract tests between the generators and the join logic in KafkaStreams (review item 6).
 * Requires the producer changes from the previous answer: STOCK_SYMBOLS / LOCATIONS constants,
 * "/search?q=SYMBOL" pages, eventId, and bid/ask derived from one price.
 */
@ExtendWith(MockitoExtension.class)
class ProducerKeyAlignmentTest {

    private static final String STOCK_TOPIC = "stock-prices-protobuf";
    private static final String USER_TOPIC = "user-events-protobuf";
    private static final String SENSOR_TOPIC = "iot-sensors-avro";
    private static final String WEATHER_TOPIC = "weather-data-avro";
    private static final Pattern SEARCH_PAGE = Pattern.compile("^/search\\?q=([A-Z0-9.\\-]+)$");

    @Mock private ExecutorService executor;
    @Mock private KafkaTemplate<String, StockPriceProto.StockPrice> stockTemplate;
    @Mock private KafkaTemplate<String, UserEventProto.UserEvent> userTemplate;
    @Mock private KafkaTemplate<String, GenericRecord> sensorTemplate;
    @Mock private KafkaTemplate<String, GenericRecord> weatherTemplate;

    @BeforeEach
    void runSubmittedTasksInline() {
        lenient().when(executor.submit(any(Runnable.class))).thenAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        });
    }

    private MessageProducerProtoBuff  protoProducer() {
        MessageProducerProtoBuff p = new MessageProducerProtoBuff(new SimpleMeterRegistry(),new KafkaProperties());
        ReflectionTestUtils.setField(p, "stockProtobufTopic", STOCK_TOPIC);
        ReflectionTestUtils.setField(p, "userEventsProtobufTopic", USER_TOPIC);
        ReflectionTestUtils.setField(p, "executorService", executor);
        ReflectionTestUtils.setField(p, "stockPriceKafkaTemplate", stockTemplate);
        ReflectionTestUtils.setField(p, "userEventsKafkaTemplate", userTemplate);
        return p;
    }

    private MessageProducerAvro avroProducer() {
        MessageProducerAvro p = new MessageProducerAvro(new SimpleMeterRegistry(), new KafkaProperties());
        ReflectionTestUtils.setField(p, "sensorsAvroTopic", SENSOR_TOPIC);
        ReflectionTestUtils.setField(p, "weatherAvroTopic", WEATHER_TOPIC);
        ReflectionTestUtils.invokeMethod(p, "initializeAvroSchemas");
        ReflectionTestUtils.setField(p, "executorService", executor);
        ReflectionTestUtils.setField(p, "avroSensorTemplate", sensorTemplate);
        ReflectionTestUtils.setField(p, "avroWeatherTemplate", weatherTemplate);
        return p;
    }

    private static Set<String> constant(Class<?> type, String name) {
        return new HashSet<>(Arrays.asList((String[]) ReflectionTestUtils.getField(type, name)));
    }

    @Test
    void stockPrices_useSharedSymbols_andBidAskAroundOnePrice() {
        Set<String> symbols = constant(MessageProducerProtoBuff.class, "STOCK_SYMBOLS");
        when(stockTemplate.send(eq(STOCK_TOPIC), anyString(), any(StockPriceProto.StockPrice.class)))
                .thenReturn(new CompletableFuture<>());
        MessageProducerProtoBuff producer = protoProducer();

        for (int i = 0; i < 100; i++) {
            producer.produceStockPriceMessage();
        }

        ArgumentCaptor<StockPriceProto.StockPrice> sent = ArgumentCaptor.forClass(StockPriceProto.StockPrice.class);
        ArgumentCaptor<String> keys = ArgumentCaptor.forClass(String.class);
        verify(stockTemplate, times(100)).send(eq(STOCK_TOPIC), keys.capture(), sent.capture());

        for (int i = 0; i < 100; i++) {
            StockPriceProto.StockPrice s = sent.getAllValues().get(i);
            assertTrue(symbols.contains(s.getSymbol()), "unexpected symbol " + s.getSymbol());
            assertEquals(s.getSymbol(), keys.getAllValues().get(i), "Kafka key must be the symbol (join key)");
            assertTrue(s.getBid() < s.getPrice());
            assertTrue(s.getAsk() > s.getPrice());
            assertEquals(s.getAsk() - s.getPrice(), s.getPrice() - s.getBid(),                   1e-6,
                    "Bid and ask spreads should be symmetrical"
            );
            assertTrue(s.getAsk() - s.getBid() >= 0.02 - 1e-6, "Minimum spread must be 0.02"
            );
            //assertTrue(s.getMarketCap() >= 0, "marketCap must not be negative");
        }
    }

    @Test
    void searchEvents_carrySymbolFromTheSameList() {
        Set<String> symbols = constant(MessageProducerProtoBuff.class, "STOCK_SYMBOLS");
        when(userTemplate.send(eq(USER_TOPIC), anyString(), any(UserEventProto.UserEvent.class)))
                .thenReturn(new CompletableFuture<>());
        MessageProducerProtoBuff producer = protoProducer();

        for (int i = 0; i < 300; i++) {
            producer.produceUserEventsProtobuf();
        }

        ArgumentCaptor<UserEventProto.UserEvent> sent = ArgumentCaptor.forClass(UserEventProto.UserEvent.class);
        verify(userTemplate, times(300)).send(eq(USER_TOPIC), anyString(), sent.capture());

        List<UserEventProto.UserEvent> searches = sent.getAllValues().stream()
                .filter(e -> "SEARCH".equals(e.getEventType())).toList();
        assertFalse(searches.isEmpty(), "expected at least one SEARCH event in 300 samples");
        for (UserEventProto.UserEvent e : searches) {
            Matcher m = SEARCH_PAGE.matcher(e.getPage());
            assertTrue(m.matches(), "SEARCH page must look like /search?q=SYMBOL but was " + e.getPage());
            assertTrue(symbols.contains(m.group(1)), "unknown symbol " + m.group(1));
        }
        sent.getAllValues().forEach(e -> assertFalse(e.getEventId().isBlank(), "eventId must be set"));
    }

    @Test
    void sensorLocationsAndWeatherStations_shareTheSameKeySpace() {
        Set<String> sites = constant(MessageProducerAvro.class, "LOCATIONS");
        when(sensorTemplate.send(eq(SENSOR_TOPIC), anyString(), any(GenericRecord.class)))
                .thenReturn(new CompletableFuture<>());
        when(weatherTemplate.send(eq(WEATHER_TOPIC), anyString(), any(GenericRecord.class)))
                .thenReturn(new CompletableFuture<>());
        MessageProducerAvro producer = avroProducer();

        for (int i = 0; i < 200; i++) {
            producer.produceSensorDataAvro();
            producer.produceWeatherDataAvro();
        }

        ArgumentCaptor<GenericRecord> sensors = ArgumentCaptor.forClass(GenericRecord.class);
        ArgumentCaptor<GenericRecord> weather = ArgumentCaptor.forClass(GenericRecord.class);
        ArgumentCaptor<String> weatherKeys = ArgumentCaptor.forClass(String.class);
        verify(sensorTemplate, times(200)).send(eq(SENSOR_TOPIC), anyString(), sensors.capture());
        verify(weatherTemplate, times(200)).send(eq(WEATHER_TOPIC), weatherKeys.capture(), weather.capture());

        Set<String> sensorSites = new HashSet<>();
        sensors.getAllValues().forEach(r -> sensorSites.add(String.valueOf(r.get("location"))));
        Set<String> weatherSites = new HashSet<>();
        weather.getAllValues().forEach(r -> weatherSites.add(String.valueOf(r.get("stationId"))));

        assertTrue(sites.containsAll(sensorSites), "sensor location outside shared list: " + sensorSites);
        assertTrue(sites.containsAll(weatherSites), "weather station outside shared list: " + weatherSites);
        assertFalse(Collections.disjoint(sensorSites, weatherSites), "streams would never find a join partner");
        assertTrue(weatherSites.containsAll(weatherKeys.getAllValues()), "weather Kafka key must be the stationId/site");
    }
}

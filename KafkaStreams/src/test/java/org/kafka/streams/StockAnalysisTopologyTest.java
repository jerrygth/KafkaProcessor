package org.kafka.streams;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.kafka.streams.serdes.protobuf.KafkaProtobufSerde;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.kafka.producer.model.protobuf.StockPriceProto;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class StockAnalysisTopologyTest {

    private static final String SCOPE = "stock-analysis";
    private static final String STOCK_TOPIC = "stock-prices-protobuf";
    private static final String MA_TOPIC = "stock-moving-average-alerts";
    private static final String SURGE_TOPIC = "volume-surge-alerts";
    private static final Instant T0 = Instant.parse("2026-01-01T10:00:05Z");

    private final ObjectMapper mapper = new ObjectMapper();
    private TopologyTestDriver driver;
    private TestInputTopic<String, StockPriceProto.StockPrice> stockIn;
    private TestOutputTopic<String, String> movingAverageOut;
    private TestOutputTopic<String, String> surgeOut;

    @BeforeEach
    void setUp() {
        StockAnalysis analysis = new StockAnalysis();
        StreamsTestSupport.setField(analysis, "stockProtobufTopic", STOCK_TOPIC);
        StreamsTestSupport.setField(analysis, "stockMovingAverageAlerts", MA_TOPIC);
        StreamsTestSupport.setField(analysis, "volumeSurgeAlerts", SURGE_TOPIC);

        KafkaProtobufSerde<StockPriceProto.StockPrice> serde = StreamsTestSupport.protobufSerde(
                StockPriceProto.StockPrice.class, StreamsTestSupport.registryUrl(SCOPE));
        StreamsBuilder builder = new StreamsBuilder();
        analysis.processAdvancedStockAnalytics(builder, serde);

        driver = new TopologyTestDriver(builder.build(), StreamsTestSupport.streamsProps(SCOPE));
        stockIn = driver.createInputTopic(STOCK_TOPIC, new StringSerializer(), serde.serializer());
        movingAverageOut = driver.createOutputTopic(MA_TOPIC, new StringDeserializer(), new StringDeserializer());
        surgeOut = driver.createOutputTopic(SURGE_TOPIC, new StringDeserializer(), new StringDeserializer());
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    @Test
    void stablePrices_produceNoMovingAverageAlert() {
        for (int i = 0; i < 4; i++) {
            send("TCS", 100.0, 1_000, i);
        }

        assertTrue(movingAverageOut.isEmpty());
    }

    @Test
    void priceJump_producesAlertKeyedAndLabelledWithSymbol() throws Exception {
        for (int i = 0; i < 3; i++) {
            send("TCS", 100.0, 1_000, i);
        }
        send("TCS", 200.0, 1_000, 3);          // average moves 100 -> 125 (+25%)

        List<KeyValue<String, String>> alerts = movingAverageOut.readKeyValuesToList();
        assertFalse(alerts.isEmpty());
        for (KeyValue<String, String> alert : alerts) {
            assertEquals("TCS", alert.key, "output key must be the plain symbol, not Windowed<String>");
            Map<String, Object> json = mapper.readValue(alert.value, new TypeReference<>() {});
            assertEquals("MOVING_AVERAGE_CHANGE", json.get("alertType"));
            assertEquals("TCS", json.get("symbol"));
            assertEquals(25.0, ((Number) json.get("changePercent")).doubleValue(), 0.01);
        }
    }

    @Test
    void volumeSpike_producesSurgeAlert() throws Exception {
        for (int i = 0; i < 3; i++) {
            send("TCS", 100.0, 1_000, i);
        }
        send("TCS", 100.0, 100_000, 3);        // average 25_750, threshold 3x = 77_250

        List<KeyValue<String, String>> alerts = surgeOut.readKeyValuesToList();
        assertFalse(alerts.isEmpty());
        for (KeyValue<String, String> alert : alerts) {
            assertEquals("TCS", alert.key);
            Map<String, Object> json = mapper.readValue(alert.value, new TypeReference<>() {});
            assertEquals("VOLUME_SURGE", json.get("alertType"));
        }
    }

    @Test
    void steadyVolume_producesNoSurgeAlert() {
        for (int i = 0; i < 5; i++) {
            send("TCS", 100.0, 1_000, i);
        }

        assertTrue(surgeOut.isEmpty());
    }

    private void send(String symbol, double price, long volume, int secondOffset) {
        Instant ts = T0.plusSeconds(secondOffset);
        StockPriceProto.StockPrice value = StockPriceProto.StockPrice.newBuilder()
                .setSymbol(symbol).setPrice(price).setVolume(volume).setTimestamp(ts.toEpochMilli()).build();
        stockIn.pipeInput(symbol, value, ts);
    }
}

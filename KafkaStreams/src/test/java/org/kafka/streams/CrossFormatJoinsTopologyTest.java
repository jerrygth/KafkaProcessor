package org.kafka.streams;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.kafka.streams.serdes.protobuf.KafkaProtobufSerde;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.kafka.producer.model.protobuf.StockPriceProto;
import org.kafka.producer.model.protobuf.UserEventProto;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class CrossFormatJoinsTopologyTest {

    private static final String SCOPE = "cross-format-joins";
    private static final String STOCK_TOPIC = "stock-prices-protobuf";
    private static final String USER_TOPIC = "user-events-protobuf";
    private static final String OUT_TOPIC = "stock-interest-correlations";
    private static final Instant T0 = Instant.parse("2026-01-01T10:00:00Z");

    private final ObjectMapper mapper = new ObjectMapper();
    private TopologyTestDriver driver;
    private TestInputTopic<String, StockPriceProto.StockPrice> stockIn;
    private TestInputTopic<String, UserEventProto.UserEvent> userIn;
    private TestOutputTopic<String, String> out;

    @BeforeEach
    void setUp() {
        CrossFormatJoins joins = new CrossFormatJoins();
        StreamsTestSupport.setField(joins, "stockProtobufTopic", STOCK_TOPIC);
        StreamsTestSupport.setField(joins, "userEventsProtobufTopic", USER_TOPIC);
        StreamsTestSupport.setField(joins, "stockInterestCorrelations", OUT_TOPIC);

        String url = StreamsTestSupport.registryUrl(SCOPE);
        KafkaProtobufSerde<StockPriceProto.StockPrice> stockSerde =
                StreamsTestSupport.protobufSerde(StockPriceProto.StockPrice.class, url);
        KafkaProtobufSerde<UserEventProto.UserEvent> userSerde =
                StreamsTestSupport.protobufSerde(UserEventProto.UserEvent.class, url);

        StreamsBuilder builder = new StreamsBuilder();
        joins.processCrossFormatJoins(builder, stockSerde, userSerde, null);   // avro serde is unused

        driver = new TopologyTestDriver(builder.build(), StreamsTestSupport.streamsProps(SCOPE));
        stockIn = driver.createInputTopic(STOCK_TOPIC, new StringSerializer(), stockSerde.serializer());
        userIn = driver.createInputTopic(USER_TOPIC, new StringSerializer(), userSerde.serializer());
        out = driver.createOutputTopic(OUT_TOPIC, new StringDeserializer(), new StringDeserializer());
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    @Test
    void searchForSymbol_joinsWithPriceTickWithinWindow() throws Exception {
        userIn.pipeInput("user_1", search("user_1", "/search?q=tcs", T0), T0);
        stockIn.pipeInput("TCS", price("TCS", 150.0, T0.plusSeconds(30)), T0.plusSeconds(30));

        List<String> results = out.readValuesToList();
        assertEquals(1, results.size());

        Map<String, Object> json = mapper.readValue(results.get(0), new TypeReference<>() {});
        assertEquals("TCS", json.get("symbol"));
        assertEquals("user_1", json.get("userId"));
        assertEquals(150.0, ((Number) json.get("stockPrice")).doubleValue(), 1e-9);
        assertEquals(30_000L, ((Number) json.get("timeLag")).longValue());
        assertEquals("USER_SEARCH_STOCK_PRICE", json.get("correlationType"));
    }

    @Test
    void priceArrivingBeforeSearch_alsoJoins() {
        stockIn.pipeInput("INFY", price("INFY", 2800.0, T0), T0);
        userIn.pipeInput("user_2", search("user_2", "/search?q=INFY", T0.plusSeconds(20)), T0.plusSeconds(20));

        assertEquals(1, out.readValuesToList().size());
    }

    @Test
    void searchForDifferentSymbol_doesNotJoin() {
        userIn.pipeInput("user_1", search("user_1", "/search?q=NVDA", T0), T0);
        stockIn.pipeInput("TCS", price("TCS", 150.0, T0), T0);

        assertTrue(out.isEmpty());
    }

    @Test
    void searchWithoutSymbol_isIgnored() {
        userIn.pipeInput("user_1", search("user_1", "/page/123", T0), T0);
        stockIn.pipeInput("TCS", price("TCS", 150.0, T0), T0);

        assertTrue(out.isEmpty());
    }

    @Test
    void nonSearchEventsAreIgnoredEvenIfPageLooksLikeSearch() {
        UserEventProto.UserEvent purchase = search("user_1", "/search?q=TCS", T0).toBuilder()
                .setEventType("PURCHASE").build();
        userIn.pipeInput("user_1", purchase, T0);
        stockIn.pipeInput("TCS", price("TCS", 150.0, T0), T0);

        assertTrue(out.isEmpty());
    }

    @Test
    void priceOutsideTwoMinuteWindow_doesNotJoin() {
        userIn.pipeInput("user_1", search("user_1", "/search?q=TCS", T0), T0);
        stockIn.pipeInput("TCS", price("TCS", 150.0, T0.plusSeconds(180)), T0.plusSeconds(180));

        assertTrue(out.isEmpty());
    }

    private static UserEventProto.UserEvent search(String userId, String page, Instant ts) {
        return UserEventProto.UserEvent.newBuilder()
                .setEventId("evt-" + userId + "-" + ts.toEpochMilli())
                .setUserId(userId).setSessionId("session_1").setEventType("SEARCH")
                .setPage(page).setTimestamp(ts.toEpochMilli()).build();
    }

    private static StockPriceProto.StockPrice price(String symbol, double price, Instant ts) {
        return StockPriceProto.StockPrice.newBuilder()
                .setSymbol(symbol).setPrice(price).setVolume(1_000).setTimestamp(ts.toEpochMilli()).build();
    }
}

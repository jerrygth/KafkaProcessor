package org.kafka.streams;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.kafka.producer.model.protobuf.StockPriceProto;
import org.kafka.producer.model.protobuf.UserEventProto;
import org.kafka.streams.model.*;
import org.kafka.streams.processor.VolatilityProcessor.VolatilityCalculator;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ModelSerializationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();   // same as JsonSerde

    private static <T> T roundTrip(T value, Class<T> type) throws Exception {
        return MAPPER.readValue(MAPPER.writeValueAsBytes(value), type);
    }

    private static UserEventProto.UserEvent event(String userId, String type, long ts) {
        return UserEventProto.UserEvent.newBuilder()
                .setUserId(userId).setSessionId("s1").setEventType(type).setTimestamp(ts).build();
    }

    private static StockPriceProto.StockPrice stock(String symbol, double price, long volume) {
        return StockPriceProto.StockPrice.newBuilder()
                .setSymbol(symbol).setPrice(price).setVolume(volume).build();
    }

    @Test
    void stockMovingAverage_keepsDataPointsAcrossSerde() throws Exception {
        StockMovingAverage avg = new StockMovingAverage();
        avg.setSymbol("AAPL");
        avg.updateAverage(100, 1);
        avg.updateAverage(110, 2);                       // average = 105 over 2 points

        StockMovingAverage restored = roundTrip(avg, StockMovingAverage.class);
        restored.updateAverage(120, 3);                  // (105*2 + 120) / 3 = 110

        assertEquals(110.0, restored.getCurrentAverage(), 1e-9);
    }

    @Test
    void stockMovingAverage_firstRecordIsNotASignificantChange() {
        // Review item 7: previousAverage == 0 -> division by zero -> Infinity > 5%
        StockMovingAverage avg = new StockMovingAverage();
        avg.updateAverage(100, 1);

        assertFalse(avg.hasSignificantChange());
    }

    @Test
    void volumeAnalyzer_keepsDataPointsAcrossSerde() throws Exception {
        VolumeAnalyzer analyzer = new VolumeAnalyzer();
        analyzer.setSymbol("AAPL");
        analyzer.addVolume(100);
        analyzer.addVolume(200);                         // average 150 over 2 points

        VolumeAnalyzer restored = roundTrip(analyzer, VolumeAnalyzer.class);
        restored.addVolume(300);                         // (150*2 + 300) / 3 = 200

        assertEquals(200.0, restored.getAverageVolume(), 1e-9);
    }

    @Test
    void sensorStatistics_keepsSumAndCountAcrossSerde() throws Exception {
        SensorStatistics stats = new SensorStatistics();
        stats.addReading(10);
        stats.addReading(20);
        stats.addReading(30);

        SensorStatistics restored = roundTrip(stats, SensorStatistics.class);
        restored.addReading(40);                         // mean of 10,20,30,40 = 25

        assertEquals(25.0, restored.getMean(), 1e-9);
    }

    @Test
    void userBehaviorProfile_keepsEventCountAndTypes() throws Exception {
        UserBehaviorProfile profile = new UserBehaviorProfile();
        for (int i = 0; i < 11; i++) {
            profile.updateWithEvent(event("u1", "CLICK", i));
        }
        assertEquals("HIGH_ENGAGEMENT", profile.getSegment());

        UserBehaviorProfile restored = roundTrip(profile, UserBehaviorProfile.class);

        assertEquals("HIGH_ENGAGEMENT", restored.getSegment());
    }

    @Test
    void conversionFunnel_keepsStartTime() throws Exception {
        ConversionFunnel funnel = new ConversionFunnel();
        funnel.addStep(event("u1", "ADD_TO_CART", 0L));

        ConversionFunnel restored = roundTrip(funnel, ConversionFunnel.class);
        restored.addStep(event("u1", "PURCHASE", 5 * 60_000L));

        assertEquals(5, restored.getTimeToConvertMinutes());
    }

    @Test
    void marketOverview_keepsSymbolCount() throws Exception {
        MarketOverview overview = new MarketOverview();
        overview.updateWithStock(stock("TCS", 100, 10));
        overview.updateWithStock(stock("INFY", 200, 10));

        MarketOverview restored = roundTrip(overview, MarketOverview.class);
        restored.updateWithStock(stock("META", 300, 10));

        assertEquals(3, restored.getActiveSymbols());
    }

    @Test
    void userActivity_roundTripKeepsEvents() throws Exception {
        UserActivity activity = new UserActivity();
        activity.addEvent(event("u1", "PAGE_VIEW", 1_000L));
        activity.addEvent(event("u1", "PURCHASE", 2_000L));

        UserActivity restored = roundTrip(activity, UserActivity.class);

        assertEquals(List.of("PAGE_VIEW", "PURCHASE"), restored.getEvents());
        assertEquals("u1", restored.getUserId());
        assertTrue(restored.isConverted());
    }

    @Test
    void userActivity_isCompleteToleratesNullEvents() {
        // The topology's peek() already guards against a null events list, so it can happen.
        // isComplete() evaluates events.size() when events == null -> NPE (operator precedence of && / ||).
        UserActivity activity = new UserActivity();
        activity.setEvents(null);

        assertFalse(activity.isComplete());
    }

    @Test
    void volatilityCalculator_jsonRoundTripPreservesPrices() {
        // Review item 4: toJson() omits prices/timestamps and fromJson() rejects the computed properties,
        // so every second record for a symbol throws "State store corruption detected".
        VolatilityCalculator calc = new VolatilityCalculator();
        calc.addPrice(100, 1);
        calc.addPrice(110, 2);
        calc.addPrice(100, 3);

        VolatilityCalculator restored = assertDoesNotThrow(() -> VolatilityCalculator.fromJson(calc.toJson()));

        assertEquals(calc.getVolatilityScore(), restored.getVolatilityScore(), 1e-9);
    }
}

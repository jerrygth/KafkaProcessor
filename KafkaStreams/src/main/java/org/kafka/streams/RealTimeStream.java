package org.kafka.streams;

import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializerConfig;
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import io.confluent.kafka.streams.serdes.protobuf.KafkaProtobufSerde;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.kafka.producer.model.protobuf.StockPriceProto;
import org.kafka.producer.model.protobuf.UserEventProto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.StreamsBuilderFactoryBeanConfigurer;
import org.springframework.kafka.streams.KafkaStreamsMicrometerListener;

import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableKafkaStreams
public class RealTimeStream {

    private static final Logger logger = LoggerFactory.getLogger(RealTimeStream.class);

    @Value("${spring.kafka.schema-registry.url}")
    private String schemaRegistryUrl;

    @Autowired StockAnalysis stockAnalysisProcessor;
    @Autowired UserActivityAnalytics userActivityAnalytics;
    @Autowired IoTAnomalyDetection ioTAnomalyDetection;
    @Autowired CrossFormatJoins crossFormatJoins;
    @Autowired RealTimeAggregations realTimeAggregations;

    /** StreamsBuilder comes from Boot's StreamsBuilderFactoryBean, so it uses the yml/env config. */
    @Autowired
    public void buildTopology(StreamsBuilder builder) {
        buildMultiFormatTopology(builder);
        logger.info("Topology: {}", builder.build().describe());
    }

    @Bean
    public StreamsBuilderFactoryBeanConfigurer streamsConfigurer(MeterRegistry registry) {
        return fb -> {
            fb.setCloseTimeout(30);                                    // seconds, used on @PreDestroy/stop
            fb.addListener(new KafkaStreamsMicrometerListener(registry)); // exports Streams metrics
            fb.setStateListener((newState, oldState) ->
                    logger.info("Kafka Streams state changed from {} to {}", oldState, newState));
            fb.setStreamsUncaughtExceptionHandler(t -> {
                logger.error("Unhandled exception in Kafka Streams thread", t);
                // Client goes to ERROR/NOT_RUNNING -> KafkaStreamsHealthIndicator goes DOWN
                // -> liveness probe fails -> k8s restarts the pod.
                return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
            });
        };
    }

    private void buildMultiFormatTopology(StreamsBuilder builder) {
        Map<String, Object> stockProps = createBaseSerdeProps();
        stockProps.put(KafkaProtobufDeserializerConfig.SPECIFIC_PROTOBUF_VALUE_TYPE, StockPriceProto.StockPrice.class.getName());
        KafkaProtobufSerde<StockPriceProto.StockPrice> stockProtobufSerde = new KafkaProtobufSerde<>();
        stockProtobufSerde.configure(stockProps, false);

        Map<String, Object> userProps = createBaseSerdeProps();
        userProps.put(KafkaProtobufDeserializerConfig.SPECIFIC_PROTOBUF_VALUE_TYPE, UserEventProto.UserEvent.class.getName());
        KafkaProtobufSerde<UserEventProto.UserEvent> userEventProtobufSerde = new KafkaProtobufSerde<>();
        userEventProtobufSerde.configure(userProps, false);

        Serde<GenericRecord> avroSerde = new GenericAvroSerde();
        avroSerde.configure(createBaseSerdeProps(), false);

        stockAnalysisProcessor.processAdvancedStockAnalytics(builder, stockProtobufSerde);
        userActivityAnalytics.processUserJourneyAnalytics(builder, userEventProtobufSerde);
        ioTAnomalyDetection.processIoTAnomalyDetection(builder, avroSerde);
        crossFormatJoins.processCrossFormatJoins(builder, stockProtobufSerde, userEventProtobufSerde, avroSerde);
        realTimeAggregations.processRealTimeAggregations(builder, stockProtobufSerde, avroSerde);
    }

    private Map<String, Object> createBaseSerdeProps() {
        Map<String, Object> p = new HashMap<>();
        p.put("schema.registry.url", schemaRegistryUrl);
        return p;
    }
}
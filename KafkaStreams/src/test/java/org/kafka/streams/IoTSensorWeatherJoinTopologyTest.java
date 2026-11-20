package org.kafka.streams;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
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

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class IoTSensorWeatherJoinTopologyTest {

    private static final String SCOPE = "iot-join";
    private static final String SENSOR_TOPIC = "iot-sensors-avro";
    private static final String WEATHER_TOPIC = "weather-data-avro";
    private static final String CORRELATION_TOPIC = "sensor-weather-correlations";
    private static final String MAINTENANCE_TOPIC = "sensor-maintenance-alerts";

    private static final Schema SENSOR_SCHEMA = new Schema.Parser().parse("""
        {"type":"record","name":"IoTSensorData","namespace":"org.kafka.avro.sensor","fields":[
          {"name":"sensorId","type":"string"},{"name":"sensorType","type":"string"},
          {"name":"location","type":"string"},{"name":"value","type":"double"},
          {"name":"unit","type":"string"},{"name":"timestamp","type":"long"},
          {"name":"batteryLevel","type":"int"},
          {"name":"metadata","type":{"type":"map","values":"string"},"default":{}}]}""");

    private static final Schema WEATHER_SCHEMA = new Schema.Parser().parse("""
        {"type":"record","name":"WeatherData","namespace":"org.kafka.avro.weather","fields":[
          {"name":"stationId","type":"string"},{"name":"temperature","type":"double"},
          {"name":"humidity","type":"double"},{"name":"pressure","type":"double"},
          {"name":"windSpeed","type":"double"},{"name":"windDirection","type":"int"},
          {"name":"timestamp","type":"long"},
          {"name":"location","type":{"type":"record","name":"GeoLocation","fields":[
            {"name":"latitude","type":"double"},{"name":"longitude","type":"double"}]}}]}""");

    private final ObjectMapper mapper = new ObjectMapper();
    private final Instant now = Instant.now();   // SensorHealth compares record timestamp to the wall clock

    private TopologyTestDriver driver;
    private TestInputTopic<String, GenericRecord> sensorIn;
    private TestInputTopic<String, GenericRecord> weatherIn;
    private TestOutputTopic<String, String> correlationOut;
    private TestOutputTopic<String, String> maintenanceOut;

    @BeforeEach
    void setUp() {
        IoTAnomalyDetection detection = new IoTAnomalyDetection();
        StreamsTestSupport.setField(detection, "sensorsAvroTopic", SENSOR_TOPIC);
        StreamsTestSupport.setField(detection, "weatherAvroTopic", WEATHER_TOPIC);
        StreamsTestSupport.setField(detection, "sensorWeatherCorrelations", CORRELATION_TOPIC);
        StreamsTestSupport.setField(detection, "sensorMaintenanceAlerts", MAINTENANCE_TOPIC);

        GenericAvroSerde avroSerde = StreamsTestSupport.avroSerde(StreamsTestSupport.registryUrl(SCOPE));
        StreamsBuilder builder = new StreamsBuilder();
        detection.processIoTAnomalyDetection(builder, avroSerde);

        driver = new TopologyTestDriver(builder.build(), StreamsTestSupport.streamsProps(SCOPE));
        sensorIn = driver.createInputTopic(SENSOR_TOPIC, new StringSerializer(), avroSerde.serializer());
        weatherIn = driver.createInputTopic(WEATHER_TOPIC, new StringSerializer(), avroSerde.serializer());
        correlationOut = driver.createOutputTopic(CORRELATION_TOPIC, new StringDeserializer(), new StringDeserializer());
        maintenanceOut = driver.createOutputTopic(MAINTENANCE_TOPIC, new StringDeserializer(), new StringDeserializer());
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    @Test
    void temperatureAtSameSite_withLargeDeviation_emitsAlertKeyedBySite() throws Exception {
        weatherIn.pipeInput("warehouse_1", weather("warehouse_1", 20.0), now);
        sensorIn.pipeInput("sensor_1", sensor("sensor_1", "temperature", "warehouse_1", 40.0, 50), now.plusSeconds(10));

        List<KeyValue<String, String>> alerts = correlationOut.readKeyValuesToList();
        assertEquals(1, alerts.size());
        assertEquals("warehouse_1", alerts.get(0).key);

        Map<String, Object> json = mapper.readValue(alerts.get(0).value, new TypeReference<>() {});
        assertEquals("WEATHER_SENSOR_CORRELATION", json.get("alertType"));
        assertEquals("sensor_1", json.get("sensorId"));
        assertEquals(20.0, ((Number) json.get("deviation")).doubleValue(), 1e-9);
    }

    @Test
    void sameSite_smallDeviation_noAlert() {
        weatherIn.pipeInput("warehouse_1", weather("warehouse_1", 20.0), now);
        sensorIn.pipeInput("sensor_1", sensor("sensor_1", "temperature", "warehouse_1", 22.0, 50), now.plusSeconds(10));

        assertTrue(correlationOut.isEmpty());
    }

    @Test
    void differentSite_neverJoins() {
        weatherIn.pipeInput("parking_lot", weather("parking_lot", 20.0), now);
        sensorIn.pipeInput("sensor_1", sensor("sensor_1", "temperature", "warehouse_1", 40.0, 50), now.plusSeconds(10));

        assertTrue(correlationOut.isEmpty());
    }

    @Test
    void nonTemperatureSensorsAreNotCorrelated() {
        weatherIn.pipeInput("warehouse_1", weather("warehouse_1", 20.0), now);
        sensorIn.pipeInput("sensor_2", sensor("sensor_2", "humidity", "warehouse_1", 90.0, 50), now.plusSeconds(10));

        assertTrue(correlationOut.isEmpty());
    }

    @Test
    void lowBattery_emitsMaintenanceAlert() throws Exception {
        sensorIn.pipeInput("sensor_3", sensor("sensor_3", "humidity", "office_floor_1", 40.0, 5), now);

        List<String> alerts = maintenanceOut.readValuesToList();
        assertFalse(alerts.isEmpty());
        Map<String, Object> json = mapper.readValue(alerts.get(0), new TypeReference<>() {});
        assertEquals("SENSOR_MAINTENANCE", json.get("alertType"));
        assertEquals("LOW_BATTERY", json.get("maintenanceType"));
    }

    @Test
    void healthySensor_noMaintenanceAlert() {
        sensorIn.pipeInput("sensor_4", sensor("sensor_4", "humidity", "office_floor_1", 40.0, 80), now);

        assertTrue(maintenanceOut.isEmpty());
    }

    private GenericRecord sensor(String id, String type, String location, double value, int battery) {
        GenericRecord r = new GenericData.Record(SENSOR_SCHEMA);
        r.put("sensorId", id);
        r.put("sensorType", type);
        r.put("location", location);
        r.put("value", value);
        r.put("unit", "C");
        r.put("timestamp", now.toEpochMilli());
        r.put("batteryLevel", battery);
        r.put("metadata", new HashMap<String, String>());
        return r;
    }

    private GenericRecord weather(String stationId, double temperature) {
        GenericRecord geo = new GenericData.Record(WEATHER_SCHEMA.getField("location").schema());
        geo.put("latitude", 9.9);
        geo.put("longitude", 76.3);
        GenericRecord r = new GenericData.Record(WEATHER_SCHEMA);
        r.put("stationId", stationId);
        r.put("temperature", temperature);
        r.put("humidity", 50.0);
        r.put("pressure", 1013.0);
        r.put("windSpeed", 5.0);
        r.put("windDirection", 90);
        r.put("timestamp", now.toEpochMilli());
        r.put("location", geo);
        return r;
    }
}

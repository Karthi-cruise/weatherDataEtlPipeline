/*
 * Flink Weather Stream Job — alternative to Spark for low-latency processing.
 * Run with: flink run -c WeatherJob flink_weather_job.jar
 */
package com.aurorawx.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.util.Collector;

import java.time.Duration;

public class WeatherJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
            .setBootstrapServers("localhost:9092")
            .setTopics("raw.weather.events")
            .setGroupId("flink-weather-consumer")
            .setStartingOffsets(OffsetsInitializer.latest())
            .setValueOnlyDeserializer(new SimpleStringSchema())
            .build();

        DataStream<String> stream = env.fromSource(
            kafkaSource,
            WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ofMinutes(10))
                .withTimestampAssigner((event, timestamp) -> extractTimestamp(event)),
            "Kafka Source"
        );

        stream
            .flatMap((String value, Collector<WeatherEvent> out) -> {
                try {
                    WeatherEvent evt = parseJson(value);
                    if (evt != null) out.collect(evt);
                } catch (Exception ignored) {}
            })
            .returns(WeatherEvent.class)
            .keyBy(WeatherEvent::getSensorId)
            .window(TumblingEventTimeWindows.of(Time.minutes(5)))
            .sum("tempC")
            .print();

        env.execute("Aurora-WX Flink Weather Job");
    }

    private static long extractTimestamp(String json) {
        // Parse timestamp from JSON - simplified
        return System.currentTimeMillis();
    }

    private static WeatherEvent parseJson(String json) {
        // Use Jackson/Gson in real impl
        return null;
    }

    public static class WeatherEvent {
        public long timestamp;
        public String sensorId;
        public double tempC;

        public String getSensorId() { return sensorId; }
    }
}

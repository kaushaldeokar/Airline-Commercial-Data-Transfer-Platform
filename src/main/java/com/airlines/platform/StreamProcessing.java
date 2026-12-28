package com.airlines.platform;

import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import java.time.Duration;
import java.util.Map;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.annotation.KafkaStreamsDefaultConfiguration;
import org.springframework.kafka.config.KafkaStreamsConfiguration;

@Configuration
@EnableKafkaStreams
@ConditionalOnProperty(name = "platform.role", havingValue = "streams")
public class StreamProcessing {
    @Bean(name = KafkaStreamsDefaultConfiguration.DEFAULT_STREAMS_CONFIG_BEAN_NAME)
    KafkaStreamsConfiguration streamsConfig(@Value("${spring.kafka.bootstrap-servers}") String bootstrap,
                                            @Value("${platform.schema-registry-url}") String registry) {
        return new KafkaStreamsConfiguration(Map.of(
                StreamsConfig.APPLICATION_ID_CONFIG, "airline-commercial-streams-v1",
                StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2,
                "schema.registry.url", registry,
                "auto.register.schemas", false));
    }

    @Bean
    GenericAvroSerde avroSerde(@Value("${platform.schema-registry-url}") String registry) {
        GenericAvroSerde serde = new GenericAvroSerde();
        serde.configure(Map.of("schema.registry.url", registry, "auto.register.schemas", false), false);
        return serde;
    }

    @Bean
    KStream<String, GenericRecord> topology(StreamsBuilder builder, GenericAvroSerde avro) {
        return buildTopology(builder, avro);
    }

    static KStream<String, GenericRecord> buildTopology(StreamsBuilder builder, GenericAvroSerde avro) {
        var avroInput = Consumed.with(Serdes.String(), avro);
        KStream<String, GenericRecord> searches = builder.stream("flight-search", avroInput);
        KStream<String, GenericRecord> bookings = builder.stream("booking-created", avroInput);
        KStream<String, String> counts = searches.mapValues(value -> "S")
                .merge(bookings.mapValues(value -> "B"));

        counts.groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofHours(1), Duration.ofMinutes(5)))
                .aggregate(() -> "0,0", (key, value, aggregate) -> {
                    String[] parts = aggregate.split(",");
                    long searchesCount = Long.parseLong(parts[0]) + ("S".equals(value) ? 1 : 0);
                    long bookingsCount = Long.parseLong(parts[1]) + ("B".equals(value) ? 1 : 0);
                    return searchesCount + "," + bookingsCount;
                }, Materialized.with(Serdes.String(), Serdes.String()))
                .toStream()
                .mapValues((window, aggregate) -> {
                    String[] parts = aggregate.split(",");
                    long searchCount = Long.parseLong(parts[0]);
                    long bookingCount = Long.parseLong(parts[1]);
                    GenericRecord result = new GenericData.Record(Contracts.schema("ConversionMetric"));
                    result.put("routeId", window.key());
                    result.put("windowStart", window.window().start());
                    result.put("windowEnd", window.window().end());
                    result.put("searches", searchCount);
                    result.put("bookings", bookingCount);
                    result.put("conversionRate", searchCount == 0 ? null : (double) bookingCount / searchCount);
                    return result;
                })
                .selectKey((window, value) -> window.key())
                .to("conversion-metrics", Produced.with(Serdes.String(), avro));

        KTable<String, Long> bookingCounts = bookings
                .selectKey((route, booking) -> booking.get("flightId").toString())
                .mapValues(booking -> booking.get("bookingId").toString())
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .count(Materialized.as("bookings-per-flight"));

        KStream<String, GenericRecord> changes = builder.stream("schedule-change", avroInput);
        changes.leftJoin(bookingCounts, (change, count) -> {
            GenericRecord result = new GenericData.Record(Contracts.schema("ScheduleImpact"));
            result.put("eventId", change.get("eventId").toString());
            result.put("flightId", change.get("flightId").toString());
            result.put("newDeparture", change.get("newDeparture").toString());
            result.put("bookingCount", count == null ? 0L : count);
            result.put("occurredAt", change.get("occurredAt"));
            return result;
        }).to("schedule-impact", Produced.with(Serdes.String(), avro));
        return changes;
    }
}

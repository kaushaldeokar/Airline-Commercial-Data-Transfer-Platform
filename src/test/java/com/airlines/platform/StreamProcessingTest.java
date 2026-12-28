package com.airlines.platform;

import static org.assertj.core.api.Assertions.assertThat;

import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import java.time.Instant;
import java.util.Map;
import java.util.Properties;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;

class StreamProcessingTest {
    @Test
    void aggregatesRouteHourAndJoinsScheduleToKnownBookings() {
        GenericAvroSerde serde = new GenericAvroSerde();
        serde.configure(Map.of("schema.registry.url", "mock://stream-test", "auto.register.schemas", true), false);
        StreamsBuilder builder = new StreamsBuilder();
        StreamProcessing.buildTopology(builder, serde);
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");

        try (TopologyTestDriver driver = new TopologyTestDriver(builder.build(), props)) {
            TestInputTopic<String, GenericRecord> search = driver.createInputTopic(
                    "flight-search", Serdes.String().serializer(), serde.serializer());
            TestInputTopic<String, GenericRecord> booking = driver.createInputTopic(
                    "booking-created", Serdes.String().serializer(), serde.serializer());
            TestInputTopic<String, GenericRecord> schedule = driver.createInputTopic(
                    "schedule-change", Serdes.String().serializer(), serde.serializer());
            TestOutputTopic<String, GenericRecord> metrics = driver.createOutputTopic(
                    "conversion-metrics", Serdes.String().deserializer(), serde.deserializer());
            TestOutputTopic<String, GenericRecord> impacts = driver.createOutputTopic(
                    "schedule-impact", Serdes.String().deserializer(), serde.deserializer());

            Instant time = Instant.parse("2026-01-01T12:15:00Z");
            search.pipeInput("BOM-DEL", Contracts.record("SearchEvent", Map.of(
                    "eventId", "s1", "routeId", "BOM-DEL", "travelDate", "2026-02-01",
                    "passengers", 1, "occurredAt", time.toEpochMilli())), time);
            booking.pipeInput("BOM-DEL", Contracts.record("BookingEvent", Map.of(
                    "eventId", "b1", "routeId", "BOM-DEL", "flightId", "AI100",
                    "bookingId", "booking-1", "occurredAt", time.toEpochMilli())), time);
            var results = metrics.readValuesToList();
            GenericRecord last = results.get(results.size() - 1);
            assertThat(last.get("searches")).isEqualTo(1L);
            assertThat(last.get("bookings")).isEqualTo(1L);
            assertThat(last.get("conversionRate")).isEqualTo(1.0);
            assertThat(last.get("windowStart")).isEqualTo(Instant.parse("2026-01-01T12:00:00Z").toEpochMilli());

            booking.pipeInput("DEL-MAA", Contracts.record("BookingEvent", Map.of(
                    "eventId", "b2", "routeId", "DEL-MAA", "flightId", "AI200",
                    "bookingId", "booking-2", "occurredAt", time.toEpochMilli())), time);
            GenericRecord noSearch = metrics.readValue();
            assertThat(noSearch.get("conversionRate")).isNull();
            assertThat(noSearch.get("bookings")).isEqualTo(1L);

            schedule.pipeInput("AI100", Contracts.record("ScheduleChangeEvent", Map.of(
                    "eventId", "c1", "flightId", "AI100", "newDeparture", "2026-02-01T12:00:00Z",
                    "reason", "weather", "occurredAt", time.toEpochMilli())), time);
            assertThat(impacts.readValue().get("bookingCount")).isEqualTo(1L);

            schedule.pipeInput("AI999", Contracts.record("ScheduleChangeEvent", Map.of(
                    "eventId", "c2", "flightId", "AI999", "newDeparture", "2026-02-01T12:00:00Z",
                    "reason", "weather", "occurredAt", time.toEpochMilli())), time);
            assertThat(impacts.readValue().get("bookingCount")).isEqualTo(0L);
        }
    }
}

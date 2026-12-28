package com.airlines.platform;

import io.minio.BucketExistsArgs;
import io.minio.MakeBucketArgs;
import io.minio.MinioClient;
import io.minio.PutObjectArgs;
import io.micrometer.core.instrument.Metrics;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;

public final class Consumers {
    private Consumers() {}

    @Configuration
    @ConditionalOnProperty(name = "platform.role", havingValue = "revenue")
    static class Revenue {
        private final JdbcTemplate db;
        Revenue(JdbcTemplate db) { this.db = db; }

        @KafkaListener(topics = "conversion-metrics", groupId = "revenue-metrics")
        void consume(GenericRecord event) {
            db.update("""
                INSERT INTO conversion_metrics(route_id,window_start,window_end,searches,bookings,conversion_rate)
                VALUES (?,?,?,?,?,?) ON CONFLICT(route_id,window_start) DO UPDATE SET
                window_end=EXCLUDED.window_end, searches=EXCLUDED.searches,
                bookings=EXCLUDED.bookings, conversion_rate=EXCLUDED.conversion_rate
                """, event.get("routeId").toString(), event.get("windowStart"), event.get("windowEnd"),
                    event.get("searches"), event.get("bookings"), event.get("conversionRate"));
            Metrics.counter("airline.events.processed", "role", "revenue").increment();
        }
    }

    @Configuration
    @ConditionalOnProperty(name = "platform.role", havingValue = "inventory")
    static class Inventory {
        private final JdbcTemplate db;
        Inventory(JdbcTemplate db) { this.db = db; }
        @KafkaListener(topics = "schedule-change", groupId = "inventory-schedule")
        void consume(GenericRecord event) { reaction(db, event, "inventory", "Inventory review required"); }
    }

    @Configuration
    @ConditionalOnProperty(name = "platform.role", havingValue = "pricing")
    static class Pricing {
        private final JdbcTemplate db;
        Pricing(JdbcTemplate db) { this.db = db; }
        @KafkaListener(topics = "schedule-change", groupId = "pricing-schedule")
        void consume(GenericRecord event) { reaction(db, event, "pricing", "Price review required"); }
    }

    @Configuration
    @ConditionalOnProperty(name = "platform.role", havingValue = "notification")
    static class Notification {
        private final JdbcTemplate db;
        Notification(JdbcTemplate db) { this.db = db; }
        @KafkaListener(topics = "schedule-change", groupId = "notification-schedule")
        void consume(GenericRecord event) { reaction(db, event, "notification", "Passenger notification required"); }
    }

    @Configuration
    @ConditionalOnProperty(name = "platform.role", havingValue = "planning")
    static class Planning {
        private final JdbcTemplate db;
        Planning(JdbcTemplate db) { this.db = db; }
        @KafkaListener(topics = "schedule-impact", groupId = "planning-impact")
        void consume(GenericRecord event) {
            reaction(db, event, "planning", "Bookings potentially affected: " + event.get("bookingCount"));
        }
    }

    private static void reaction(JdbcTemplate db, GenericRecord event, String role, String message) {
        long now = System.currentTimeMillis();
        int inserted = db.update("""
            INSERT INTO schedule_reactions(event_id,role,flight_id,details,occurred_at,processed_at)
            VALUES (?,?,?,?,?,?) ON CONFLICT(event_id,role) DO NOTHING
            """, event.get("eventId").toString(), role, event.get("flightId").toString(),
                message + "; new departure: " + event.get("newDeparture"),
                event.get("occurredAt"), now);
        if (inserted > 0) {
            long occurredAt = (long) event.get("occurredAt");
            Metrics.timer("airline.schedule.processing.latency", "role", role)
                    .record(Math.max(0, now - occurredAt), TimeUnit.MILLISECONDS);
            Metrics.counter("airline.events.processed", "role", role).increment();
        }
    }

    @Configuration
    @ConditionalOnProperty(name = "platform.role", havingValue = "archive")
    static class Archive {
        private final MinioClient minio;
        private final String bucket;

        Archive(MinioClient minio, @Value("${platform.archive.bucket}") String bucket) {
            this.minio = minio;
            this.bucket = bucket;
        }

        @Bean
        static MinioClient minioClient(@Value("${platform.archive.endpoint}") String endpoint,
                                       @Value("${platform.archive.access-key}") String access,
                                       @Value("${platform.archive.secret-key}") String secret,
                                       @Value("${platform.archive.bucket}") String bucket) throws Exception {
            MinioClient client = MinioClient.builder().endpoint(endpoint).credentials(access, secret).build();
            if (!client.bucketExists(BucketExistsArgs.builder().bucket(bucket).build())) {
                client.makeBucket(MakeBucketArgs.builder().bucket(bucket).build());
            }
            return client;
        }

        @KafkaListener(topics = {"flight-search", "booking-created", "schedule-change", "conversion-metrics",
                "schedule-impact"}, groupId = "event-archive")
        void consume(ConsumerRecord<String, GenericRecord> record) throws Exception {
            byte[] data = record.value().toString().getBytes(StandardCharsets.UTF_8);
            String key = record.topic() + "/" + record.partition() + "/" + record.offset() + ".json";
            minio.putObject(PutObjectArgs.builder().bucket(bucket).object(key)
                    .stream(new ByteArrayInputStream(data), data.length, -1)
                    .contentType("application/json").build());
            Metrics.counter("airline.events.processed", "role", "archive").increment();
        }
    }
}

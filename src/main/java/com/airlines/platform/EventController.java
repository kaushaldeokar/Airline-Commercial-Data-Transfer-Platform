package com.airlines.platform;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import org.apache.avro.generic.GenericRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/events")
@ConditionalOnProperty(name = "platform.role", havingValue = "producer", matchIfMissing = true)
public class EventController {
    private final KafkaTemplate<String, GenericRecord> kafka;

    public EventController(KafkaTemplate<String, GenericRecord> kafka) {
        this.kafka = kafka;
    }

    public record Search(@NotBlank @Size(max = 32) String routeId, @jakarta.validation.constraints.NotNull LocalDate travelDate,
                         @Min(1) int passengers) {}
    public record Booking(@NotBlank @Size(max = 32) String routeId, @NotBlank @Size(max = 64) String flightId, @NotBlank String bookingId) {}
    public record ScheduleChange(@NotBlank @Size(max = 64) String flightId, @jakarta.validation.constraints.NotNull Instant newDeparture,
                                 @NotBlank String reason) {}
    public record Accepted(String eventId) {}

    @PostMapping("/searches")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Accepted search(@Valid @RequestBody Search input) throws ExecutionException, InterruptedException {
        String id = UUID.randomUUID().toString();
        long now = System.currentTimeMillis();
        publish("flight-search", input.routeId(), now, Contracts.record("SearchEvent", Map.of(
                "eventId", id, "routeId", input.routeId(), "travelDate", input.travelDate().toString(),
                "passengers", input.passengers(), "occurredAt", now)));
        return new Accepted(id);
    }

    @PostMapping("/bookings")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Accepted booking(@Valid @RequestBody Booking input) throws ExecutionException, InterruptedException {
        String id = UUID.randomUUID().toString();
        long now = System.currentTimeMillis();
        publish("booking-created", input.routeId(), now, Contracts.record("BookingEvent", Map.of(
                "eventId", id, "routeId", input.routeId(), "flightId", input.flightId(),
                "bookingId", input.bookingId(), "occurredAt", now)));
        return new Accepted(id);
    }

    @PostMapping("/schedule-changes")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Accepted schedule(@Valid @RequestBody ScheduleChange input) throws ExecutionException, InterruptedException {
        String id = UUID.randomUUID().toString();
        long now = System.currentTimeMillis();
        publish("schedule-change", input.flightId(), now, Contracts.record("ScheduleChangeEvent", Map.of(
                "eventId", id, "flightId", input.flightId(), "newDeparture", input.newDeparture().toString(),
                "reason", input.reason(), "occurredAt", now)));
        return new Accepted(id);
    }

    private void publish(String topic, String key, long timestamp, GenericRecord event)
            throws ExecutionException, InterruptedException {
        kafka.send(topic, null, timestamp, key, event).get();
    }
}

package com.airlines.platform;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.Collections;
import org.springframework.boot.autoconfigure.kafka.DefaultKafkaConsumerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.MicrometerConsumerListener;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class ConsumerConfiguration {
    @Bean
    DefaultErrorHandler errorHandler() {
        DefaultErrorHandler handler = new DefaultErrorHandler(new FixedBackOff(1000L, FixedBackOff.UNLIMITED_ATTEMPTS));
        handler.setClassifications(Collections.emptyMap(), true);
        return handler;
    }

    @Bean
    DefaultKafkaConsumerFactoryCustomizer consumerMetrics(MeterRegistry registry) {
        return factory -> factory.addListener(new MicrometerConsumerListener<>(registry));
    }
}

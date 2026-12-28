package com.airlines.platform;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.ApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {"platform.role=streams", "spring.kafka.streams.auto-startup=false"})
class StreamsWiringTest {
    @Autowired ApplicationContext context;
    @MockBean JdbcTemplate db;

    @Test
    void buildsStreamRoleWithoutStartingBroker() {
        assertThat(context.getBeansOfType(StreamsBuilderFactoryBean.class)).hasSize(1);
        assertThat(context.getBeansOfType(Consumers.Inventory.class)).isEmpty();
    }
}

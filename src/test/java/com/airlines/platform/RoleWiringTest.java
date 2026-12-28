package com.airlines.platform;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.ApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {"platform.role=inventory", "spring.kafka.listener.auto-startup=false"})
class RoleWiringTest {
    @Autowired ApplicationContext context;
    @MockBean JdbcTemplate db;

    @Test
    void enablesOnlySelectedConsumerRole() {
        assertThat(context.getBeansOfType(Consumers.Inventory.class)).hasSize(1);
        assertThat(context.getBeansOfType(Consumers.Pricing.class)).isEmpty();
        assertThat(context.getBeansOfType(Consumers.Notification.class)).isEmpty();
        assertThat(context.getBeansOfType(EventController.class)).isEmpty();
    }
}

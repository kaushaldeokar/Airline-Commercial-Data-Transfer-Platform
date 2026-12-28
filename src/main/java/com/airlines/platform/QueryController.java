package com.airlines.platform;

import java.util.List;
import java.util.Map;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api")
@ConditionalOnProperty(name = "platform.role", havingValue = "producer", matchIfMissing = true)
public class QueryController {
    private final JdbcTemplate db;
    public QueryController(JdbcTemplate db) { this.db = db; }

    @GetMapping("/conversion-metrics")
    List<Map<String, Object>> metrics() {
        return db.queryForList("SELECT * FROM conversion_metrics ORDER BY window_start DESC, route_id LIMIT 1000");
    }

    @GetMapping("/schedule-reactions")
    List<Map<String, Object>> reactions() {
        return db.queryForList("SELECT * FROM schedule_reactions ORDER BY processed_at DESC LIMIT 1000");
    }
}

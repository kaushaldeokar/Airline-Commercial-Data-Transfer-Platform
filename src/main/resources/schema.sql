CREATE TABLE IF NOT EXISTS conversion_metrics (
  route_id VARCHAR(32) NOT NULL, window_start BIGINT NOT NULL, window_end BIGINT NOT NULL,
  searches BIGINT NOT NULL, bookings BIGINT NOT NULL, conversion_rate DOUBLE PRECISION,
  PRIMARY KEY (route_id, window_start)
);
CREATE TABLE IF NOT EXISTS schedule_reactions (
  event_id VARCHAR(64) NOT NULL, role VARCHAR(32) NOT NULL, flight_id VARCHAR(64) NOT NULL,
  details TEXT NOT NULL, occurred_at BIGINT NOT NULL, processed_at BIGINT NOT NULL,
  PRIMARY KEY (event_id, role)
);

CREATE DATABASE IF NOT EXISTS earthquake_db;

USE earthquake_db;

CREATE TABLE IF NOT EXISTS earthquakes (
    id VARCHAR(100) PRIMARY KEY,
    place VARCHAR(255),
    magnitude DOUBLE,
    event_time TIMESTAMP NULL,
    updated_time TIMESTAMP NULL,
    longitude DOUBLE,
    latitude DOUBLE,
    depth DOUBLE,
    alert VARCHAR(50),
    tsunami INT,
    source VARCHAR(50),
    inserted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

CREATE INDEX idx_earthquakes_event_time ON earthquakes(event_time);
CREATE INDEX idx_earthquakes_magnitude ON earthquakes(magnitude);
CREATE INDEX idx_earthquakes_alert ON earthquakes(alert);


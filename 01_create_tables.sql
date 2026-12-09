CREATE TABLE IF NOT EXISTS crime_by_type_window (
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    crime_type TEXT NOT NULL,
    total BIGINT NOT NULL CHECK (total >= 0),
    PRIMARY KEY (window_start, window_end, crime_type),
    CHECK (window_end > window_start)
);

CREATE TABLE IF NOT EXISTS crime_by_area_window (
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    area_name TEXT NOT NULL,
    total BIGINT NOT NULL CHECK (total >= 0),
    PRIMARY KEY (window_start, window_end, area_name),
    CHECK (window_end > window_start)
);

CREATE TABLE IF NOT EXISTS crime_by_hour_window (
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    hour INTEGER NOT NULL CHECK (hour BETWEEN 0 AND 23),
    total BIGINT NOT NULL CHECK (total >= 0),
    PRIMARY KEY (window_start, window_end, hour),
    CHECK (window_end > window_start)
);
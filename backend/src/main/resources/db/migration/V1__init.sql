-- Fleet Tracker schema
-- gen_random_uuid() is built into PostgreSQL 13+, no extension needed

CREATE TABLE units (
    id          VARCHAR(50)  PRIMARY KEY,
    status      VARCHAR(20)  NOT NULL DEFAULT 'OFFLINE',
    last_lat    DOUBLE PRECISION,
    last_lon    DOUBLE PRECISION,
    last_seen_at TIMESTAMPTZ,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE trips (
    id           UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    rider_id     VARCHAR(100) NOT NULL,
    unit_id      VARCHAR(50)  REFERENCES units(id),
    status       VARCHAR(20)  NOT NULL DEFAULT 'REQUESTED',
    requested_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    assigned_at  TIMESTAMPTZ,
    completed_at TIMESTAMPTZ
);

CREATE INDEX idx_trips_rider_id ON trips(rider_id);
CREATE INDEX idx_trips_status   ON trips(status);
CREATE INDEX idx_trips_unit_id  ON trips(unit_id);

CREATE TABLE assignments (
    id                   UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    trip_id              UUID        NOT NULL REFERENCES trips(id),
    unit_id              VARCHAR(50) NOT NULL REFERENCES units(id),
    assigned_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    assigned_by_instance VARCHAR(100)
);

CREATE INDEX idx_assignments_trip_id ON assignments(trip_id);
CREATE INDEX idx_assignments_unit_id ON assignments(unit_id);

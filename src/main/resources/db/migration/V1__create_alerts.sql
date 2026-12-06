CREATE TABLE alerts (
    id               BIGSERIAL PRIMARY KEY,
    service          VARCHAR(255) NOT NULL,
    window_start     TIMESTAMP WITH TIME ZONE NOT NULL,
    window_end       TIMESTAMP WITH TIME ZONE NOT NULL,
    total            BIGINT NOT NULL,
    errors           BIGINT NOT NULL,
    error_rate       DOUBLE PRECISION NOT NULL,
    summary          VARCHAR(1000),
    likely_cause     VARCHAR(1000),
    suggested_action VARCHAR(1000),
    stored_at        TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT uq_alerts_service_window UNIQUE (service, window_start)
);
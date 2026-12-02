CREATE TABLE IF NOT EXISTS account_operations (
    operation_id VARCHAR(160) PRIMARY KEY,
    kind VARCHAR(32) NOT NULL,
    reservation_id VARCHAR(128) NOT NULL DEFAULT '',
    user_id BIGINT NOT NULL,
    currency VARCHAR(16) NOT NULL,
    amount DECIMAL(36, 0) NOT NULL,
    created_at BIGINT NOT NULL,
    KEY idx_account_operations_reservation (reservation_id),
    KEY idx_account_operations_user_currency (user_id, currency),
    CONSTRAINT fk_account_operations_user
        FOREIGN KEY (user_id) REFERENCES users (user_id),
    CONSTRAINT chk_account_operations_amount CHECK (amount > 0)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS funding_requests (
    request_id VARCHAR(64) PRIMARY KEY,
    kind VARCHAR(16) NOT NULL,
    user_id BIGINT NOT NULL,
    currency VARCHAR(16) NOT NULL,
    amount DECIMAL(36, 0) NOT NULL,
    network VARCHAR(32) NOT NULL,
    destination VARCHAR(256) NOT NULL DEFAULT '',
    idempotency_key VARCHAR(128) NOT NULL,
    status VARCHAR(24) NOT NULL,
    provider VARCHAR(64) NOT NULL,
    provider_reference VARCHAR(128) NOT NULL DEFAULT '',
    failure_reason VARCHAR(1024) NOT NULL DEFAULT '',
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    UNIQUE KEY uk_funding_idempotency (kind, user_id, idempotency_key),
    KEY idx_funding_user_created (user_id, created_at, request_id),
    KEY idx_funding_status_updated (status, updated_at, request_id),
    CONSTRAINT fk_funding_requests_user
        FOREIGN KEY (user_id) REFERENCES users (user_id),
    CONSTRAINT chk_funding_kind CHECK (kind IN ('DEPOSIT', 'WITHDRAWAL')),
    CONSTRAINT chk_funding_amount CHECK (amount > 0),
    CONSTRAINT chk_funding_status CHECK (
        status IN ('PENDING', 'PROCESSING', 'APPLYING', 'COMPENSATING', 'COMPLETED', 'FAILED')
    )
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS funding_request_events (
    id BIGINT NOT NULL AUTO_INCREMENT,
    request_id VARCHAR(64) NOT NULL,
    from_status VARCHAR(24) NOT NULL,
    to_status VARCHAR(24) NOT NULL,
    reason VARCHAR(1024) NOT NULL DEFAULT '',
    created_at BIGINT NOT NULL,
    PRIMARY KEY (id),
    KEY idx_funding_events_request_id (request_id, id),
    CONSTRAINT fk_funding_events_request
        FOREIGN KEY (request_id) REFERENCES funding_requests (request_id)
) ENGINE=InnoDB;

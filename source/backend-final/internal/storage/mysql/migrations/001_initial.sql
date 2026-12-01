CREATE TABLE IF NOT EXISTS users (
    user_id BIGINT PRIMARY KEY,
    username VARCHAR(64) NOT NULL,
    email VARCHAR(128) NOT NULL,
    password_hash VARCHAR(255) NOT NULL,
    status TINYINT NOT NULL DEFAULT 1,
    created_at BIGINT NOT NULL,
    UNIQUE KEY uk_users_username (username),
    UNIQUE KEY uk_users_email (email),
    CONSTRAINT chk_users_status CHECK (status IN (1, 2))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS user_assets (
    id BIGINT NOT NULL AUTO_INCREMENT,
    user_id BIGINT NOT NULL,
    currency VARCHAR(16) NOT NULL,
    available DECIMAL(36, 0) NOT NULL DEFAULT 0,
    frozen DECIMAL(36, 0) NOT NULL DEFAULT 0,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_user_currency (user_id, currency),
    CONSTRAINT fk_user_assets_user FOREIGN KEY (user_id) REFERENCES users (user_id),
    CONSTRAINT chk_user_assets_available CHECK (available >= 0),
    CONSTRAINT chk_user_assets_frozen CHECK (frozen >= 0)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS account_reservations (
    reservation_id VARCHAR(128) PRIMARY KEY,
    user_id BIGINT NOT NULL,
    currency VARCHAR(16) NOT NULL,
    amount DECIMAL(36, 0) NOT NULL,
    remaining DECIMAL(36, 0) NOT NULL,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    KEY idx_reservations_user_currency (user_id, currency),
    CONSTRAINT fk_reservations_user FOREIGN KEY (user_id) REFERENCES users (user_id),
    CONSTRAINT chk_reservations_amount CHECK (amount > 0),
    CONSTRAINT chk_reservations_remaining CHECK (remaining >= 0 AND remaining <= amount)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS account_settlements (
    reference VARCHAR(128) NOT NULL,
    reservation_id VARCHAR(128) NOT NULL,
    to_user_id BIGINT NOT NULL,
    currency VARCHAR(16) NOT NULL,
    amount DECIMAL(36, 0) NOT NULL,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (reference, reservation_id),
    KEY idx_settlements_reservation (reservation_id),
    CONSTRAINT fk_settlements_user FOREIGN KEY (to_user_id) REFERENCES users (user_id),
    CONSTRAINT chk_settlements_amount CHECK (amount > 0)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ledger_entries (
    id BIGINT NOT NULL AUTO_INCREMENT,
    reference VARCHAR(128) NOT NULL,
    reservation_id VARCHAR(128) NOT NULL DEFAULT '',
    kind VARCHAR(32) NOT NULL,
    user_id BIGINT NOT NULL,
    currency VARCHAR(16) NOT NULL,
    available_delta DECIMAL(36, 0) NOT NULL DEFAULT 0,
    frozen_delta DECIMAL(36, 0) NOT NULL DEFAULT 0,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (id),
    KEY idx_ledger_user_currency_id (user_id, currency, id),
    KEY idx_ledger_reservation (reservation_id),
    KEY idx_ledger_reference (reference),
    CONSTRAINT fk_ledger_user FOREIGN KEY (user_id) REFERENCES users (user_id)
) ENGINE=InnoDB;

-- API key storage follows the funding state-machine migration.
CREATE TABLE IF NOT EXISTS api_keys (
    api_key_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    user_id BIGINT NOT NULL,
    name VARCHAR(128) NOT NULL,
    secret_hash BINARY(32) NOT NULL,
    permissions JSON NOT NULL,
    created_at BIGINT NOT NULL,
    revoked_at BIGINT NOT NULL DEFAULT 0,
    KEY idx_api_keys_user_created (user_id, created_at),
    CONSTRAINT fk_api_keys_user FOREIGN KEY (user_id) REFERENCES users (user_id),
    CONSTRAINT chk_api_keys_revoked_at CHECK (revoked_at >= 0)
) ENGINE=InnoDB;

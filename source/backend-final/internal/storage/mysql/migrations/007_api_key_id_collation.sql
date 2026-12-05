-- Repair databases created before 006 declared the API key identifier
-- collation explicitly.
ALTER TABLE api_keys
    MODIFY api_key_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL;

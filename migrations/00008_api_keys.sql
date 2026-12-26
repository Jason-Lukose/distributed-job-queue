-- +goose Up

-- Only a hash of each key is stored, so nobody who reads this table, or a backup
-- of it, can call the API. A key is 256 random bits, so a plain SHA-256 is
-- enough: there is no guessable password to protect with a slow hash.
CREATE TABLE api_keys (
    id         uuid        PRIMARY KEY DEFAULT uuidv7(),
    tenant_id  text        NOT NULL,
    name       text        NOT NULL DEFAULT '',
    key_hash   bytea       NOT NULL UNIQUE CHECK (length(key_hash) = 32),
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz
);

-- +goose Down
DROP TABLE api_keys;

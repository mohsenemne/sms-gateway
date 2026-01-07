CREATE TABLE IF NOT EXISTS clients (
    id TEXT PRIMARY KEY,
    created_at TIMESTAMP NOT NULL,
    balance_normal INT NOT NULL DEFAULT 0,
    balance_express INT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    client_id TEXT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    "to" TEXT NOT NULL,
    body TEXT NOT NULL,
    idempotency_key TEXT UNIQUE,
    lane INT NOT NULL,
    status TEXT NOT NULL,
    retry INT DEFAULT 0,
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_messages_client ON messages(client_id);
CREATE INDEX IF NOT EXISTS idx_messages_status ON messages(status);

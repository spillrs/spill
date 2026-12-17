CREATE TABLE publications (
    target TEXT PRIMARY KEY,
    pubkey TEXT NOT NULL,
    salt BLOB NOT NULL DEFAULT X'' CHECK (length(salt) <= 64),
    torrent_id TEXT NOT NULL,
    info_hash TEXT NOT NULL,
    name TEXT,
    seq INTEGER NOT NULL CHECK (seq >= 1),
    signed_value BLOB NOT NULL,
    signature BLOB NOT NULL CHECK (length(signature) = 64),
    cas_seq INTEGER CHECK (cas_seq IS NULL OR cas_seq >= 0),
    state TEXT NOT NULL CHECK (state IN ('pending', 'published', 'conflict')),
    republish_interval_secs INTEGER NOT NULL DEFAULT 3600 CHECK (republish_interval_secs >= 60),
    created_at INTEGER NOT NULL,
    last_published_at INTEGER,
    last_stored_nodes INTEGER NOT NULL DEFAULT 0,
    last_cas_conflicts INTEGER NOT NULL DEFAULT 0,
    last_seq_conflicts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    UNIQUE (pubkey, salt)
);
CREATE TABLE publication_seq_history (
    target TEXT PRIMARY KEY,
    pubkey TEXT NOT NULL,
    salt BLOB NOT NULL DEFAULT X'' CHECK (length(salt) <= 64),
    last_seq INTEGER NOT NULL CHECK (last_seq >= 1),
    UNIQUE (pubkey, salt)
);

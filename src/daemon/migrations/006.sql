CREATE TABLE subscriptions (
    target TEXT PRIMARY KEY,
    pubkey TEXT NOT NULL,
    salt BLOB NOT NULL DEFAULT X'' CHECK (length(salt) <= 64),
    uri TEXT NOT NULL,
    name TEXT,
    output_dir TEXT NOT NULL,
    remote INTEGER NOT NULL DEFAULT 0 CHECK (remote IN (0, 1)),
    retention TEXT NOT NULL DEFAULT 'keep'
        CHECK (retention IN ('keep', 'remove', 'delete_payload')),
    poll_interval_secs INTEGER NOT NULL DEFAULT 1800 CHECK (poll_interval_secs >= 60),
    paused INTEGER NOT NULL DEFAULT 0 CHECK (paused IN (0, 1)),
    settings TEXT NOT NULL CHECK (json_valid(settings)),
    seq INTEGER CHECK (seq IS NULL OR seq >= 0),
    signed_value BLOB,
    signature BLOB CHECK (signature IS NULL OR length(signature) = 64),
    current_torrent_id TEXT REFERENCES torrents(id) ON DELETE SET NULL,
    current_torrent_owned INTEGER NOT NULL DEFAULT 0 CHECK (current_torrent_owned IN (0, 1)),
    added_at INTEGER NOT NULL,
    last_checked_at INTEGER,
    last_updated_at INTEGER,
    last_reannounced_at INTEGER,
    last_error TEXT,
    UNIQUE (pubkey, salt),
    CHECK (current_torrent_id IS NOT NULL OR current_torrent_owned = 0)
);
CREATE TABLE subscription_retirements (
    torrent_id TEXT PRIMARY KEY REFERENCES torrents(id) ON DELETE CASCADE,
    subscription_target TEXT NOT NULL REFERENCES subscriptions(target) ON DELETE CASCADE,
    replacement_torrent_id TEXT NOT NULL REFERENCES torrents(id) ON DELETE CASCADE,
    action TEXT NOT NULL CHECK (action IN ('remove', 'delete_payload')),
    created_at INTEGER NOT NULL
);

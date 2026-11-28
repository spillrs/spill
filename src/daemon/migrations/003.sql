ALTER TABLE torrents ADD COLUMN remote INTEGER NOT NULL DEFAULT 0 CHECK (remote IN (0, 1));

CREATE TABLE remote_checkpoint (
    torrent_id TEXT PRIMARY KEY NOT NULL REFERENCES torrents(id) ON DELETE CASCADE,
    binding TEXT NOT NULL,
    verified BLOB NOT NULL
) WITHOUT ROWID;

CREATE TABLE remote_piece (
    torrent_id TEXT NOT NULL REFERENCES remote_checkpoint(torrent_id) ON DELETE CASCADE,
    piece_index INTEGER NOT NULL CHECK (piece_index >= 0),
    guard TEXT NOT NULL,
    PRIMARY KEY (torrent_id, piece_index)
) WITHOUT ROWID;

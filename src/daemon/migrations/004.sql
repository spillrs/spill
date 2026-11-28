ALTER TABLE remote_piece ADD COLUMN temporary_root BLOB CHECK (length(temporary_root) = 32);
CREATE INDEX remote_temporary_roots ON remote_piece(torrent_id) WHERE temporary_root IS NOT NULL;

ALTER TABLE torrents ADD COLUMN adopt_partial INTEGER NOT NULL DEFAULT 0 CHECK (adopt_partial IN (0, 1));

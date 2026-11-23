CREATE TABLE IF NOT EXISTS assets (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    parent_id TEXT REFERENCES assets(id) ON DELETE RESTRICT,
    asset_path TEXT NOT NULL UNIQUE
);

CREATE INDEX IF NOT EXISTS idx_assets_parent_id ON assets(parent_id);

ALTER TABLE tags
    ADD COLUMN IF NOT EXISTS asset_id TEXT REFERENCES assets(id) ON DELETE SET NULL;

CREATE INDEX IF NOT EXISTS idx_tags_asset_id ON tags(asset_id);

-- images are the names of the images that a cluster offers for commands, as JSON, as it told them in its last call. NULL: it told none, and has
-- the image "standard" alone.
ALTER TABLE gleipnir_members ADD COLUMN images TEXT;

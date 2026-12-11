-- Run in a disposable example database as its owner.
CREATE TABLE example_items (key text PRIMARY KEY, value text NOT NULL);
INSERT INTO example_items(key, value) VALUES ('release', 'ready');
-- Give your dedicated application role SELECT on example_items only.

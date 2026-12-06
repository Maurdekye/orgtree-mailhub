-- Mail hub: thread pictures (feature `thread_pictures`, schema 23):
-- one current bounded normalized PNG record (or removal tombstone with NULL
-- data/sha256) per thread. Cascades on thread deletion (address turnover or
-- closed-thread sweep) so a later owner of a reused address or a later thread
-- of the same name never sees old pictures.
CREATE TABLE IF NOT EXISTS thread_pictures (
  thread_n  bigint PRIMARY KEY REFERENCES threads (n) ON DELETE CASCADE,
  revision  text COLLATE "C" NOT NULL,
  sha256    text,
  width     integer NOT NULL DEFAULT 0,
  height    integer NOT NULL DEFAULT 0,
  bytes     integer NOT NULL DEFAULT 0,
  data      bytea
);

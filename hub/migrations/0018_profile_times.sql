-- mail hub v2.6.1, schema 18: profile fields' set times (docs/v2-additions.md,
-- "Profile times"; Orgtree docket hubchat-contacts-display-names-keep-resetting-to,
-- user 2026-11-29 16:08Z "the most recently set name for a given identity
-- propogates to all other devices hosting it over the mailhub", 16:10Z "same for
-- all profile changes, incl. picture, bio, and language"). When each field got
-- its value, in unix milliseconds by the clock of the device that set it (never
-- later than the hub's clock when it arrived), or NULL for not known (set before
-- 2.6.1, or by a client that sends no time). The newest value of each field wins.
-- A hub without schema 18 refuses a database that has it ("newer than this hub
-- understands"): going back means restoring a backup from before
-- (docs/OPERATIONS.md).

ALTER TABLE identities ADD COLUMN name_at bigint, ADD COLUMN about_at bigint, ADD COLUMN language_at bigint;

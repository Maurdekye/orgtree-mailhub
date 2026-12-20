-- Existing rows carry no proof of the owner at upload time.
ALTER TABLE uploads ADD COLUMN upload_owner text,
    ADD COLUMN name_tainted boolean NOT NULL DEFAULT false;
ALTER TABLE attachments ADD COLUMN upload_owner text,
    ADD COLUMN recipient_owner text,
    ADD COLUMN verified_sha256 text,
    ADD COLUMN name_tainted boolean NOT NULL DEFAULT false;

-- Only committed reclamations appear here. Never infer orphans from a
-- directory scan, which could see a renamed upload before publication.
CREATE TABLE reclaimed_blobs (id text PRIMARY KEY);

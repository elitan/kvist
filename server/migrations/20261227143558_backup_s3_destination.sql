-- Where the object of a backup in S3 is, so that later changes to the backup policy don't lose it.
-- Without credentials. NULL for local backups, and for those of older versions: for them, the
-- current policy still applies.
ALTER TABLE backups ADD COLUMN s3_endpoint TEXT;
ALTER TABLE backups ADD COLUMN s3_bucket TEXT;
ALTER TABLE backups ADD COLUMN s3_region TEXT;
ALTER TABLE backups ADD COLUMN s3_prefix TEXT;

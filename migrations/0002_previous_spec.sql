-- Runtime config a service ran before its last change (image, port, command, env,
-- secret refs, IAM role, resources), so a rollback restores all of it, not only the image.
ALTER TABLE services ADD COLUMN IF NOT EXISTS previous_spec JSONB;

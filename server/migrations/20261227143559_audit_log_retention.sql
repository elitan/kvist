-- For the filters of the audit log, newest first. Without these, `system.auditLogs` read the whole
-- table to count the entries that match. Deleting old entries uses `idx_audit_logs_created`.
CREATE INDEX idx_audit_logs_project_created ON audit_logs(project_id, created_at DESC, id DESC);
CREATE INDEX idx_audit_logs_action_created ON audit_logs(action, created_at DESC, id DESC);
CREATE INDEX idx_audit_logs_project_action_created ON audit_logs(project_id, action, created_at DESC, id DESC);

-- A flight recorder for chaos runs. It remembers every lease that was ever handed out, no matter what the server thinks of
-- it. It is installed by the harness and is not part of the schema of Estafet.
CREATE TABLE leases (
    token       uuid        PRIMARY KEY,
    task_id     uuid        NOT NULL,
    run_id      uuid        NOT NULL,
    kind        text        NOT NULL,
    activity_id bigint,
    attempt     integer     NOT NULL,
    worker_id   text        NOT NULL,
    leased_at   timestamptz NOT NULL,
    expires_at  timestamptz NOT NULL,
    -- It ended without a report from its worker.
    taken_back  boolean     NOT NULL DEFAULT false,
    -- The order in which the leases of a task were handed out.
    number      bigint      GENERATED ALWAYS AS IDENTITY
);
CREATE INDEX leases_by_task ON leases (task_id, number);

CREATE FUNCTION record_lease() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.lease_token IS NOT NULL THEN
        INSERT INTO leases (token, task_id, run_id, kind, activity_id, attempt, worker_id, leased_at, expires_at)
        VALUES (NEW.lease_token, NEW.id, NEW.run_id, NEW.kind, NEW.activity_id, NEW.attempt, NEW.worker_id,
                NEW.started_at, NEW.lease_expires_at)
        ON CONFLICT (token) DO UPDATE SET expires_at = excluded.expires_at; -- a heartbeat
    ELSIF OLD.lease_token IS NOT NULL AND NEW.previous_lease_token IS DISTINCT FROM OLD.lease_token THEN
        UPDATE leases SET taken_back = true WHERE token = OLD.lease_token;
    END IF;
    RETURN NULL;
END
$$;

CREATE TRIGGER record_lease AFTER UPDATE OF lease_token, lease_expires_at ON tasks
    FOR EACH ROW EXECUTE FUNCTION record_lease();

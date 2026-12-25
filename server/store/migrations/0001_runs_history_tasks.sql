-- A run is one execution of a workflow. Every transaction that changes a run locks its row first.
CREATE TABLE runs (
    id               uuid        PRIMARY KEY,
    workflow_id      text        NOT NULL,
    workflow_type    text        NOT NULL,
    task_queue       text        NOT NULL,
    status           text        NOT NULL CHECK (status IN ('running', 'completed', 'failed', 'cancelled')),
    next_event_id    bigint      NOT NULL CHECK (next_event_id >= 1),
    -- Highest numbers used so far. New activities and timers must continue from here.
    last_activity_id bigint      NOT NULL DEFAULT 0,
    last_timer_id    bigint      NOT NULL DEFAULT 0,
    cancel_requested boolean     NOT NULL DEFAULT false,
    input            json,
    result           json,
    failure          json,
    -- Identifies the StartRun call, so that a retry of that call finds this run.
    start_request_id text        NOT NULL,
    -- W3C traceparent of the call that started the run.
    trace_context    text        NOT NULL DEFAULT '',
    created_at       timestamptz NOT NULL,
    closed_at        timestamptz,
    CHECK ((status = 'running') = (closed_at IS NULL))
) WITH (fillfactor = 80);

CREATE UNIQUE INDEX runs_one_open_run_per_workflow_id ON runs (workflow_id) WHERE status = 'running';
CREATE UNIQUE INDEX runs_start_request ON runs (workflow_id, start_request_id);
CREATE INDEX runs_newest ON runs (created_at DESC, id DESC);
CREATE INDEX runs_by_status ON runs (status, created_at DESC, id DESC);
CREATE INDEX runs_by_type ON runs (workflow_type, created_at DESC, id DESC);

-- The source of truth of a run.
CREATE TABLE history_events (
    run_id      uuid        NOT NULL REFERENCES runs (id),
    event_id    bigint      NOT NULL CHECK (event_id BETWEEN 1 AND 10000),
    type        text        NOT NULL,
    payload     json        NOT NULL,
    -- The lease under which a worker reported this event. Lets the server recognise a repeated report.
    lease_token uuid,
    created_at  timestamptz NOT NULL,
    PRIMARY KEY (run_id, event_id)
);

CREATE FUNCTION reject_history_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'history_events is append-only';
END
$$;

CREATE TRIGGER history_events_append_only
    BEFORE UPDATE OR DELETE ON history_events
    FOR EACH ROW EXECUTE FUNCTION reject_history_change();

-- Open work only. A task is deleted in the transaction that records its outcome.
CREATE TABLE tasks (
    id                   uuid        PRIMARY KEY,
    run_id               uuid        NOT NULL REFERENCES runs (id),
    kind                 text        NOT NULL CHECK (kind IN ('workflow', 'activity')),
    task_queue           text        NOT NULL,
    available_at         timestamptz NOT NULL,
    attempt              integer     NOT NULL DEFAULT 1 CHECK (attempt >= 1),
    created_at           timestamptz NOT NULL,
    last_failure         json,

    -- The lease. All of these are null while nobody holds the task.
    worker_id            text,
    lease_token          uuid,
    lease_expires_at     timestamptz,
    started_at           timestamptz,
    -- How long a new lease lasts.
    lease_ms             bigint      NOT NULL CHECK (lease_ms > 0),
    -- The lease of the last reported failure. Lets the server recognise a repeated report.
    previous_lease_token uuid,

    -- Activities only.
    activity_id          bigint,
    activity_type        text,
    scheduled_event_id   bigint,
    input                json,
    start_to_close_ms    bigint,
    schedule_to_start_ms bigint,
    heartbeat_ms         bigint,
    retry                json,
    start_deadline       timestamptz,
    shielded             boolean     NOT NULL DEFAULT false,
    cancel_requested     boolean     NOT NULL DEFAULT false,
    heartbeat_details    json,

    CHECK ((lease_token IS NULL) = (lease_expires_at IS NULL)),
    CHECK ((lease_token IS NULL) = (started_at IS NULL)),
    CHECK ((kind = 'activity') = (activity_id IS NOT NULL))
) WITH (fillfactor = 70);

CREATE UNIQUE INDEX tasks_one_workflow_task_per_run ON tasks (run_id) WHERE kind = 'workflow';
CREATE UNIQUE INDEX tasks_one_row_per_activity ON tasks (run_id, activity_id) WHERE kind = 'activity';
CREATE INDEX tasks_ready ON tasks (kind, task_queue, available_at) WHERE lease_token IS NULL;
CREATE INDEX tasks_leased ON tasks (lease_expires_at) WHERE lease_token IS NOT NULL;
CREATE INDEX tasks_start_deadline ON tasks (start_deadline) WHERE lease_token IS NULL AND start_deadline IS NOT NULL;

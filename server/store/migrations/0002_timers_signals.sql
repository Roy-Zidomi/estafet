CREATE TABLE timers (
    run_id           uuid        NOT NULL REFERENCES runs (id),
    timer_id         bigint      NOT NULL,
    fire_at          timestamptz NOT NULL,
    status           text        NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'fired', 'cancelled')),
    started_event_id bigint      NOT NULL,
    PRIMARY KEY (run_id, timer_id)
);

CREATE INDEX timers_due ON timers (fire_at) WHERE status = 'pending';

-- Ids of the signals that are already in the history. A repeated signal is recognised here.
CREATE TABLE signals (
    run_id    uuid   NOT NULL REFERENCES runs (id),
    signal_id text   NOT NULL,
    event_id  bigint NOT NULL,
    PRIMARY KEY (run_id, signal_id)
);

ALTER TABLE runs ADD COLUMN cancel_reason text NOT NULL DEFAULT '';

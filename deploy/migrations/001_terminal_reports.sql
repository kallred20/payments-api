CREATE TABLE terminal_reports (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    report_id UUID NOT NULL UNIQUE,
    terminal_id TEXT NOT NULL,
    report_name TEXT NOT NULL CHECK (
        report_name IN ('batch_history', 'batch_totals', 'settlement_failure')
    ),
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    payload JSONB NOT NULL
);

CREATE INDEX terminal_reports_terminal_received_idx
    ON terminal_reports (terminal_id, received_at DESC);

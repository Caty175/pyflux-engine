from alembic import op

SCHEMA = """
CREATE TABLE IF NOT EXISTS workflows (
 id uuid PRIMARY KEY, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS tasks (
 id uuid PRIMARY KEY, name text NOT NULL, args jsonb NOT NULL, kwargs jsonb NOT NULL,
 priority integer NOT NULL, max_retries integer NOT NULL, status text NOT NULL,
 workflow_id uuid REFERENCES workflows, step text, created_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(workflow_id, step)
);
CREATE TABLE IF NOT EXISTS task_dependencies (
 task_id uuid REFERENCES tasks, parent_id uuid REFERENCES tasks,
 PRIMARY KEY(task_id,parent_id)
);
CREATE TABLE IF NOT EXISTS workers (
 name text PRIMARY KEY, pid integer NOT NULL, heartbeat timestamptz NOT NULL
);
CREATE TABLE IF NOT EXISTS outbox_events (
 id uuid PRIMARY KEY, task_id uuid NOT NULL REFERENCES tasks, attempt integer NOT NULL,
 due timestamptz NOT NULL, published_at timestamptz, closed boolean NOT NULL DEFAULT false
);
CREATE INDEX IF NOT EXISTS outbox_due ON outbox_events(due)
 WHERE published_at IS NULL AND NOT closed;
CREATE TABLE IF NOT EXISTS task_attempts (
 token text PRIMARY KEY, task_id uuid NOT NULL REFERENCES tasks,
 worker text NOT NULL, attempt integer NOT NULL, status text NOT NULL,
 started_at timestamptz DEFAULT now(), finished_at timestamptz, error text
);
CREATE INDEX IF NOT EXISTS attempts_by_task ON task_attempts(task_id);
CREATE TABLE IF NOT EXISTS task_results (
 task_id uuid PRIMARY KEY REFERENCES tasks, result jsonb, error text,
 finished_at timestamptz DEFAULT now()
);
"""


revision = "0001"
down_revision = None


def upgrade() -> None:
    # Existing pre-Alembic installations already have these tables and indexes.
    for statement in SCHEMA.split(";"):
        if statement.strip():
            op.execute(statement)


def downgrade() -> None:
    raise RuntimeError(
        "The baseline may contain pre-existing data. Restore a backup instead."
    )

"""Create the initial PostgreSQL schema."""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade():
    op.execute(
        """CREATE TABLE connections (
            id UUID NOT NULL,
            name TEXT NOT NULL,
            type TEXT NOT NULL,
            config JSONB NOT NULL,
            secrets BYTEA NOT NULL,
            created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
            updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
            PRIMARY KEY (id),
            UNIQUE (name)
        )
        """
    )
    op.execute(
        """CREATE TABLE flows (
            id UUID NOT NULL,
            name TEXT NOT NULL,
            description TEXT,
            draft JSONB NOT NULL,
            active_version_id UUID,
            enabled BOOLEAN DEFAULT true NOT NULL,
            created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
            updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
            PRIMARY KEY (id)
        )
        """
    )
    op.execute(
        """CREATE TABLE entity_links (
            id UUID NOT NULL,
            source_connection TEXT NOT NULL,
            source_entity_type TEXT NOT NULL,
            source_entity_id TEXT NOT NULL,
            target_connection TEXT NOT NULL,
            target_entity_type TEXT NOT NULL,
            target_entity_id TEXT NOT NULL,
            updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
            PRIMARY KEY (id),
            UNIQUE (source_connection, source_entity_type, source_entity_id, target_connection, target_entity_type)
        )
        """
    )
    op.execute(
        """CREATE TABLE flow_versions (
            id UUID NOT NULL,
            flow_id UUID NOT NULL,
            version INTEGER NOT NULL,
            definition JSONB NOT NULL,
            plan JSONB NOT NULL,
            checksum TEXT NOT NULL,
            created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
            PRIMARY KEY (id),
            UNIQUE (flow_id, version),
            CONSTRAINT fk_flow_id_flows FOREIGN KEY(flow_id) REFERENCES flows (id) ON DELETE CASCADE
        )
        """
    )
    op.execute(
        """CREATE TABLE trigger_bindings (
            id UUID NOT NULL,
            flow_id UUID NOT NULL,
            flow_version_id UUID NOT NULL,
            node_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            webhook_token TEXT,
            schedule JSONB,
            cursor JSONB,
            next_run_at TIMESTAMP WITH TIME ZONE,
            locked_until TIMESTAMP WITH TIME ZONE,
            lease_token UUID,
            enabled BOOLEAN NOT NULL,
            PRIMARY KEY (id),
            UNIQUE (flow_version_id, node_id),
            CONSTRAINT fk_flow_id_flows FOREIGN KEY(flow_id) REFERENCES flows (id) ON DELETE CASCADE,
            CONSTRAINT fk_flow_version_id_flow_versions FOREIGN KEY(flow_version_id) REFERENCES flow_versions (id),
            UNIQUE (webhook_token)
        )
        """
    )
    op.execute(
        """CREATE INDEX ix_bindings_due ON trigger_bindings (next_run_at) WHERE enabled
        """
    )
    op.execute(
        """CREATE TABLE inbox_messages (
            id UUID NOT NULL,
            flow_id UUID NOT NULL,
            binding_id UUID NOT NULL,
            dedup_key TEXT NOT NULL,
            received_via TEXT NOT NULL,
            status TEXT NOT NULL,
            payload JSONB NOT NULL,
            received_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
            run_id UUID,
            PRIMARY KEY (id),
            UNIQUE (flow_id, dedup_key),
            CONSTRAINT fk_flow_id_flows FOREIGN KEY(flow_id) REFERENCES flows (id) ON DELETE CASCADE,
            CONSTRAINT fk_binding_id_trigger_bindings FOREIGN KEY(binding_id) REFERENCES trigger_bindings (id)
        )
        """
    )
    op.execute(
        """CREATE TABLE runs (
            id UUID NOT NULL,
            flow_id UUID NOT NULL,
            flow_version_id UUID NOT NULL,
            inbox_id UUID,
            trigger_node_id TEXT NOT NULL,
            status TEXT NOT NULL,
            correlation_id UUID NOT NULL,
            started_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
            finished_at TIMESTAMP WITH TIME ZONE,
            error JSONB,
            PRIMARY KEY (id),
            CONSTRAINT fk_flow_id_flows FOREIGN KEY(flow_id) REFERENCES flows (id) ON DELETE CASCADE,
            CONSTRAINT fk_flow_version_id_flow_versions FOREIGN KEY(flow_version_id) REFERENCES flow_versions (id),
            CONSTRAINT fk_inbox_id_inbox_messages FOREIGN KEY(inbox_id) REFERENCES inbox_messages (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """CREATE INDEX ix_runs_started ON runs (started_at)
        """
    )
    op.execute(
        """CREATE TABLE step_runs (
            id UUID NOT NULL,
            run_id UUID NOT NULL,
            node_id TEXT NOT NULL,
            status TEXT NOT NULL,
            attempt INTEGER DEFAULT '0' NOT NULL,
            output_port TEXT,
            input JSONB,
            output JSONB,
            error JSONB,
            started_at TIMESTAMP WITH TIME ZONE,
            finished_at TIMESTAMP WITH TIME ZONE,
            PRIMARY KEY (id),
            UNIQUE (run_id, node_id),
            CONSTRAINT fk_run_id_runs FOREIGN KEY(run_id) REFERENCES runs (id) ON DELETE CASCADE
        )
        """
    )
    op.execute(
        """CREATE TABLE sync_writes (
            id UUID NOT NULL,
            connection TEXT NOT NULL,
            entity_type TEXT NOT NULL,
            entity_id TEXT NOT NULL,
            fields_hash VARCHAR(64) NOT NULL,
            fields JSONB NOT NULL,
            run_id UUID,
            written_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
            PRIMARY KEY (id),
            CONSTRAINT fk_run_id_runs FOREIGN KEY(run_id) REFERENCES runs (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """CREATE INDEX ix_sync_writes_lookup ON sync_writes (connection, entity_type, entity_id, written_at DESC)
        """
    )
    op.execute(
        """CREATE TABLE tasks (
            id BIGINT GENERATED BY DEFAULT AS IDENTITY,
            step_run_id UUID NOT NULL,
            status TEXT DEFAULT 'ready' NOT NULL,
            run_at TIMESTAMP WITH TIME ZONE NOT NULL,
            locked_until TIMESTAMP WITH TIME ZONE,
            locked_by TEXT,
            lease_token UUID,
            priority INTEGER DEFAULT '0' NOT NULL,
            concurrency_key TEXT,
            created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
            PRIMARY KEY (id),
            UNIQUE (step_run_id),
            CONSTRAINT fk_step_run_id_step_runs FOREIGN KEY(step_run_id) REFERENCES step_runs (id) ON DELETE CASCADE
        )
        """
    )
    op.execute(
        """CREATE INDEX ix_tasks_ready ON tasks (priority, run_at) WHERE status = 'ready'
        """
    )
    op.execute(
        """CREATE INDEX ix_tasks_lease ON tasks (locked_until) WHERE status = 'running'
        """
    )
    op.execute(
        """ALTER TABLE flows ADD CONSTRAINT fk_active_version_id_flow_versions FOREIGN KEY(active_version_id) REFERENCES flow_versions (id) ON DELETE SET NULL
        """
    )
    op.execute(
        """ALTER TABLE inbox_messages ADD CONSTRAINT fk_run_id_runs FOREIGN KEY(run_id) REFERENCES runs (id) ON DELETE SET NULL
        """
    )


def downgrade():
    op.execute(
        """ALTER TABLE flows DROP CONSTRAINT fk_active_version_id_flow_versions
        """
    )
    op.execute(
        """ALTER TABLE inbox_messages DROP CONSTRAINT fk_run_id_runs
        """
    )
    op.execute(
        """DROP TABLE tasks
        """
    )
    op.execute(
        """DROP TABLE sync_writes
        """
    )
    op.execute(
        """DROP TABLE step_runs
        """
    )
    op.execute(
        """DROP TABLE runs
        """
    )
    op.execute(
        """DROP TABLE inbox_messages
        """
    )
    op.execute(
        """DROP TABLE trigger_bindings
        """
    )
    op.execute(
        """DROP TABLE flow_versions
        """
    )
    op.execute(
        """DROP TABLE entity_links
        """
    )
    op.execute(
        """DROP TABLE flows
        """
    )
    op.execute(
        """DROP TABLE connections
        """
    )

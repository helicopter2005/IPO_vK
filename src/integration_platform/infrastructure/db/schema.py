import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB, UUID

metadata = sa.MetaData()


def pk():
    return sa.Column("id", UUID(as_uuid=True), primary_key=True)


def fk(name, target, *, cascade=False, nullable=False, deferred=False):
    return sa.Column(
        name, UUID(as_uuid=True),
        sa.ForeignKey(target, name=f"fk_{name}_{target.split('.')[0]}",
                      ondelete="CASCADE" if cascade else "SET NULL" if nullable else None,
                      use_alter=deferred),
        nullable=nullable,
    )


def time(name, *, default=False, nullable=False):
    return sa.Column(name, sa.DateTime(timezone=True), nullable=nullable,
                     server_default=sa.func.now() if default else None)


def jsonb(name, *, nullable=False):
    return sa.Column(name, JSONB(none_as_null=True), nullable=nullable)


connections = sa.Table(
    "connections", metadata, pk(),
    sa.Column("name", sa.Text, unique=True, nullable=False),
    sa.Column("type", sa.Text, nullable=False),
    jsonb("config"), sa.Column("secrets", sa.LargeBinary, nullable=False),
    time("created_at", default=True), time("updated_at", default=True),
)
flows = sa.Table(
    "flows", metadata, pk(), sa.Column("name", sa.Text, nullable=False),
    sa.Column("description", sa.Text), jsonb("draft"),
    fk("active_version_id", "flow_versions.id", nullable=True, deferred=True),
    sa.Column("enabled", sa.Boolean, nullable=False, server_default=sa.true()),
    time("created_at", default=True), time("updated_at", default=True),
)
versions = sa.Table(
    "flow_versions", metadata, pk(), fk("flow_id", "flows.id", cascade=True),
    sa.Column("version", sa.Integer, nullable=False), jsonb("definition"), jsonb("plan"),
    sa.Column("checksum", sa.Text, nullable=False), time("created_at", default=True),
    sa.UniqueConstraint("flow_id", "version"),
)
bindings = sa.Table(
    "trigger_bindings", metadata, pk(), fk("flow_id", "flows.id", cascade=True),
    fk("flow_version_id", "flow_versions.id"),
    sa.Column("node_id", sa.Text, nullable=False), sa.Column("kind", sa.Text, nullable=False),
    sa.Column("webhook_token", sa.Text, unique=True), jsonb("schedule", nullable=True),
    jsonb("cursor", nullable=True), time("next_run_at", nullable=True),
    time("locked_until", nullable=True),
    sa.Column("lease_token", UUID(as_uuid=True)),
    sa.Column("enabled", sa.Boolean, nullable=False),
    sa.UniqueConstraint("flow_version_id", "node_id"),
)
sa.Index("ix_bindings_due", bindings.c.next_run_at, postgresql_where=bindings.c.enabled)
inbox = sa.Table(
    "inbox_messages", metadata, pk(), fk("flow_id", "flows.id", cascade=True),
    fk("binding_id", "trigger_bindings.id"), sa.Column("dedup_key", sa.Text, nullable=False),
    sa.Column("received_via", sa.Text, nullable=False), sa.Column("status", sa.Text, nullable=False),
    jsonb("payload"), time("received_at", default=True),
    fk("run_id", "runs.id", nullable=True, deferred=True),
    sa.UniqueConstraint("flow_id", "dedup_key"),
)
runs = sa.Table(
    "runs", metadata, pk(), fk("flow_id", "flows.id", cascade=True),
    fk("flow_version_id", "flow_versions.id"), fk("inbox_id", "inbox_messages.id", nullable=True),
    sa.Column("trigger_node_id", sa.Text, nullable=False), sa.Column("status", sa.Text, nullable=False),
    sa.Column("correlation_id", UUID(as_uuid=True), nullable=False),
    time("started_at", default=True), time("finished_at", nullable=True),
    jsonb("error", nullable=True),
)
sa.Index("ix_runs_started", runs.c.started_at)
steps = sa.Table(
    "step_runs", metadata, pk(), fk("run_id", "runs.id", cascade=True),
    sa.Column("node_id", sa.Text, nullable=False), sa.Column("status", sa.Text, nullable=False),
    sa.Column("attempt", sa.Integer, nullable=False, server_default="0"),
    sa.Column("output_port", sa.Text), jsonb("input", nullable=True),
    jsonb("output", nullable=True), jsonb("error", nullable=True),
    time("started_at", nullable=True), time("finished_at", nullable=True),
    sa.UniqueConstraint("run_id", "node_id"),
)
tasks = sa.Table(
    "tasks", metadata,
    sa.Column("id", sa.BigInteger, sa.Identity(), primary_key=True),
    fk("step_run_id", "step_runs.id", cascade=True),
    sa.Column("status", sa.Text, nullable=False, server_default="ready"),
    time("run_at"), time("locked_until", nullable=True),
    sa.Column("locked_by", sa.Text), sa.Column("lease_token", UUID(as_uuid=True)),
    sa.Column("priority", sa.Integer, nullable=False, server_default="0"),
    sa.Column("concurrency_key", sa.Text), time("created_at", default=True),
    sa.UniqueConstraint("step_run_id"),
)
sa.Index("ix_tasks_ready", tasks.c.priority, tasks.c.run_at,
         postgresql_where=tasks.c.status == "ready")
sa.Index("ix_tasks_lease", tasks.c.locked_until, postgresql_where=tasks.c.status == "running")
links = sa.Table(
    "entity_links", metadata, pk(),
    *(sa.Column(name, sa.Text, nullable=False) for name in (
        "source_connection", "source_entity_type", "source_entity_id", "target_connection",
        "target_entity_type", "target_entity_id",
    )),
    time("updated_at", default=True),
    sa.UniqueConstraint("source_connection", "source_entity_type", "source_entity_id",
                        "target_connection", "target_entity_type"),
)
writes = sa.Table(
    "sync_writes", metadata, pk(), sa.Column("connection", sa.Text, nullable=False),
    sa.Column("entity_type", sa.Text, nullable=False), sa.Column("entity_id", sa.Text, nullable=False),
    sa.Column("fields_hash", sa.String(64), nullable=False), jsonb("fields"),
    fk("run_id", "runs.id", nullable=True), time("written_at", default=True),
)
sa.Index("ix_sync_writes_lookup", writes.c.connection, writes.c.entity_type, writes.c.entity_id,
         writes.c.written_at.desc())

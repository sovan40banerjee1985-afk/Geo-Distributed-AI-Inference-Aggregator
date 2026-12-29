"""Initial endpoint registry, partitioned audit log, and health history."""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "0001_initial_database"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "endpoints",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("model_id", sa.String(255), nullable=False),
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column("region_code", sa.String(32), nullable=False),
        sa.Column("region_lat", sa.Numeric(9, 6), nullable=False),
        sa.Column("region_lon", sa.Numeric(9, 6), nullable=False),
        sa.Column("input_cost_per_1k", sa.Numeric(12, 6), nullable=False),
        sa.Column("output_cost_per_1k", sa.Numeric(12, 6), nullable=False),
        sa.Column("max_batch_tokens", sa.Integer(), nullable=False),
        sa.Column("current_health_status", sa.String(32), server_default="unknown", nullable=False),
        sa.Column("circuit_state", sa.String(32), server_default="closed", nullable=False),
        sa.Column("last_heartbeat_at", sa.DateTime(timezone=True)),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("input_cost_per_1k >= 0", name="ck_endpoints_input_cost_nonnegative"),
        sa.CheckConstraint("output_cost_per_1k >= 0", name="ck_endpoints_output_cost_nonnegative"),
        sa.CheckConstraint("max_batch_tokens >= 0", name="ck_endpoints_max_batch_tokens_nonnegative"),
        sa.UniqueConstraint("model_id", "url", "region_code", name="uq_endpoints_model_url_region"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_endpoints_model_id", "endpoints", ["model_id"])
    op.create_index("ix_endpoints_region_code", "endpoints", ["region_code"])
    op.create_index("ix_endpoints_model_region", "endpoints", ["model_id", "region_code"])

    # PostgreSQL requires every unique key on a partitioned table to include the partition key.
    op.execute("""
        CREATE TABLE inference_audit_logs (
            id uuid NOT NULL,
            request_id varchar(255) NOT NULL,
            endpoint_id uuid REFERENCES endpoints(id) ON DELETE SET NULL,
            user_id varchar(255) NOT NULL,
            model_id varchar(255) NOT NULL,
            region_code varchar(32) NOT NULL,
            status varchar(16) NOT NULL CHECK (status IN ('ok', 'fallback', 'throttled', 'error')),
            cache_hit boolean NOT NULL DEFAULT false,
            ttft_ms integer CHECK (ttft_ms IS NULL OR ttft_ms >= 0),
            total_latency_ms integer NOT NULL CHECK (total_latency_ms >= 0),
            batch_wait_ms integer NOT NULL DEFAULT 0 CHECK (batch_wait_ms >= 0),
            input_tokens integer NOT NULL CHECK (input_tokens >= 0),
            output_tokens integer NOT NULL CHECK (output_tokens >= 0),
            input_token_cost numeric(12, 6) NOT NULL CHECK (input_token_cost >= 0),
            output_token_cost numeric(12, 6) NOT NULL CHECK (output_token_cost >= 0),
            total_cost numeric(12, 6) NOT NULL CHECK (total_cost >= 0),
            error_code varchar(128),
            created_at timestamptz NOT NULL,
            CONSTRAINT pk_inference_audit_logs PRIMARY KEY (id, created_at),
            CONSTRAINT uq_inference_audit_request_created UNIQUE (request_id, created_at)
        ) PARTITION BY RANGE (created_at)
    """)
    op.execute("""
        CREATE TABLE inference_audit_logs_default PARTITION OF inference_audit_logs DEFAULT
    """)
    op.execute("""
        DO $$
        DECLARE
            month_start timestamptz := date_trunc('month', now());
            month_end timestamptz := month_start + interval '1 month';
            partition_name text := 'inference_audit_logs_' || to_char(month_start, 'YYYY_MM');
        BEGIN
            EXECUTE format(
                'CREATE TABLE %I PARTITION OF inference_audit_logs FOR VALUES FROM (%L) TO (%L)',
                partition_name, month_start, month_end
            );
        END $$
    """)
    op.execute("CREATE INDEX ix_inference_audit_user_created ON inference_audit_logs (user_id, created_at DESC)")
    op.execute("CREATE INDEX ix_inference_audit_model_created ON inference_audit_logs (model_id, created_at DESC)")
    op.execute("CREATE INDEX ix_inference_audit_endpoint_created ON inference_audit_logs (endpoint_id, created_at DESC)")

    op.create_table(
        "endpoint_health_events",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("endpoint_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("from_state", sa.String(32)),
        sa.Column("to_state", sa.String(32), nullable=False),
        sa.Column("reason", sa.Text()),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("from_state IS NULL OR length(from_state) > 0", name="ck_health_event_from_state_nonempty"),
        sa.CheckConstraint("length(to_state) > 0", name="ck_health_event_to_state_nonempty"),
        sa.ForeignKeyConstraint(["endpoint_id"], ["endpoints.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_endpoint_health_events_endpoint_created", "endpoint_health_events", ["endpoint_id", sa.text("created_at DESC")])


def downgrade() -> None:
    op.drop_index("ix_endpoint_health_events_endpoint_created", table_name="endpoint_health_events")
    op.drop_table("endpoint_health_events")
    op.execute("DROP TABLE inference_audit_logs CASCADE")
    op.drop_index("ix_endpoints_model_region", table_name="endpoints")
    op.drop_index("ix_endpoints_region_code", table_name="endpoints")
    op.drop_index("ix_endpoints_model_id", table_name="endpoints")
    op.drop_table("endpoints")

"""devices and push (Phase 7B)

devices: one row per logged-in app installation and its FCM token (the four
rules in app/models/device.py). notifications gains the push outbox columns
(push_state, push_attempts, push_next_at, pushed_at, push_note): the firing
statement inserts PENDING, the worker moves it on. refresh_tokens gains
installation_id, so logging out stops that phone's pushes.

Notifications made before this phase are marked SKIPPED: nobody should get
a push for a price alert that fired hours ago.

Revision ID: fdc525bafb81
Revises: c12fff3f31df
Create Date: 2026-12-16 14:27:08.154363

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'fdc525bafb81'
down_revision: Union[str, Sequence[str], None] = 'c12fff3f31df'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table('devices',
    sa.Column('installation_id', sa.Uuid(), nullable=False),
    sa.Column('user_id', sa.Uuid(), nullable=False),
    sa.Column('platform', sa.String(length=8), nullable=False),
    sa.Column('push_token', sa.String(length=512), nullable=True),
    sa.Column('app_version', sa.String(length=32), nullable=True),
    sa.Column('os_version', sa.String(length=32), nullable=True),
    sa.Column('locale', sa.String(length=35), nullable=True),
    sa.Column('time_zone', sa.String(length=64), nullable=True),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('updated_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('last_seen_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("platform IN ('ANDROID', 'IOS')", name=op.f('ck_devices_platform_known')),
    sa.ForeignKeyConstraint(['user_id'], ['users.id'], name=op.f('fk_devices_user_id_users'), ondelete='CASCADE'),
    sa.PrimaryKeyConstraint('installation_id', name=op.f('pk_devices')),
    sa.UniqueConstraint('push_token', name=op.f('uq_devices_push_token'))
    )
    op.create_index(op.f('ix_devices_last_seen_at'), 'devices', ['last_seen_at'], unique=False)
    op.create_index(op.f('ix_devices_user_id'), 'devices', ['user_id'], unique=False)
    op.add_column('notifications', sa.Column('push_state', sa.String(length=16), server_default='PENDING', nullable=False))
    op.add_column('notifications', sa.Column('push_attempts', sa.Integer(), server_default='0', nullable=False))
    op.add_column('notifications', sa.Column('push_next_at', sa.DateTime(timezone=True), nullable=True))
    op.add_column('notifications', sa.Column('pushed_at', sa.DateTime(timezone=True), nullable=True))
    op.add_column('notifications', sa.Column('push_note', sa.String(length=200), nullable=True))
    op.create_check_constraint(
        op.f('ck_notifications_push_state_known'), 'notifications',
        "push_state IN ('PENDING', 'SENDING', 'SENT', 'SKIPPED', 'FAILED', 'EXPIRED')",
    )
    # Autogenerate can't know this one: the rows already there are history.
    op.execute("UPDATE notifications SET push_state = 'SKIPPED', pushed_at = created_at, push_note = 'made before push'")
    op.create_index('ix_notifications_push_due', 'notifications', ['push_next_at'], unique=False, postgresql_where=sa.text("push_state IN ('PENDING', 'SENDING')"))
    op.add_column('refresh_tokens', sa.Column('installation_id', sa.Uuid(), nullable=True))
    op.create_index(op.f('ix_refresh_tokens_installation_id'), 'refresh_tokens', ['installation_id'], unique=False)


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index(op.f('ix_refresh_tokens_installation_id'), table_name='refresh_tokens')
    op.drop_column('refresh_tokens', 'installation_id')
    op.drop_index('ix_notifications_push_due', table_name='notifications', postgresql_where=sa.text("push_state IN ('PENDING', 'SENDING')"))
    op.drop_constraint(op.f('ck_notifications_push_state_known'), 'notifications', type_='check')
    op.drop_column('notifications', 'push_note')
    op.drop_column('notifications', 'pushed_at')
    op.drop_column('notifications', 'push_next_at')
    op.drop_column('notifications', 'push_attempts')
    op.drop_column('notifications', 'push_state')
    op.drop_index(op.f('ix_devices_user_id'), table_name='devices')
    op.drop_index(op.f('ix_devices_last_seen_at'), table_name='devices')
    op.drop_table('devices')

#!/usr/bin/env bash
# 主库首次初始化：创建物理复制账号、永久复制槽、样例表，并放开演示网段的认证规则。
# 仅在 PGDATA 为空（首次启动）时由官方镜像的 /docker-entrypoint-initdb.d 机制执行。
set -euo pipefail

PSQL=(psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER:-app}" --dbname "${POSTGRES_DB:-deployment}")

"${PSQL[@]}" <<SQL
DO \$\$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '${REPLICATOR_USER:-replicator}') THEN
    CREATE ROLE ${REPLICATOR_USER:-replicator} WITH REPLICATION LOGIN PASSWORD '${REPLICATOR_PASSWORD:-repl-pass}';
  END IF;
END
\$\$;

-- 永久物理复制槽：备库短暂停机时主库保留 WAL，重启后可继续流式复制。
SELECT pg_create_physical_replication_slot('replica_slot', true)
WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = 'replica_slot');

CREATE TABLE IF NOT EXISTS deployment_logs (
    id         BIGSERIAL PRIMARY KEY,
    service    VARCHAR(64)  NOT NULL,
    level      VARCHAR(16)  NOT NULL,
    message    TEXT         NOT NULL,
    created_at TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_deployment_logs_created_at ON deployment_logs (created_at);
SQL

# 演示环境放宽 pg_hba：允许容器网络内用密码访问主库与复制连接。
# 生产环境应收紧为具体网段 + scram，并使用密钥管理密码。
HBA="${PGDATA:-/var/lib/postgresql/data}/pg_hba.conf"
if [ -f "$HBA" ] && ! grep -q 'dle-demo-allow' "$HBA"; then
  cat >> "$HBA" <<'EOF'
# dle-demo-allow
host    all             all             0.0.0.0/0               scram-sha-256
host    replication     all             0.0.0.0/0               scram-sha-256
EOF
fi

echo "[primary-init] replication role/slot and deployment_logs table ready"

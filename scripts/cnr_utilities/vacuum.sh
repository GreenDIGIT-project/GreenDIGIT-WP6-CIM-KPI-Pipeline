# cd /home/ubuntu/GreenDIGIT-WP6-CIM-KPI-Pipeline
set -a; source .env; set +a
export PGPASSWORD="$CNR_POSTEGRESQL_PASSWORD"

psql -h "$CNR_HOST" -p 5432 -U "$CNR_USER" -d "$CNR_GD_DB" \
  -v ON_ERROR_STOP=1 <<'SQL'
ALTER TABLE monitoring.fact_site_event SET (
  autovacuum_vacuum_scale_factor = 0.02,
  autovacuum_vacuum_threshold = 100000,
  autovacuum_analyze_scale_factor = 0.02,
  autovacuum_analyze_threshold = 100000
);
SQL

psql -h "$CNR_HOST" -p 5432 -U "$CNR_USER" -d "$CNR_GD_DB" \
  -v ON_ERROR_STOP=1 \
  -c 'VACUUM (ANALYZE) monitoring.fact_site_event;'
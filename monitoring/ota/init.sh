#!/bin/sh
set -eu
# This role owns the Artifactory database only. Run on new and existing local volumes.
psql -X -v ON_ERROR_STOP=1 --set=role_password="$JF_DB_PASSWORD" <<'SQL'
SELECT format('CREATE ROLE artifactory LOGIN PASSWORD %L', :'role_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname='artifactory') \gexec
SELECT format('CREATE DATABASE artifactory OWNER artifactory')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname='artifactory') \gexec
SQL
PGUSER=artifactory PGDATABASE=artifactory PGPASSWORD="$JF_DB_PASSWORD" psql -X -v ON_ERROR_STOP=1 -c 'SELECT 1' >/dev/null
if [ ! -f /var/opt/jfrog/artifactory/etc/security/master.key ]; then
  dir=/var/opt/jfrog/artifactory/etc/access
  mkdir -p "$dir"
  umask 077
  printf 'admin@*=%s\n' "$JF_ADMIN_PASSWORD" > "$dir/bootstrap.creds"
  chmod 600 "$dir/bootstrap.creds"
  chown -R 1030:1030 /var/opt/jfrog/artifactory
fi

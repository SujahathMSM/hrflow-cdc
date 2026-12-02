#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

if [[ ! -f .env ]]; then
  printf 'Create .env using the Phase 1 setup first.\n' >&2
  exit 1
fi

password=$(sed -n 's/^DEBEZIUM_MYSQL_PASSWORD=//p' .env)
if [[ -z "$password" ]]; then
  password=$(openssl rand -hex 24)
  if grep -q '^DEBEZIUM_MYSQL_PASSWORD=$' .env; then
    sed -i "s/^DEBEZIUM_MYSQL_PASSWORD=$/DEBEZIUM_MYSQL_PASSWORD=$password/" .env
  else
    printf '\nDEBEZIUM_MYSQL_PASSWORD=%s\n' "$password" >> .env
  fi
fi

if [[ ! "$password" =~ ^[[:xdigit:]]{48}$ ]]; then
  printf 'Set one DEBEZIUM_MYSQL_PASSWORD value in .env using openssl rand -hex 24.\n' >&2
  exit 1
fi

export DEBEZIUM_MYSQL_PASSWORD="$password"
docker compose config --quiet
docker compose up -d --wait mysql connect kafka-ui

docker compose exec -T -e DEBEZIUM_MYSQL_PASSWORD mysql sh -s <<'SH'
set -eu
MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql --user=root <<SQL
CREATE USER IF NOT EXISTS 'hr_cdc'@'%' IDENTIFIED BY '${DEBEZIUM_MYSQL_PASSWORD}';
ALTER USER 'hr_cdc'@'%' IDENTIFIED BY '${DEBEZIUM_MYSQL_PASSWORD}';
GRANT SELECT, LOCK TABLES ON hr.* TO 'hr_cdc'@'%';
GRANT RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT
    ON *.* TO 'hr_cdc'@'%';
SQL
SH

connect_url="http://$(docker compose port connect 8083)"
curl --fail-with-body --silent --show-error \
  --request PUT \
  --header 'Content-Type: application/json' \
  --data-binary @infra/debezium/mysql-connector.json \
  "$connect_url/connectors/hrflow-mysql/config"
printf '\n'
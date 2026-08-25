#!/bin/bash
# Tạo nhiều database khi container Postgres khởi tạo lần đầu.
# Đọc biến MULTIPLE_DATABASES (danh sách ngăn cách bởi dấu phẩy).
set -e

if [ -z "${MULTIPLE_DATABASES:-}" ]; then
  echo "MULTIPLE_DATABASES chưa được set, bỏ qua."
  exit 0
fi

for db in $(echo "$MULTIPLE_DATABASES" | tr ',' ' '); do
  echo "  tạo database: $db"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" <<-EOSQL
    SELECT 'CREATE DATABASE $db'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = '$db')\gexec
    GRANT ALL PRIVILEGES ON DATABASE $db TO $POSTGRES_USER;
EOSQL
done

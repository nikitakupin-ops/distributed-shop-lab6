#!/bin/bash
set -Eeuo pipefail

# Переходимо до кореневої папки проєкту
PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
cd "$PROJECT_DIR"

# Завантажуємо налаштування
set -a
source .env
set +a

# Перевіряємо необхідні параметри
: "${DB_HOST:?Не вказано DB_HOST}"
: "${DB_PORT:=3306}"
: "${DB_USER:?Не вказано DB_USER}"
: "${DB_PASSWORD:?Не вказано DB_PASSWORD}"
: "${S3_BUCKET:?Не вказано S3_BUCKET}"

# Перевіряємо наявність програм
command -v mysqldump >/dev/null || { echo "Помилка: mysqldump не встановлено"; exit 1; }
command -v aws >/dev/null || { echo "Помилка: AWS CLI не встановлено"; exit 1; }

# Створюємо тимчасову папку
BACKUP_DIR="$(mktemp -d)"
trap 'rm -rf "$BACKUP_DIR"' EXIT

# Формуємо назву резервної копії
TIMESTAMP="$(date -u +%Y%m%d_%H%M%S)"
BACKUP_FILE="distributed-shop-backup-${TIMESTAMP}.tar.gz"

export MYSQL_PWD="$DB_PASSWORD"

# Створюємо дампи всіх трьох баз даних
for DB in shop warehouse bank; do
    echo "Створення резервної копії бази даних: $DB"
    mysqldump \
        --host="$DB_HOST" \
        --port="$DB_PORT" \
        --user="$DB_USER" \
        --single-transaction \
        --quick \
        --routines \
        --triggers \
        "$DB" | gzip > "$BACKUP_DIR/${DB}.sql.gz"
done

unset MYSQL_PWD

# Архівуємо резервні копії
tar -czf "$BACKUP_DIR/$BACKUP_FILE" -C "$BACKUP_DIR" \
    shop.sql.gz warehouse.sql.gz bank.sql.gz

# Завантажуємо архів до Amazon S3
aws s3 cp "$BACKUP_DIR/$BACKUP_FILE" \
    "s3://${S3_BUCKET}/backups/${BACKUP_FILE}"

echo "Резервне копіювання успішно завершено"
echo "Файл: s3://${S3_BUCKET}/backups/${BACKUP_FILE}"

#!/bin/sh
set -eu

# Skrip Backup WAL Continuous & Off-Site DR Snapshot (Push-Only / Immutable)
# Mendukung: WAL-G / pgBackRest untuk PostgreSQL WAL dan mc mirror untuk MinIO media.

DR_BUCKET="${DR_BUCKET:-s3://cbt-dr-immutable}"
WALG_S3_PREFIX="${WALG_S3_PREFIX:-${DR_BUCKET}/postgres-wal}"
PGDATA_DIR="${PGDATA:-/var/lib/postgresql/data}"
MINIO_SRC_ALIAS="${MINIO_SRC_ALIAS:-cbt-minio}"
MINIO_DR_ALIAS="${MINIO_DR_ALIAS:-dr-vault}"
MINIO_MEDIA_BUCKET="${MINIO_MEDIA_BUCKET:-cbt-media}"

log() {
    printf '[%s] %s\n' "$(date -u +'%Y-%m-%dT%H:%M:%SZ')" "$*"
}

push_wal() {
    wal_path="${1:?Path file WAL wajib diisi (%p)}"
    wal_name="${2:-$(basename "$wal_path")}"
    if command -v wal-g >/dev/null 2>&1; then
        wal-g wal-push "$wal_path"
        log "WAL berhasil didorong via wal-g: $wal_name"
    elif command -v pgbackrest >/dev/null 2>&1; then
        pgbackrest --stanza=cbt archive-push "$wal_path"
        log "WAL berhasil didorong via pgbackrest: $wal_name"
    else
        log "PERINGATAN: wal-g/pgbackrest tidak terpasang; gagal push $wal_name"
        exit 1
    fi
}

base_backup() {
    if command -v wal-g >/dev/null 2>&1; then
        wal-g backup-push "$PGDATA_DIR"
        log "Base backup PostgreSQL selesai dikirim ke $WALG_S3_PREFIX"
    elif command -v pgbackrest >/dev/null 2>&1; then
        pgbackrest --stanza=cbt --type=full backup
        log "Full backup pgBackRest selesai dikirim ke repository DR"
    else
        log "PERINGATAN: wal-g/pgbackrest tidak terpasang"
        exit 1
    fi
}

sync_minio() {
    if ! command -v mc >/dev/null 2>&1; then
        log "PERINGATAN: MinIO Client (mc) tidak terpasang"
        exit 1
    fi
    mc mirror --preserve --watch=false "${MINIO_SRC_ALIAS}/${MINIO_MEDIA_BUCKET}" "${MINIO_DR_ALIAS}/${MINIO_MEDIA_BUCKET}"
    log "Snapshot media MinIO berhasil disinkronkan ke ${MINIO_DR_ALIAS}/${MINIO_MEDIA_BUCKET}"
}

verify_backup() {
    if command -v wal-g >/dev/null 2>&1; then
        wal-g backup-list
    elif command -v pgbackrest >/dev/null 2>&1; then
        pgbackrest --stanza=cbt info
    else
        log "Tidak ada alat verifikasi wal-g/pgbackrest yang terpasang"
        exit 1
    fi
}

case "${1:-}" in
    push-wal)
        shift
        push_wal "$@"
        ;;
    base-backup)
        base_backup
        ;;
    sync-minio)
        sync_minio
        ;;
    verify)
        verify_backup
        ;;
    *)
        echo "Pemakaian: $0 {push-wal <path> <name>|base-backup|sync-minio|verify}"
        exit 2
        ;;
esac

#!/bin/sh
set -eu

psql -Xq -v ON_ERROR_STOP=1 --single-transaction -f /warehouse/002_warehouse.sql

refresh() {
    psql -Xq -v ON_ERROR_STOP=1 -f /warehouse/003_refresh_warehouse.sql
}

case "${1:-once}" in
    once)
        refresh
        ;;
    loop)
        trap 'exit 0' INT TERM
        while :; do
            refresh
            sleep 10 &
            wait "$!"
        done
        ;;
    *)
        printf 'Usage: %s [once|loop]\n' "$0" >&2
        exit 2
        ;;
esac
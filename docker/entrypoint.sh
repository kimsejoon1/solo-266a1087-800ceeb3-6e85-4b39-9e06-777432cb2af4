#!/bin/sh
# Initialize the data directory and ensure a template image exists, then start
# the API. The template is treated as read-only; set AUTO_CREATE_TEMPLATE=true
# only for first-boot/demo use. In production mount your own template image.
set -eu

: "${DIFF_DISK_DATA:=/data}"
: "${DIFF_DISK_TEMPLATE:=$DIFF_DISK_DATA/template.img}"
: "${TEMPLATE_SIZE:=64M}"

mkdir -p "$DIFF_DISK_DATA"

if [ ! -f "$DIFF_DISK_TEMPLATE" ]; then
    if [ "${AUTO_CREATE_TEMPLATE:-false}" = "true" ]; then
        echo "[entrypoint] template not found; creating sparse template of size ${TEMPLATE_SIZE} at ${DIFF_DISK_TEMPLATE}"
        truncate -s "${TEMPLATE_SIZE}" "$DIFF_DISK_TEMPLATE"
    else
        echo "[entrypoint] FATAL: template image not found at ${DIFF_DISK_TEMPLATE}" >&2
        echo "[entrypoint] mount a read-only template there or set AUTO_CREATE_TEMPLATE=true for demos" >&2
        exit 1
    fi
fi

exec uvicorn app.main:app --host 0.0.0.0 --port "${PORT:-8000}"

#!/usr/bin/env python3
"""Writes template/clickhouse-backup.json, the overlay that gives the
ClickHouse service a bucket and points its backups at it.

The image does the rest (clickhouse-wrapper/src/backup.rs): with
`CLICKHOUSE_BACKUP_BUCKET` set it takes a full backup a day and an
incremental an hour.

The slot id is fixed so the file is stable across runs.
"""
import json
import pathlib

IMAGE = "ghcr.io/paulocsanz/clickhouse-ha:26.8"
ICON = "https://devicons.railway.app/i/clickhouse.svg"
MOUNT = "/var/lib/clickhouse"
ROOT = "ClickHouse"
ROOT_ID = "0c1f6a52-6f0e-4f5e-9d53-5a2f0f3c9d01"
BUCKET = "ClickHouse-Backups"


def var(value, **extra):
    return {"defaultValue": value, **extra}


def bucket_ref(name):
    return "${{" + BUCKET + "." + name + "}}"


# What the standalone template already set: kept as the service has it.
kept = {
    "CLICKHOUSE_USER": "default",
    "CLICKHOUSE_PASSWORD": '${{ secret(32, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ") }}',
    "CLICKHOUSE_DB": "railway",
}
# What the overlay adds.
backup = {
    "CLICKHOUSE_BACKUP_BUCKET": bucket_ref("BUCKET"),
    "CLICKHOUSE_BACKUP_KEY": bucket_ref("ACCESS_KEY_ID"),
    "CLICKHOUSE_BACKUP_SECRET": bucket_ref("SECRET_ACCESS_KEY"),
    "CLICKHOUSE_BACKUP_REGION": bucket_ref("REGION"),
    "CLICKHOUSE_BACKUP_ENDPOINT": bucket_ref("ENDPOINT"),
    "CLICKHOUSE_BACKUP_PATH": "/clickhouse",
}

variables = {name: var(value, preserveExisting=True) for name, value in kept.items()}
variables.update({name: var(value) for name, value in backup.items()})

template = {
    "services": {
        ROOT_ID: {
            "icon": ICON,
            "name": ROOT,
            "clusterRole": "root",
            "deploy": {"requiredMountPath": MOUNT},
            "source": {"image": IMAGE, "preserveExisting": True},
            "variables": variables,
            "volumeMounts": {ROOT_ID: {"mountPath": MOUNT}},
        }
    },
    "buckets": {
        "clickhouse-backups": {"name": BUCKET, "parentServiceId": ROOT},
    },
}

path = pathlib.Path(__file__).with_name("clickhouse-backup.json")
path.write_text(json.dumps(template, indent=2) + "\n")
print(f"wrote {path}")

#!/usr/bin/env python3
"""Fail if a host's nightly restic backup hasn't succeeded recently.

The backup script on the host writes an ISO timestamp to <bucket>/status/last_success only when
every source was backed up. This check reads that object and exits 1 if it is missing or older
than --max-age-hours, so the Jenkins job goes red and notifies. Run it once a day, a couple of
hours after the backup window, so the default 12 h catches a single failed night (the backup
runs ~08:15-08:50 America/Toronto; check at ~10:00). It never reads the repository
itself, so it needs no restic and no repository access beyond that one object.
"""
import argparse
import datetime as dt
import sys

import boto3

from backups_cleanups import get_config


def check(age: dt.timedelta, max_age: dt.timedelta) -> bool:
    return age <= max_age  # a negative age (clock skew) counts as fresh


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument('--rclone', required=True, help='rclone-style config file holding the S3 keys')
    p.add_argument('--config', required=True, help='section of the rclone config to use')
    p.add_argument('--bucket', required=True, help='restic bucket, e.g. prod-appserver-podman-1-restic-backups')
    p.add_argument('--key', default='status/last_success', help='marker object (default: %(default)s)')
    p.add_argument('--max-age-hours', type=float, default=12, help='default: %(default)s')
    a = p.parse_args()

    key_id, secret, endpoint = get_config(a.rclone, a.config)
    s3 = boto3.client('s3', aws_access_key_id=key_id, aws_secret_access_key=secret, endpoint_url=endpoint)
    try:
        body = s3.get_object(Bucket=a.bucket, Key=a.key)['Body'].read().decode().strip()
    except s3.exceptions.NoSuchKey:
        print(f'FAIL: s3://{a.bucket}/{a.key} does not exist: no successful backup recorded')
        return 1

    last = dt.datetime.fromisoformat(body)
    age = dt.datetime.now(dt.timezone.utc) - last
    hours = age.total_seconds() / 3600
    if check(age, dt.timedelta(hours=a.max_age_hours)):
        print(f'OK: last successful backup {last.isoformat()} ({hours:.1f} h ago)')
        return 0
    print(f'FAIL: last successful backup {last.isoformat()} is {hours:.1f} h old '
          f'(limit {a.max_age_hours} h). Check `journalctl -u backup-stack.service` on the host.')
    return 1


if __name__ == '__main__':
    assert check(dt.timedelta(hours=1), dt.timedelta(hours=26))
    assert not check(dt.timedelta(hours=27), dt.timedelta(hours=26))
    assert check(dt.timedelta(hours=-1), dt.timedelta(hours=26))
    sys.exit(main())

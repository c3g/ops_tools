#!/usr/bin/env python3
import argparse
import configparser
import datetime as dt
import re
import sys
from collections import Counter
from typing import Iterable, List, Tuple
from zoneinfo import ZoneInfo

import boto3

# ----------------------- Credentials from rclone config -----------------------

def get_config(rclone_config_file: str, c_section: str) -> Tuple[str, str, str]:
    """
    Read S3 creds from an rclone-style config file.
    """
    config = configparser.ConfigParser()
    read_files = config.read(rclone_config_file)
    if not read_files:
        raise FileNotFoundError(f"Could not read rclone config: {rclone_config_file}")
    if c_section not in config:
        raise KeyError(f"Section [{c_section}] not found in rclone config {rclone_config_file}")
    section = config[c_section]
    access_key_id = section.get('access_key_id')
    secret_access_key = section.get('secret_access_key')
    endpoint = section.get('endpoint')
    if not all([access_key_id, secret_access_key, endpoint]):
        raise ValueError(f"Missing one of access_key_id/secret_access_key/endpoint in [{c_section}]")
    return access_key_id, secret_access_key, endpoint


# ----------------------------- Timestamp parsing -----------------------------
# Accept:
#   _YYYY-MM-DD
#   _YYYY-MM-DDTHH-MM-SS
# Works anywhere in key; no need to anchor on suffix or extension.
TS_RE = re.compile(
    r'(?P<date>\d{4}-\d{2}-\d{2})(?:T(?P<h>\d{2})-(?P<m>\d{2})-(?P<s>\d{2}))?',
    re.ASCII,
)

def extract_timestamp_from_key(key: str) -> dt.datetime | None:
    """
    Extract a naive datetime from the key.
    If time is missing, default to midnight.
    We only need the date (weekday and age), so naive is fine.
    """
    m = TS_RE.search(key)
    if not m:
        return None

    date_str = m.group('date')
    hh = m.group('h')
    mm = m.group('m')
    ss = m.group('s')

    try:
        base_date = dt.datetime.strptime(date_str, '%Y-%m-%d')
    except ValueError:
        return None

    if hh and mm and ss:
        return base_date.replace(hour=int(hh), minute=int(mm), second=int(ss))

    return base_date  # midnight


# ------------------------------ Retention logic ------------------------------

def should_keep(ts_local: dt.datetime, now_local: dt.datetime) -> bool:
    """
    Keep:
      - everything from last 10 days
      - Sundays for last 2 months
      - first Sunday of each month for last 2 years
    """
    ten_days = now_local - dt.timedelta(days=10)
    last_two_months = now_local - dt.timedelta(weeks=8)
    last_two_years = now_local - dt.timedelta(weeks=104)
    sunday = 6  # Monday=0 .. Sunday=6

    ts_d = ts_local.date()

    if ts_d > ten_days.date():
        return True
    if ts_d > last_two_months.date() and ts_local.weekday() == sunday:
        return True
    if ts_d > last_two_years.date() and ts_local.weekday() == sunday and ts_local.day < 8:
        return True
    return False


def batched(iterable: Iterable, n: int) -> Iterable[List]:
    """
    Yield lists of up to n items from iterable.
    """
    buf = []
    for item in iterable:
        buf.append(item)
        if len(buf) >= n:
            yield buf
            buf = []
    if buf:
        yield buf


# --------------------------------- Cleanup -----------------------------------

def cleanup_backup(s3, bucket_name: str, prefix: str, tzname: str, dry_run: bool = False, report: bool = False) -> None:
    """
    Cleanup backup objects under bucket/prefix following the retention policy.
    Defaults to deleting; use --dry-run to preview.
    """
    tz = ZoneInfo(tzname)
    now_local = dt.datetime.now(tz)

    bucket = s3.Bucket(bucket_name)
    iterator = bucket.objects.filter(Prefix=prefix) if prefix else bucket.objects.all()

    keep: List[str] = []
    delete_keys: List[dict] = []
    by_day: Counter[str] = Counter()

    inspected = 0
    matched = 0

    for obj in iterator:
        inspected += 1
        key = obj.key

        ts = extract_timestamp_from_key(key)
        if ts is None:
            print(f"No timestamp in {key}")
            keep.append(key)
            continue

        matched += 1
        ts_local = ts.replace(tzinfo=tz)
        by_day[ts_local.date().isoformat()] += 1

        if should_keep(ts_local, now_local):
            keep.append(key)
        else:
            delete_keys.append({"Key": key})

    print(f"\nScanned objects: {inspected}, with recognizable timestamps: {matched}")
    if report:
        print("\n=== Count by day (detected objects) ===")
        for d in sorted(by_day):
            print(f"{d}: {by_day[d]}")

    print("\nTo keep:")
    for k in keep:
        print(k)

    print("\nTo delete:")
    for e in delete_keys:
        print(e["Key"])

    if dry_run:
        print("\nDry run (preview), not deleting.")
        return

    if not delete_keys:
        print("\nNothing to delete.")
        return

    print("\nDeleting old backups in batches...")
    client = s3.meta.client
    deleted_total = 0
    for batch in batched(delete_keys, 1000):  # S3 API limit
        resp = client.delete_objects(Bucket=bucket_name, Delete={'Objects': batch})
        deleted = len(resp.get('Deleted', []))
        errors = resp.get('Errors', [])
        deleted_total += deleted
        print(f"Deleted {deleted} objects in this batch.")
        if errors:
            print("Errors in batch:", file=sys.stderr)
            for err in errors:
                print(err, file=sys.stderr)
    print(f"\nDone. Deleted total: {deleted_total} objects.")


# ----------------------------------- Main ------------------------------------

def main(access_key_id: str, secret_access_key: str, endpoint: str, bucket_name: str, prefix: str, tzname: str, dry_run: bool = False, report: bool = False):
    session = boto3.Session(
        aws_access_key_id=access_key_id,
        aws_secret_access_key=secret_access_key,
    )
    s3 = session.resource('s3', endpoint_url=endpoint)
    cleanup_backup(s3, bucket_name, prefix, tzname, dry_run=dry_run, report=report)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(
        description='Cleanup production backups (deletes by default; pass --dry-run to preview).'
    )
    parser.add_argument('--id', help='S3 access key id')
    parser.add_argument('--secret', help='S3 secret access key')
    parser.add_argument('--endpoint', help='S3 endpoint url')
    parser.add_argument('--bucket', help='Bucket name', default="DB_backups")
    parser.add_argument('--prefix', help='Limit cleanup to this key prefix (e.g., "prod-appserver-podman-1.openstacklocal/")', default="")
    parser.add_argument('--tz', help='Timezone name (e.g., America/Toronto)', default='America/Toronto')

    parser.add_argument('--rclone', help='rclone config file path (alternative to --id/--secret)')
    parser.add_argument('--config', help='rclone config section', default="c3g-prod")

    # Default: delete; use --dry-run to preview
    parser.add_argument('--dry-run', action='store_true', default=False,
                        help='Preview only; do not delete.')

    parser.add_argument('--report', action='store_true',
                        help='Print a per-day count of detected backups before deletion.')

    args = parser.parse_args()

    dry_run = args.dry_run

    access_key_id = args.id
    secret_access_key = args.secret
    endpoint = args.endpoint

    if args.rclone:
        rid, rsecret, rendpoint = get_config(args.rclone, args.config)
        access_key_id = access_key_id or rid
        secret_access_key = secret_access_key or rsecret
        endpoint = endpoint or rendpoint

    if not all([access_key_id, secret_access_key, endpoint]):
        print("Missing credentials or endpoint. Provide --id/--secret/--endpoint or --rclone/--config.", file=sys.stderr)
        sys.exit(2)

    bucket_name = args.bucket
    prefix = args.prefix
    tzname = args.tz

    main(access_key_id, secret_access_key, endpoint, bucket_name, prefix, tzname, dry_run=dry_run, report=args.report)

#!/usr/bin/env python3
"""Fail if an OPA sidecar on the webapp VM is not serving the policy bundle it should.

Each app's OPA pulls a pinned bundle version from ghcr.io and, when a download fails, keeps
serving the last bundle it saved, so a broken token or a failed release goes unnoticed. A timer
on the VM (opa-bundle-status.timer, every 15 min) writes each OPA's state to a JSON file in
the Jenkins home; this check reads it and exits 1 if:
- the file is older than --max-age-minutes (the timer stopped);
- an OPA is not running, or /health?bundles is not 200;
- the revision it serves is not the version pinned in its opa-config.yaml (a release that did
  not load: OPA kept the old saved bundle);
- it logged --max-failures or more failed downloads in the last hour.
"""
import argparse
import json
import sys
import time


def problems(status: dict, now: float, max_age_s: float, max_failures: int) -> list:
    out = []
    age = now - status['generated_epoch']
    if age > max_age_s:
        out.append(f'status file is {age / 60:.0f} min old: check `systemctl --user status '
                   f'opa-bundle-status.timer` as genome on the VM')
    if not status['opas']:
        out.append('no bundle-based OPA found on the VM')
    for o in status['opas']:
        name = o['container']
        expected = f"{o['bundle']}-v{o['pinned']}"
        if not o['running']:
            out.append(f'{name}: not running')
            continue
        if o['health'] != 200:
            out.append(f"{name}: /health?bundles answered {o['health']}")
        if o['revision'] != expected:
            out.append(f"{name}: serves {o['revision']} but {expected} is pinned "
                       f'(a release that did not load: check `podman logs {name}`)')
        # shortcut: a count over the last hour, not consecutive failures; raise it if ghcr.io is flaky.
        if o['failures_1h'] >= max_failures:
            out.append(f"{name}: {o['failures_1h']} failed bundle downloads in the last hour "
                       f'(token expired or revoked? ghcr.io down?)')
    return out


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument('--status', default='/var/jenkins_home/opa-bundle-status.json',
                   help='JSON written by the VM timer (default: %(default)s)')
    p.add_argument('--max-age-minutes', type=float, default=60, help='default: %(default)s')
    p.add_argument('--max-failures', type=int, default=6, help='per hour, default: %(default)s')
    a = p.parse_args()

    try:
        with open(a.status) as f:
            status = json.load(f)
    except (OSError, ValueError) as e:
        print(f'FAIL: cannot read {a.status}: {e}')
        return 1
    found = problems(status, time.time(), a.max_age_minutes * 60, a.max_failures)
    for o in status['opas']:
        print(f"{o['container']}: {o['revision']} (pinned {o['pinned']}), health {o['health']}, "
              f"{o['failures_1h']} failed downloads in 1 h")
    if found:
        print('FAIL:\n- ' + '\n- '.join(found))
        return 1
    print('OK: every OPA serves its pinned bundle')
    return 0


if __name__ == '__main__':
    ok = {'container': 'a-opa', 'running': True, 'bundle': 'a', 'pinned': '1.0.0',
          'revision': 'a-v1.0.0', 'health': 200, 'failures_1h': 1}
    fresh = {'generated_epoch': 1000, 'opas': [ok]}
    assert problems(fresh, 1000, 3600, 6) == []
    assert len(problems(fresh, 1000 + 3601, 3600, 6)) == 1
    assert len(problems({'generated_epoch': 1000, 'opas': [dict(ok, revision='a-v0.9.0')]}, 1000, 3600, 6)) == 1
    assert len(problems({'generated_epoch': 1000, 'opas': [dict(ok, failures_1h=6)]}, 1000, 3600, 6)) == 1
    assert len(problems({'generated_epoch': 1000, 'opas': [dict(ok, health=None)]}, 1000, 3600, 6)) == 1
    assert problems({'generated_epoch': 1000, 'opas': [dict(ok, running=False)]}, 1000, 3600, 6) == ['a-opa: not running']
    assert len(problems({'generated_epoch': 1000, 'opas': []}, 1000, 3600, 6)) == 1
    sys.exit(main())

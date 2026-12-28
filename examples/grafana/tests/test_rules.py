"""Runs every rule in a local Trino (the engine behind Athena v3) against tests/events.py. Needs Docker, no AWS.

python3 tests/test_rules.py
"""
import json
import subprocess
import sys
import time
from pathlib import Path

import events

IMAGE = "trinodb/trino:476"
NAME = "floe-grafana-test"
RULES = {p.stem: p.read_text() for p in sorted((Path(__file__).parent.parent / "rules").glob("*.sql"))}


def scalar(path):
    return f"json_extract_scalar(j, '$.{path}')"


def table(rows):
    """The columns of floe's table that the rules use, with floe's types."""
    values = ",\n".join("(json '" + json.dumps(r).replace("'", "''") + "')" for r in rows)
    issuer = "row(arn varchar)"
    return f"""CREATE TABLE cloudtrail AS SELECT {scalar('eventID')} AS event_id,
  cast(from_iso8601_timestamp({scalar('eventTime')}) AT TIME ZONE 'UTC' AS timestamp(6)) AS event_time,
  {scalar('eventSource')} AS event_source, {scalar('eventName')} AS event_name, {scalar('awsRegion')} AS aws_region,
  {scalar('sourceIPAddress')} AS source_ip_address, {scalar('errorCode')} AS error_code, {scalar('eventType')} AS event_type,
  {scalar('recipientAccountId')} AS recipient_account_id,
  json_format(nullif(json_extract(j, '$.requestParameters'), json 'null')) AS request_parameters,
  json_format(nullif(json_extract(j, '$.responseElements'), json 'null')) AS response_elements,
  json_format(json_extract(j, '$.additionalEventData')) AS additional_event_data,
  cast(row({scalar('userIdentity.type')}, {scalar('userIdentity.principalId')}, {scalar('userIdentity.arn')},
    {scalar('userIdentity.invokedBy')}, row(row({scalar('userIdentity.sessionContext.sessionIssuer.arn')})))
    AS row(type varchar, principal_id varchar, arn varchar, invoked_by varchar,
           session_context row(session_issuer {issuer}))) AS user_identity
FROM (VALUES {values}) t(j)"""


def trino(statements):
    """Runs the statements and returns the rows of each one."""
    script = "".join(f"SELECT {i} AS mark;\n{s};\n" for i, s in enumerate(statements))
    r = subprocess.run(["docker", "exec", "-i", NAME, "sh", "-c", "cat > /tmp/q.sql && trino --catalog memory --schema default "
                        "--output-format JSON --ignore-errors -f /tmp/q.sql"], input=script, text=True, capture_output=True)
    out = []
    for line in r.stdout.splitlines():
        row = json.loads(line)
        out.append([]) if "mark" in row else out[-1].append(row)
    return out, "\n".join(x for x in r.stderr.splitlines() if " failed: " in x or x.startswith("line "))


def main():
    subprocess.run(["docker", "rm", "-f", NAME], capture_output=True)
    subprocess.run(["docker", "run", "-d", "--rm", "--name", NAME, "--memory", "2g", "--network", "none", IMAGE],
                   check=True, capture_output=True)
    try:
        for _ in range(60):
            if subprocess.run(["docker", "exec", NAME, "trino", "--execute", "SELECT count(*) FROM tpch.tiny.nation"], capture_output=True).returncode == 0:
                break
            time.sleep(1)
        old = events.dt.datetime.now(events.dt.timezone.utc) - events.dt.timedelta(hours=30)
        quiet = RULES.pop("no-recent-logs")
        rows = list(events.records())
        out, err = trino([table(rows), *RULES.values(), quiet,
                          "DROP TABLE cloudtrail", table(rows[:1]) + " WHERE false", quiet, "DROP TABLE cloudtrail", table(list(events.records(old))[:1]), quiet])
    finally:
        subprocess.run(["docker", "rm", "-f", NAME], capture_output=True)
    failed = bool(err)
    if err:
        print(err)
    for rule, got in zip(RULES, out[1:]):
        column, want = events.expected(rule)
        ids = [r[column] for r in got]
        ok = sorted(ids) == sorted(want)
        failed |= not ok
        print("ok  " if ok else "FAIL", rule, len(got), "" if ok else f"missing {want - set(ids)} extra {set(ids) - want}")
    n = 1 + len(RULES)
    alarms = [len(out[n]), len(out[n + 3]), len(out[n + 6])]
    failed |= alarms != [0, 1, 1]
    print("ok  " if alarms == [0, 1, 1] else "FAIL", "no-recent-logs fresh/empty/old", alarms)
    sys.exit(failed)


main()

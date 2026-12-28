"""Writes provisioning/ from rules/*.sql. Run it after you change a rule: python3 build.py"""
import json
from pathlib import Path

HERE = Path(__file__).parent
DS = {"type": "grafana-athena-datasource", "uid": "floe-athena"}
EVERY = "15m"  # How often the rules run. Athena bills every run; see Cost in the README.

GROUP_BY = ["grafana_folder", "alertname", "account", "arn", "event_name", "hour"]


def write(path, data):
    path = HERE / "provisioning" / path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=1) + "\n")  # JSON is also valid YAML.


def query(sql, table=True):
    default = dict.fromkeys(("region", "catalog", "database"), "__default")
    return {"refId": "A", "datasource": DS, "rawSQL": sql, "format": 1 if table else 0,
            "connectionArgs": {**default, "resultReuseEnabled": False}}


def rule(path):
    # Grafana 13 leaves $ alone in rules: escaping it as $$, as its docs say for other files, breaks the SQL.
    text = path.read_text()
    lines = text.splitlines()
    head = dict(x[3:].split(": ", 1) for x in lines[:3])
    span = {"from": 600, "to": 0}
    threshold = {"refId": "C", "type": "threshold", "expression": "A",
                 "conditions": [{"evaluator": {"type": "gt", "params": [0]}}]}
    labels = "{{ range $k, $v := $labels }}{{ if not (match \"^(__|alertname|grafana_folder)\" $k) }}{{ $k }}: {{ $v }}\n{{ end }}{{ end }}"
    return {
        "uid": f"floe-{path.stem}", "title": head["title"], "condition": "C", "for": "0s",
        "noDataState": "OK", "execErrState": "Error",
        "labels": {"severity": head["severity"], "rule": path.stem},
        "annotations": {"summary": labels, "description": head["runbook"]},
        # One message per rule, identity, action and hour: a burst of 100 calls is one message, not 100.
        # A finding stays active for the 3 days of the window, so never repeat it.
        "notification_settings": {"receiver": "floe", "group_by": GROUP_BY, "group_wait": "10s",
                                  "group_interval": "1m", "repeat_interval": "30d"},
        "data": [
            {"refId": "A", "datasourceUid": DS["uid"], "relativeTimeRange": span, "model": query("\n".join(lines[3:]))},
            {"refId": "C", "datasourceUid": "__expr__", "relativeTimeRange": span, "model": threshold},
        ],
    }


def panel(id, kind, title, x, y, w, h, sql=None, description="", options=None, defaults=None, overrides=()):
    p = {"id": id, "type": kind, "title": title, "description": description, "gridPos": {"x": x, "y": y, "w": w, "h": h},
         "options": options or {}, "fieldConfig": {"defaults": defaults or {}, "overrides": list(overrides)}}
    if sql:
        p.update(datasource=DS, targets=[query(sql, kind != "timeseries")])
    return p


WHERE = "FROM cloudtrail\nWHERE $__timeFilter(event_time)"
DENIED = "(error_code LIKE '%AccessDenied%' OR error_code LIKE '%UnauthorizedOperation%')"
WHO = "coalesce(user_identity.session_context.session_issuer.arn, user_identity.arn, user_identity.invoked_by, '-')"
# "role/name" or "user/name": without the account and without the path.
SHORT = f"regexp_replace(regexp_replace({WHO}, '^arn:[^:]*:[^:]*:[^:]*:[^:]*:', ''), '^(role|user)/.*/', '$1/')"
BARS = {"options": {"legend": {"showLegend": False}, "tooltip": {"mode": "single"}}}


def bars(color):
    return {"color": {"mode": "fixed", "fixedColor": color}, "min": 0, "decimals": 0,
            "custom": {"drawStyle": "bars", "fillOpacity": 80, "lineWidth": 0, "barAlignment": 1, "barMaxWidth": 24}}


def width(field, px):
    return {"matcher": {"id": "byName", "options": field}, "properties": [{"id": "custom.width", "value": px}]}


PANELS = [
    panel(1, "stat", "In this period", 0, 0, 24, 4,
          f'SELECT count(*) AS "Events", count(DISTINCT {WHO}) AS "Identities",\n'
          f'       count_if(read_only = false) AS "Changes", count_if({DENIED}) AS "Access denied"\n{WHERE}',
          options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "/.*/"}, "colorMode": "none", "graphMode": "none"},
          defaults={"decimals": 0}),
    panel(2, "alertlist", "Findings of the last 3 days", 0, 4, 12, 10,
          options={"viewMode": "list", "groupMode": "default", "sortOrder": 3, "maxItems": 50, "folder": None,
                   "alertInstanceLabelFilter": '{rule=~".+"}',
                   "stateFilter": {"firing": True, "error": True, "pending": False, "noData": False, "normal": False, "recovering": False}},
          description="What the rules see now, in any period you pick above."),
    panel(3, "table", "Latest changes", 12, 4, 12, 10,
          f'SELECT event_time AS "Time", event_name AS "Action", {SHORT} AS "Who", source_ip_address AS "From"\n{WHERE}\n'
          "  AND read_only = false AND user_identity.invoked_by IS NULL AND error_code IS NULL\n  AND event_name <> 'StartQueryExecution'\nORDER BY event_time DESC\nLIMIT 100",
          description="Newest 100 calls that change something and worked. Leaves out calls that AWS services make on their own, and Athena queries.",
          overrides=[width("Time", 165), width("Action", 210), width("From", 130)]),
    panel(4, "timeseries", "Events per hour", 0, 14, 12, 8,
          f"SELECT date_trunc('hour', event_time) AS time, count(*) AS \"Events\"\n{WHERE}\nGROUP BY 1\nORDER BY 1",
          options=BARS["options"], defaults=bars("blue")),
    panel(5, "timeseries", "Access denied per hour", 12, 14, 12, 8,
          f"SELECT date_trunc('hour', event_time) AS time, count_if({DENIED}) AS \"Access denied\"\n{WHERE}\nGROUP BY 1\nORDER BY 1",
          options=BARS["options"], defaults=bars("orange")),
    panel(6, "table", "Most active identities", 0, 22, 12, 9,
          f'SELECT {SHORT} AS "Who", count(*) AS "Events", count_if(read_only = false) AS "Changes"\n{WHERE}\nGROUP BY 1\nORDER BY 2 DESC\nLIMIT 20',
          overrides=[width("Events", 90), width("Changes", 90)]),
    panel(7, "table", "What was denied", 12, 22, 12, 9,
          f"SELECT {SHORT} AS \"Who\", replace(event_source, '.amazonaws.com', '') AS \"Service\", event_name AS \"Action\",\n"
          f'       count(*) AS "Times"\n{WHERE}\n  AND {DENIED}\nGROUP BY 1, 2, 3\nORDER BY 4 DESC\nLIMIT 20',
          overrides=[width("Service", 180), width("Action", 190), width("Times", 80)]),
]

if __name__ == "__main__":
    rules = [rule(p) for p in sorted((HERE / "rules").glob("*.sql"))]
    write("alerting/rules.yaml", {"apiVersion": 1, "groups": [
        {"orgId": 1, "name": "floe", "folder": "floe", "interval": EVERY, "rules": rules}]})
    dashboard = {"uid": "floe-cloudtrail", "title": "CloudTrail", "tags": ["floe"], "timezone": "utc", "schemaVersion": 41,
                 "refresh": "", "time": {"from": "now-24h", "to": "now"}, "panels": PANELS}
    write("dashboards/cloudtrail.json", dashboard)
    print(len(rules), "rules,", len(PANELS), "panels")

# Detection rules and a dashboard for Grafana

Eleven rules and a dashboard for the CloudTrail table that floe writes. This is an example of what to do with the
table: floe does not need it. Grafana runs the SQL in Athena, remembers what it already sent, and does not repeat it.

![Dashboard with made-up events](dashboard.jpg)

## Rules

| Rule | Severity | Fires when |
|---|---|---|
| `root-usage` | critical | Someone uses the root user (one alert per account, IP and hour) |
| `trail-tampering` | critical | A trail is stopped, deleted or changed |
| `guardduty-disabled` | critical | GuardDuty is turned off or loses member accounts |
| `console-login-without-mfa` | high | An IAM user or root signs in without MFA |
| `admin-policy` | high | An identity gets every permission |
| `public-bucket` | high | A bucket is made public, or its public access block is weakened |
| `port-open-to-internet` | high | A security group opens a port other than 80 or 443 to everyone |
| `kms-key-disabled` | high | A KMS key is disabled or will be deleted |
| `no-recent-logs` | high | The table got no events for 24 hours, so the other rules are blind |
| `access-key-created` | medium | An IAM access key is created |
| `access-denied-burst` | medium | One identity gets 20 or more access denied errors in an hour |

Each one is a file in [`rules/`](rules/): plain SQL you can paste in Athena, with its title, severity and what to do.

## Install

You need Docker and floe 0.2 or later. Its trail must cover all regions to see IAM, root and console login events:
AWS records those in one region (us-east-1 in most accounts). The trail floe can create covers only its own region.

```bash
cd examples/grafana
export AWS_REGION=us-east-2              # where floe runs
export FLOE_ALERT_TYPE=slack             # or discord, teams, googlechat, webhook
export FLOE_ALERT_URL=https://...        # the incoming webhook URL
export GRAFANA_PASSWORD=...              # for the user "admin"
docker compose up -d
```

Open http://127.0.0.1:3000. The first start can take a few minutes while Grafana builds its database.
Until the first logs arrive, `no-recent-logs` fires once: that is expected.

Grafana needs AWS credentials that can run the queries: [`iam-policy.json`](iam-policy.json) has the permissions
(replace `REGION` and `ACCOUNT`). We checked that list with the AWS policy
simulator, not by running Grafana with it. On EC2 or ECS, attach them to the role. Anywhere else, export `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY` and, for temporary credentials, `AWS_SESSION_TOKEN`. When they expire, every rule sends an error.

Already have Grafana? Copy `provisioning/` into yours and set the same variables.

## Alerts

Findings of the same rule, identity, action and hour travel in one message. If more of them appear later, Grafana sends
that message again with the full list. There is no "resolved" message: it would only mean that the event is older than 3 days.

## Change a rule

Edit or add a file in `rules/`, then:

```bash
python3 build.py             # writes provisioning/
python3 tests/test_rules.py  # runs every rule against made-up events in a local Trino; needs Docker, not AWS
docker compose restart
```

Return a different set of labels for each finding: Grafana makes one alert per row, and two equal rows are an error.

## Cost

Athena bills at least 10 MB per query, at USD 5 per TB. Eleven rules every 15 minutes are about USD 1.6 a month on a
table where three days of logs are under 10 MB; every 5 minutes, about USD 4.8. With more logs you pay for what three days weigh.
The dashboard adds six queries each time somebody opens it. The machine for Grafana is not included. Change `EVERY` in `build.py`.

## What we tested

On 2026-12-28, with Grafana 13.0.2 and floe 0.2.1 in one AWS account, with the rules every minute:

- 95 made-up events, through S3 and floe: every rule fired on what it should and on nothing else.
- About 1,500 real events: one finding, the right one. We stopped the trail for real and the alert came 4.5 minutes later.
- 100 KMS key deletions at once: two messages. Restarting Grafana sent nothing again.
- Alerts went to a webhook. **Not tested:** Slack, Discord, Teams and Google Chat, large tables, several days in a row.
- The events for `ModifySecurityGroupRules`, bucket ACLs and GuardDuty are built from the AWS API reference: we have not
  seen a real log of those.

## Limits

- It is not real time: CloudTrail takes about 5 minutes, then add the interval between runs.
- The rules look back 3 days. A log that arrives later than that is never checked.
- Findings live in Grafana, not in a table you can query.
- Keep the `data` volume. Without it Grafana sends the findings of the last 3 days again.
- The rules see what CloudTrail management events show, no more. They are a starting point, not full coverage.

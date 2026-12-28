"""CloudTrail events for the tests. `hit` must raise the rule, `miss` must raise none.

Shapes come from the AWS docs where they show one. ModifySecurityGroupRules, the ACL grants and the
GuardDuty calls are built from the API reference: we have not seen a real record of those.
"""
import datetime as dt
import json

ACCOUNT = "123456789012"
USER = {"type": "IAMUser", "arn": f"arn:aws:iam::{ACCOUNT}:user/demo", "accountId": ACCOUNT, "userName": "demo"}
ROOT = {"type": "Root", "arn": f"arn:aws:iam::{ACCOUNT}:root", "accountId": ACCOUNT}
SSO = {"type": "AssumedRole", "arn": f"arn:aws:sts::{ACCOUNT}:assumed-role/sso/demo", "accountId": ACCOUNT}


def role(name, session):
    return {"type": "AssumedRole", "arn": f"arn:aws:sts::{ACCOUNT}:assumed-role/{name}/{session}", "accountId": ACCOUNT,
            "sessionContext": {"sessionIssuer": {"type": "Role", "arn": f"arn:aws:iam::{ACCOUNT}:role/{name}"}}}


def ev(service, name, params=None, **more):
    return {"eventSource": f"{service}.amazonaws.com", "eventName": name, "requestParameters": params, **more}


def login(who, mfa, result="Success"):
    return ev("signin", "ConsoleLogin", userIdentity=who, eventType="AwsConsoleSignIn",
              responseElements={"ConsoleLogin": result}, additionalEventData={"MFAUsed": mfa, "MobileVersion": "No"})


def policy(statement, name="PutRolePolicy"):
    return ev("iam", name, {"roleName": "demo", "policyName": "p",
                            "policyDocument": json.dumps({"Version": "2012-10-17", "Statement": statement}, indent=2)})


def bucket(statement):
    return ev("s3", "PutBucketPolicy", {"bucketName": "demo", "bucketPolicy": {"Statement": statement}, "policy": ""})


def block(value):
    keys = ("BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets")
    return ev("s3", "PutBucketPublicAccessBlock", {
        "bucketName": "demo", "publicAccessBlock": "",
        "PublicAccessBlockConfiguration": {"xmlns": "http://s3.amazonaws.com/doc/2006-03-01/", **dict.fromkeys(keys, value)}})


def port(first, last, cidr="0.0.0.0/0", extra=(), name="AuthorizeSecurityGroupIngress"):
    v6 = ":" in cidr
    item = {"ipProtocol": "tcp", "fromPort": first, "toPort": last, "groups": {}, "prefixListIds": {},
            "ipRanges": {} if v6 else {"items": [{"cidrIp": cidr}]},
            "ipv6Ranges": {"items": [{"cidrIpv6": cidr}]} if v6 else {}}
    return ev("ec2", name, {"groupId": "sg-demo", "ipPermissions": {"items": [item, *extra]}})


ALL = {"Effect": "Allow", "Action": "*", "Resource": "*"}
GET = {"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": "*"}
PUBLIC = {"Effect": "Allow", "Principal": "*", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::demo/*"}
TLS = {"Effect": "Deny", "Principal": "*", "Action": "s3:*", "Resource": "arn:aws:s3:::demo/*",
       "Condition": {"Bool": {"aws:SecureTransport": "false"}}}
DENIED = {"errorCode": "AccessDenied", "errorMessage": "Access Denied"}
ADMIN = "arn:aws:iam::aws:policy/AdministratorAccess"
SSH = port(22, 22)["requestParameters"]["ipPermissions"]["items"][0]
GRANT = {"bucketName": "demo", "acl": "", "AccessControlPolicy": {"AccessControlList": {"Grant": [
    {"Grantee": {"xsi:type": "Group", "URI": "http://acs.amazonaws.com/groups/global/AllUsers"}, "Permission": "READ"}]}}}

# rule -> (hits, misses). Every hit is one alert, except the rules in GROUPED.
CASES = {
    "root-usage": (
        [ev("s3", "ListBuckets", userIdentity=ROOT)],
        [ev("kms", "GenerateDataKey", userIdentity={**ROOT, "invokedBy": "s3.amazonaws.com"}),
         ev("kms", "RotateKey", userIdentity=ROOT, eventType="AwsServiceEvent")]),
    "console-login-without-mfa": (
        [login(USER, "No")],
        [login(USER, "Yes"), login(USER, "YES"), login(USER, "No", "Failure"), login(SSO, "No")]),
    "trail-tampering": (
        [ev("cloudtrail", "StopLogging", {"name": "demo"}), ev("cloudtrail", "PutEventSelectors", {"trailName": "demo"})],
        [ev("cloudtrail", "StopLogging", {"name": "demo"}, **DENIED), ev("cloudtrail", "StartLogging", {"name": "demo"})]),
    "access-key-created": (
        [ev("iam", "CreateAccessKey", {"userName": "demo"}, responseElements={"accessKey": {"userName": "demo", "status": "Active"}}),
         ev("iam", "CreateAccessKey", None)],
        [ev("iam", "CreateAccessKey", {"userName": "demo"}, **DENIED), ev("iam", "ListAccessKeys", {"userName": "demo"})]),
    "admin-policy": (
        [ev("iam", "AttachRolePolicy", {"roleName": "demo", "policyArn": ADMIN}),
         policy(ALL), policy([GET, {**ALL, "Action": ["s3:*", "*"], "Resource": ["*"]}], "CreatePolicy")],
        [ev("iam", "AttachRolePolicy", {"roleName": "demo", "policyArn": ADMIN.replace("Administrator", "ReadOnly")}),
         ev("iam", "DetachRolePolicy", {"roleName": "demo", "policyArn": ADMIN}),
         policy({**ALL, "Effect": "Deny"}), policy([GET]), policy({**ALL, "Action": "s3:*"}),
         policy({**ALL, "Condition": {"Bool": {"aws:MultiFactorAuthPresent": "true"}}}),
         ev("iam", "PutRolePolicy", {"roleName": "demo", "policyDocument": "not json"})]),
    "public-bucket": (
        [bucket([TLS, PUBLIC]), bucket({**PUBLIC, "Principal": {"AWS": ["*"]}}), block(False),
         ev("s3", "DeleteBucketPublicAccessBlock", {"bucketName": "demo"}), ev("s3", "PutBucketAcl", GRANT),
         ev("s3", "PutBucketAcl", {"bucketName": "demo", "x-amz-acl": ["public-read"]})],
        [bucket([TLS]), bucket([{**PUBLIC, "Principal": {"Service": "cloudtrail.amazonaws.com"}}]), block(True),
         bucket({**PUBLIC, "Condition": {"StringEquals": {"aws:SourceVpc": "vpc-1"}}}),
         ev("s3", "CreateBucket", {"bucketName": "demo", "x-amz-acl": ["private"]}),
         ev("s3", "PutBucketAcl", GRANT, **DENIED)]),
    "port-open-to-internet": (
        [port(22, 22), port(3389, 3389, "::/0"), port(443, 443, extra=[SSH]), port(80, 443),
         ev("ec2", "AuthorizeSecurityGroupIngress", {"groupId": "sg-demo", "ipProtocol": "-1", "cidrIp": "0.0.0.0/0", "ipPermissions": {}}),
         ev("ec2", "ModifySecurityGroupRules", {"ModifySecurityGroupRulesRequest": {"GroupId": "sg-demo", "SecurityGroupRule": {
             "tag": 1, "SecurityGroupRuleId": "sgr-1", "SecurityGroupRule": {"CidrIpv4": "0.0.0.0/0", "FromPort": 22, "ToPort": 22}}}})],
        [port(443, 443), port(80, 80, "::/0"), port(22, 22, "10.0.0.0/8"), port(22, 22, name="AuthorizeSecurityGroupEgress")]),
    "kms-key-disabled": (
        [ev("kms", "ScheduleKeyDeletion", {"keyId": "k", "pendingWindowInDays": 7}), ev("kms", "DisableKey", {"keyId": "k"})],
        [ev("kms", "CancelKeyDeletion", {"keyId": "k"}), ev("kms", "DisableKeyRotation", {"keyId": "k"})]),
    "guardduty-disabled": (
        [ev("guardduty", "DeleteDetector", {"detectorId": "d"}), ev("guardduty", "UpdateDetector", {"detectorId": "d", "enable": False})],
        [ev("guardduty", "UpdateDetector", {"detectorId": "d", "enable": True}),
         ev("guardduty", "UpdateDetector", {"detectorId": "d", "findingPublishingFrequency": "ONE_HOUR"})]),
    "access-denied-burst": (
        [ev("s3", "GetObject", userIdentity=role("loud", f"s{i}"), **DENIED) for i in range(20)],
        [ev("ec2", "RunInstances", userIdentity=role("quiet", "s"), errorCode="Client.UnauthorizedOperation") for _ in range(19)]),
}
# These rules group events: this is the one alert they must raise, as (column, value).
GROUPED = {
    "root-usage": ("source_ip", "198.51.100.10"),
    "access-denied-burst": ("arn", f"arn:aws:iam::{ACCOUNT}:role/loud"),
}


def records(when=None):
    """All the events, with ids like `admin-policy.hit.0`. `when` is one time for all of them."""
    when = when or dt.datetime.now(dt.timezone.utc).replace(minute=0, second=0) - dt.timedelta(hours=2)
    for rule, groups in CASES.items():
        for kind, events in zip(("hit", "miss"), groups):
            for i, e in enumerate(events):
                yield {"eventVersion": "1.11", "userIdentity": USER, "eventTime": when.strftime("%Y-%m-%dT%H:%M:%SZ"),
                       "awsRegion": "us-east-1", "sourceIPAddress": "198.51.100.10", "userAgent": "demo",
                       "responseElements": None, "requestID": f"{rule}.{kind}.{i}", "eventID": f"{rule}.{kind}.{i}",
                       "readOnly": False, "eventType": "AwsApiCall", "managementEvent": True,
                       "recipientAccountId": ACCOUNT, "eventCategory": "Management", **e}


def expected(rule):
    """What the rule must return: ("event_id", {ids}) or the column and values of a grouped rule."""
    if rule in GROUPED:
        column, value = GROUPED[rule]
        return column, {value}
    return "event_id", {f"{rule}.hit.{i}" for i in range(len(CASES[rule][0]))}

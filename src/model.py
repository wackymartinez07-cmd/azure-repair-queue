"""Validation and stable identities for synthetic repair requests."""
import hashlib
import json
import re


IDENTIFIER = re.compile(r"[a-z0-9][a-z0-9-]{0,63}\Z")
FIELDS = {"job_id", "target", "expected_revision", "desired_revision"}


def partition(target):
    return "target:" + target


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def digest(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def parse_job(content):
    value = json.loads(content)
    if not isinstance(value, dict) or set(value) != FIELDS:
        raise ValueError("invalid repair fields")
    for key in ("job_id", "target"):
        if not isinstance(value[key], str) or not IDENTIFIER.fullmatch(value[key]):
            raise ValueError("invalid repair identifier")
    for key in ("expected_revision", "desired_revision"):
        if type(value[key]) is not int or value[key] < 0:
            raise ValueError("invalid revision")
    if value["desired_revision"] <= value["expected_revision"]:
        raise ValueError("revision must advance")
    return value

"""Mutual TLS clients for the frozen L3 and L4 HTTPS boundaries."""

import json
import ssl
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from http.client import HTTPException

from .model import NoRedirect


class ApiError(RuntimeError):
    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status


def origin(value):
    url = urllib.parse.urlsplit(value)
    if (url.scheme != "https" or not url.hostname or url.username is not None or
            url.path not in ("", "/") or url.query or url.fragment):
        raise ValueError("Nimbus clients require verified HTTPS origins")
    return value.rstrip("/")


class Client:
    def __init__(self, ca, cert, key):
        context = ssl.create_default_context(cafile=ca)
        context.minimum_version = ssl.TLSVersion.TLSv1_3
        context.load_cert_chain(cert, key)
        self._opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), NoRedirect(),
            urllib.request.HTTPSHandler(context=context),
        )

    def request(self, base, path, method="GET"):
        request = urllib.request.Request(base + path, method=method)
        try:
            with self._opener.open(request, timeout=4) as response:
                data = response.read((8 << 20) + 1)
                if method == "POST":
                    if response.status != 202:
                        raise ApiError(f"Nimbus rejected the requested action (HTTP {response.status})", response.status)
                    return None
                if len(data) > 8 << 20:
                    raise ApiError("Nimbus response exceeded the client limit")
                payload = json.loads(data)
                if not isinstance(payload, dict):
                    raise ApiError("Nimbus returned an invalid JSON object")
                return payload
        except urllib.error.HTTPError as error:
            error.close()
            raise ApiError(f"Nimbus returned HTTP {error.code}", error.code) from None
        except (OSError, ValueError, HTTPException):
            raise ApiError("Nimbus request failed or response was incomplete") from None


class Observations:
    read_paths = {"/v1/overview", "/v1/metrics", "/v1/logs"}

    def __init__(self, client, base):
        self.client, self.base = client, origin(base)

    def read(self, path):
        if urllib.parse.urlsplit(path).path not in self.read_paths:
            raise ApiError("Unsupported telemetry route", 404)
        return self.client.request(self.base, path)

    def snapshot(self):
        return self.read("/v1/overview")

    def window(self, path, now, **params):
        return self.read(path + "?" + urllib.parse.urlencode({
            "start": datetime.fromtimestamp(now - 600, timezone.utc).isoformat(),
            "end": datetime.fromtimestamp(now, timezone.utc).isoformat(),
            **params,
        })).get("items", [])


class Control:
    def __init__(self, client, members):
        if not members:
            raise ValueError("at least one control-plane member is required")
        self.client = client
        self.members = {name: origin(value) for name, value in members.items()}

    def status(self, workload, leader=""):
        path = "/v1/workloads/" + urllib.parse.quote(workload, safe="")
        members = ([leader] if leader in self.members else []) + [name for name in self.members if name != leader]
        for member in members:
            try:
                return member, self.client.request(self.members[member], path)
            except ApiError as error:
                if error.status not in (None, 503):
                    raise
        raise ApiError("No control-plane leader confirmed the workload")

    def apply(self, member, action, workload, container):
        # Targets come from local evidence, never from model text. Do not retry
        # POST: the previous request may have committed before an error.
        if action == "restart":
            path = "/v1/containers/" + urllib.parse.quote(container, safe="") + "/restart"
        elif action in ("reschedule", "rollback"):
            path = "/v1/workloads/" + urllib.parse.quote(workload, safe="") + "/" + action
        else:
            raise ValueError("unsupported remediation action")
        self.client.request(self.members[member], path, "POST")

"""Async Deskline Harvest client.

Zero runtime dependencies: the client uses ``urllib.request`` from
the standard library, and the async client runs the same transport in an executor unless you pass your own async transport.

A transport is any callable with this shape::

    transport(method, url, headers, body_bytes, timeout_seconds)
        -> (status, response_headers, response_body_bytes)

Response header names may use any case. A transport raises an
exception for network-level failures; HTTP error statuses are
returned, not raised.
"""

from __future__ import annotations

import json
import os
import random
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from email.utils import parsedate_to_datetime
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple

from .errors import APIConnectionError, APIConnectionTimeoutError, DesklineError

__version__ = "0.1.0"

SERVICE_ID = "harvest"
CATEGORY = "time-registration"

RESOURCES = [
    {
        "resource": "time-entries",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "projects",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "users",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    }
]

_RETRYABLE_STATUSES = (429, 502, 503, 504)
_DEFAULT_BASE_URL = "https://deskline.dev"

Transport = Callable[
    [str, str, Dict[str, str], Optional[bytes], float],
    Tuple[int, Mapping[str, str], bytes],
]


def _urllib_transport(method, url, headers, body, timeout):
    request = urllib.request.Request(url, data=body, method=method)
    for key, value in headers.items():
        request.add_header(key, value)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, dict(response.headers.items()), response.read()
    except urllib.error.HTTPError as err:
        return err.code, dict(err.headers.items()) if err.headers else {}, err.read()


def _header(headers: Mapping[str, str], name: str) -> Optional[str]:
    for key, value in headers.items():
        if key.lower() == name.lower():
            return value
    return None


def _parse(status, headers, raw):
    parsed: Any = {}
    if raw:
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            parsed = {}
    if 200 <= status < 300:
        return parsed
    raise DesklineError(status, parsed, _header(headers, "x-request-id"))


class _Base:
    def __init__(self, api_key=None, base_url=None, timeout_seconds=60.0,
                 max_retries=2, retry_base_seconds=0.25, transport=None,
                 sleep=time.sleep):
        self.api_key = api_key if api_key is not None else os.environ.get("DESKLINE_API_KEY")
        if not self.api_key:
            raise ValueError(
                "A Deskline API key is required: pass api_key or set DESKLINE_API_KEY.")
        self.base_url = (base_url or os.environ.get("DESKLINE_BASE_URL")
                         or _DEFAULT_BASE_URL).rstrip("/")
        self.timeout_seconds = float(timeout_seconds)
        self.max_retries = int(max_retries)
        self.retry_base_seconds = float(retry_base_seconds)
        self.transport = transport or _urllib_transport
        self.sleep = sleep

    def _headers(self, extra=None):
        headers = {
            "authorization": "Bearer " + self.api_key,
            "content-type": "application/json",
            "accept": "application/json",
            "user-agent": "deskline-harvest-python/" + __version__,
        }
        if extra:
            headers.update(extra)
        return headers

    def _backoff(self, attempt, headers):
        retry_after = _header(headers, "retry-after") if headers else None
        if retry_after:
            try:
                return min(max(float(retry_after), 0.0), 30.0)
            except ValueError:
                try:
                    when = parsedate_to_datetime(retry_after)
                    return min(max(when.timestamp() - time.time(), 0.0), 30.0)
                except (TypeError, ValueError):
                    pass
        return self.retry_base_seconds * (2 ** attempt) + random.random() * self.retry_base_seconds

    def _dispatch_body(self, resource, operation, consumer_id=None,
                       company_id=None, record=None, record_id=None,
                       limit=None, cursor=None, scopes=None, extra=None):
        body: Dict[str, Any] = {
            "serviceId": SERVICE_ID,
            "category": CATEGORY,
            "resource": resource,
            "operation": operation,
            "scopes": scopes or [
                resource + ":read", resource + ":write", resource + ":delete"],
        }
        if consumer_id:
            body["consumerId"] = consumer_id
        if company_id:
            body["companyId"] = company_id
        if record is not None:
            body["record"] = record
        if record_id is not None:
            body["id"] = record_id
        if limit is not None:
            body["limit"] = limit
        if cursor is not None:
            body["cursor"] = cursor
        if extra:
            body.update(extra)
        return body

    def _dispatch_headers(self, consumer_id=None):
        headers = {"x-deskline-service-id": SERVICE_ID}
        if consumer_id:
            headers["x-deskline-consumer-id"] = consumer_id
        return headers

import asyncio


class AsyncDesklineHarvestClient(_Base):
    """Async Deskline client for Harvest."""

    def __init__(self, *args, async_transport=None, async_sleep=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.async_transport = async_transport
        self.async_sleep = async_sleep or asyncio.sleep

    async def request(self, method, path, body=None, extra_headers=None,
                      idempotency_key=None):
        """Generic request helper for any documented operation."""
        headers = self._headers(extra_headers)
        safe = method.upper() == "GET"
        if method.upper() != "GET":
            if isinstance(idempotency_key, str) and idempotency_key:
                headers["idempotency-key"] = idempotency_key
                safe = True
            elif idempotency_key is not False:
                headers["idempotency-key"] = str(uuid.uuid4())
                safe = True
        payload = None if body is None else json.dumps(body).encode("utf-8")
        last_error: Optional[Exception] = None
        for attempt in range(self.max_retries + 1):
            try:
                if self.async_transport is not None:
                    status, resp_headers, raw = await self.async_transport(
                        method.upper(), self.base_url + path, headers, payload,
                        self.timeout_seconds)
                else:
                    loop = asyncio.get_running_loop()
                    status, resp_headers, raw = await loop.run_in_executor(
                        None,
                        lambda: self.transport(
                            method.upper(), self.base_url + path, headers,
                            payload, self.timeout_seconds),
                    )
            except Exception as err:
                last_error = APIConnectionError("Deskline request did not complete.")
                last_error.__cause__ = err
                if not safe or attempt == self.max_retries:
                    raise last_error
                await self.async_sleep(self._backoff(attempt, None))
                continue
            try:
                return _parse(status, resp_headers, raw)
            except DesklineError as err:
                last_error = err
                if not safe or status not in _RETRYABLE_STATUSES or attempt == self.max_retries:
                    raise
                await self.async_sleep(self._backoff(attempt, resp_headers))
        raise last_error if last_error else RuntimeError("Request failed.")

    async def health(self):
        return await self.request("GET", "/health")

    async def dispatch(self, resource, operation, consumer_id=None, **fields):
        """One unified dispatch call for Harvest."""
        body = self._dispatch_body(resource, operation, consumer_id=consumer_id,
                                   **fields)
        return await self.request(
            "POST", "/v1/platform/dispatch", body,
            extra_headers=self._dispatch_headers(consumer_id))

    def for_consumer(self, consumer_id):
        return AsyncBoundHarvestConsumer(self, consumer_id)

    async def create_end_user(self, input_data):
        return await self.request("POST", "/v1/end-users", dict(input_data))

    async def create_auth_session(self, input_data):
        return await self.request("POST", "/v1/auth-sessions", dict(input_data))

    async def list_time_entries(self, consumer_id=None, limit=None, cursor=None):
        """List one page of time-entries records."""
        return await self.dispatch("time-entries", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_time_entries(self, consumer_id=None, limit=None):
        """Fetch every time-entries record, following cursors."""
        out = []
        async for item in self.iterate_time_entries(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_time_entries(self, consumer_id=None, limit=None):
        """Yield every time-entries record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_time_entries(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_time_entries(self, record_id, consumer_id=None):
        """Get one time-entries record by ID."""
        return await self.dispatch("time-entries", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_time_entries(self, record, consumer_id=None):
        """Create a time-entries record."""
        return await self.dispatch("time-entries", "create", consumer_id=consumer_id, record=record)

    async def update_time_entries(self, record_id, record, consumer_id=None):
        """Update a time-entries record by ID."""
        return await self.dispatch("time-entries", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_time_entries(self, record_id, consumer_id=None):
        """Void a time-entries record by ID."""
        return await self.dispatch("time-entries", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_time_entries(self, record_id, consumer_id=None):
        """Delete a time-entries record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("time-entries", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_time_entries(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many time-entries records in a single dispatch."""
        return await self.dispatch("time-entries", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_projects(self, consumer_id=None, limit=None, cursor=None):
        """List one page of projects records."""
        return await self.dispatch("projects", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_projects(self, consumer_id=None, limit=None):
        """Fetch every projects record, following cursors."""
        out = []
        async for item in self.iterate_projects(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_projects(self, consumer_id=None, limit=None):
        """Yield every projects record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_projects(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_projects(self, record_id, consumer_id=None):
        """Get one projects record by ID."""
        return await self.dispatch("projects", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_projects(self, record, consumer_id=None):
        """Create a projects record."""
        return await self.dispatch("projects", "create", consumer_id=consumer_id, record=record)

    async def update_projects(self, record_id, record, consumer_id=None):
        """Update a projects record by ID."""
        return await self.dispatch("projects", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_projects(self, record_id, consumer_id=None):
        """Void a projects record by ID."""
        return await self.dispatch("projects", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_projects(self, record_id, consumer_id=None):
        """Delete a projects record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("projects", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_projects(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many projects records in a single dispatch."""
        return await self.dispatch("projects", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_users(self, consumer_id=None, limit=None, cursor=None):
        """List one page of users records."""
        return await self.dispatch("users", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_users(self, consumer_id=None, limit=None):
        """Fetch every users record, following cursors."""
        out = []
        async for item in self.iterate_users(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_users(self, consumer_id=None, limit=None):
        """Yield every users record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_users(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_users(self, record_id, consumer_id=None):
        """Get one users record by ID."""
        return await self.dispatch("users", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_users(self, record, consumer_id=None):
        """Create a users record."""
        return await self.dispatch("users", "create", consumer_id=consumer_id, record=record)

    async def update_users(self, record_id, record, consumer_id=None):
        """Update a users record by ID."""
        return await self.dispatch("users", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_users(self, record_id, consumer_id=None):
        """Void a users record by ID."""
        return await self.dispatch("users", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_users(self, record_id, consumer_id=None):
        """Delete a users record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("users", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_users(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many users records in a single dispatch."""
        return await self.dispatch("users", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})


class AsyncBoundHarvestConsumer:
    """An async Harvest client bound to one end user (consumer)."""

    def __init__(self, client, consumer_id):
        self._client = client
        self._consumer_id = consumer_id

    async def dispatch(self, resource, operation, **fields):
        return await self._client.dispatch(
            resource, operation, consumer_id=self._consumer_id, **fields)

    async def list_time_entries(self, limit=None, cursor=None):
        """List one page of time-entries records."""
        return await self.dispatch("time-entries", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_time_entries(self, limit=None):
        """Fetch every time-entries record, following cursors."""
        out = []
        async for item in self.iterate_time_entries(limit=limit):
            out.append(item)
        return out

    async def iterate_time_entries(self, limit=None):
        """Yield every time-entries record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_time_entries(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_time_entries(self, record_id):
        """Get one time-entries record by ID."""
        return await self.dispatch("time-entries", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_time_entries(self, record):
        """Create a time-entries record."""
        return await self.dispatch("time-entries", "create", consumer_id=self._consumer_id, record=record)

    async def update_time_entries(self, record_id, record):
        """Update a time-entries record by ID."""
        return await self.dispatch("time-entries", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_time_entries(self, record_id):
        """Void a time-entries record by ID."""
        return await self.dispatch("time-entries", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_time_entries(self, record_id):
        """Delete a time-entries record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("time-entries", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_time_entries(self, records, item_operation="create"):
        """Run one operation over many time-entries records in a single dispatch."""
        return await self.dispatch("time-entries", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_projects(self, limit=None, cursor=None):
        """List one page of projects records."""
        return await self.dispatch("projects", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_projects(self, limit=None):
        """Fetch every projects record, following cursors."""
        out = []
        async for item in self.iterate_projects(limit=limit):
            out.append(item)
        return out

    async def iterate_projects(self, limit=None):
        """Yield every projects record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_projects(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_projects(self, record_id):
        """Get one projects record by ID."""
        return await self.dispatch("projects", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_projects(self, record):
        """Create a projects record."""
        return await self.dispatch("projects", "create", consumer_id=self._consumer_id, record=record)

    async def update_projects(self, record_id, record):
        """Update a projects record by ID."""
        return await self.dispatch("projects", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_projects(self, record_id):
        """Void a projects record by ID."""
        return await self.dispatch("projects", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_projects(self, record_id):
        """Delete a projects record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("projects", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_projects(self, records, item_operation="create"):
        """Run one operation over many projects records in a single dispatch."""
        return await self.dispatch("projects", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_users(self, limit=None, cursor=None):
        """List one page of users records."""
        return await self.dispatch("users", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_users(self, limit=None):
        """Fetch every users record, following cursors."""
        out = []
        async for item in self.iterate_users(limit=limit):
            out.append(item)
        return out

    async def iterate_users(self, limit=None):
        """Yield every users record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_users(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_users(self, record_id):
        """Get one users record by ID."""
        return await self.dispatch("users", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_users(self, record):
        """Create a users record."""
        return await self.dispatch("users", "create", consumer_id=self._consumer_id, record=record)

    async def update_users(self, record_id, record):
        """Update a users record by ID."""
        return await self.dispatch("users", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_users(self, record_id):
        """Void a users record by ID."""
        return await self.dispatch("users", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_users(self, record_id):
        """Delete a users record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("users", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_users(self, records, item_operation="create"):
        """Run one operation over many users records in a single dispatch."""
        return await self.dispatch("users", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})


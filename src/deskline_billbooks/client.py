"""Sync Deskline Billbooks client.

Zero runtime dependencies: the client uses ``urllib.request`` from
the standard library.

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

SERVICE_ID = "billbooks"
CATEGORY = "accounting"

RESOURCES = [
    {
        "resource": "invoices",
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
        "resource": "estimates",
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
        "resource": "clients",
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
        "resource": "items",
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
        "resource": "expenses",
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
        "resource": "expense-categories",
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
        "resource": "taxes",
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
        "resource": "account",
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
            "user-agent": "deskline-billbooks-python/" + __version__,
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


class DesklineBillbooksClient(_Base):
    """Deskline client for Billbooks. Server-side only: the API key
    is a secret, so never ship it in a browser or a mobile app."""

    def _client_call(self, _kind, body, consumer_id=None):
        return self.dispatch_raw(body, consumer_id=consumer_id)

    def request(self, method, path, body=None, extra_headers=None,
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
                status, resp_headers, raw = self.transport(
                    method.upper(), self.base_url + path, headers, payload,
                    self.timeout_seconds)
            except Exception as err:  # network-level failure
                last_error = APIConnectionError("Deskline request did not complete.")
                last_error.__cause__ = err
                if not safe or attempt == self.max_retries:
                    raise last_error
                self.sleep(self._backoff(attempt, None))
                continue
            try:
                return _parse(status, resp_headers, raw)
            except DesklineError as err:
                last_error = err
                if not safe or status not in _RETRYABLE_STATUSES or attempt == self.max_retries:
                    raise
                self.sleep(self._backoff(attempt, resp_headers))
        raise last_error if last_error else RuntimeError("Request failed.")

    def health(self):
        """Service health."""
        return self.request("GET", "/health")

    def dispatch(self, resource, operation, consumer_id=None, **fields):
        """One unified dispatch call for Billbooks."""
        body = self._dispatch_body(resource, operation, consumer_id=consumer_id,
                                   **fields)
        return self.dispatch_raw(body, consumer_id=consumer_id)

    def dispatch_raw(self, body, consumer_id=None):
        return self.request("POST", "/v1/platform/dispatch", body,
                            extra_headers=self._dispatch_headers(consumer_id))

    def for_consumer(self, consumer_id):
        """Bind the client to one end user so calls stay scoped."""
        return BoundBillbooksConsumer(self, consumer_id)

    # Hosted connect and webhooks, shared by every Deskline connector.

    def list_end_users(self):
        return self.request("GET", "/v1/end-users")

    def create_end_user(self, input_data):
        return self.request("POST", "/v1/end-users", dict(input_data))

    def get_end_user(self, end_user_id):
        return self.request("GET", "/v1/end-users/" + urllib.parse.quote(str(end_user_id), safe=""))

    def create_auth_session(self, input_data):
        return self.request("POST", "/v1/auth-sessions", dict(input_data))

    def list_webhook_endpoints(self):
        return self.request("GET", "/v1/webhook-endpoints")

    def create_webhook_endpoint(self, input_data):
        return self.request("POST", "/v1/webhook-endpoints", dict(input_data))

    def list_invoices(self, consumer_id=None, limit=None, cursor=None):
        """List one page of invoices records."""
        return self._client_call("dispatch", self._dispatch_body(
            "invoices", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_invoices(self, consumer_id=None, limit=None):
        """Fetch every invoices record, following cursors."""
        return list(self.iterate_invoices(consumer_id=consumer_id, limit=limit))

    def iterate_invoices(self, consumer_id=None, limit=None):
        """Yield every invoices record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_invoices(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_invoices(self, record_id, consumer_id=None):
        """Get one invoices record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "invoices", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_invoices(self, record, consumer_id=None):
        """Create an invoices record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "invoices", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_invoices(self, record_id, record, consumer_id=None):
        """Update an invoices record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "invoices", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_invoices(self, record_id, consumer_id=None):
        """Void an invoices record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "invoices", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_invoices(self, record_id, consumer_id=None):
        """Delete an invoices record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "invoices", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_invoices(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many invoices records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "invoices", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_estimates(self, consumer_id=None, limit=None, cursor=None):
        """List one page of estimates records."""
        return self._client_call("dispatch", self._dispatch_body(
            "estimates", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_estimates(self, consumer_id=None, limit=None):
        """Fetch every estimates record, following cursors."""
        return list(self.iterate_estimates(consumer_id=consumer_id, limit=limit))

    def iterate_estimates(self, consumer_id=None, limit=None):
        """Yield every estimates record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_estimates(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_estimates(self, record_id, consumer_id=None):
        """Get one estimates record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "estimates", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_estimates(self, record, consumer_id=None):
        """Create an estimates record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "estimates", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_estimates(self, record_id, record, consumer_id=None):
        """Update an estimates record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "estimates", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_estimates(self, record_id, consumer_id=None):
        """Void an estimates record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "estimates", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_estimates(self, record_id, consumer_id=None):
        """Delete an estimates record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "estimates", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_estimates(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many estimates records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "estimates", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_clients(self, consumer_id=None, limit=None, cursor=None):
        """List one page of clients records."""
        return self._client_call("dispatch", self._dispatch_body(
            "clients", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_clients(self, consumer_id=None, limit=None):
        """Fetch every clients record, following cursors."""
        return list(self.iterate_clients(consumer_id=consumer_id, limit=limit))

    def iterate_clients(self, consumer_id=None, limit=None):
        """Yield every clients record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_clients(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_clients(self, record_id, consumer_id=None):
        """Get one clients record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "clients", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_clients(self, record, consumer_id=None):
        """Create a clients record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "clients", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_clients(self, record_id, record, consumer_id=None):
        """Update a clients record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "clients", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_clients(self, record_id, consumer_id=None):
        """Void a clients record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "clients", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_clients(self, record_id, consumer_id=None):
        """Delete a clients record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "clients", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_clients(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many clients records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "clients", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_items(self, consumer_id=None, limit=None, cursor=None):
        """List one page of items records."""
        return self._client_call("dispatch", self._dispatch_body(
            "items", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_items(self, consumer_id=None, limit=None):
        """Fetch every items record, following cursors."""
        return list(self.iterate_items(consumer_id=consumer_id, limit=limit))

    def iterate_items(self, consumer_id=None, limit=None):
        """Yield every items record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_items(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_items(self, record_id, consumer_id=None):
        """Get one items record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "items", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_items(self, record, consumer_id=None):
        """Create an items record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "items", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_items(self, record_id, record, consumer_id=None):
        """Update an items record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "items", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_items(self, record_id, consumer_id=None):
        """Void an items record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "items", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_items(self, record_id, consumer_id=None):
        """Delete an items record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "items", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_items(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many items records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "items", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_expenses(self, consumer_id=None, limit=None, cursor=None):
        """List one page of expenses records."""
        return self._client_call("dispatch", self._dispatch_body(
            "expenses", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_expenses(self, consumer_id=None, limit=None):
        """Fetch every expenses record, following cursors."""
        return list(self.iterate_expenses(consumer_id=consumer_id, limit=limit))

    def iterate_expenses(self, consumer_id=None, limit=None):
        """Yield every expenses record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_expenses(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_expenses(self, record_id, consumer_id=None):
        """Get one expenses record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "expenses", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_expenses(self, record, consumer_id=None):
        """Create an expenses record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "expenses", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_expenses(self, record_id, record, consumer_id=None):
        """Update an expenses record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "expenses", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_expenses(self, record_id, consumer_id=None):
        """Void an expenses record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "expenses", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_expenses(self, record_id, consumer_id=None):
        """Delete an expenses record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "expenses", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_expenses(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many expenses records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "expenses", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_expense_categories(self, consumer_id=None, limit=None, cursor=None):
        """List one page of expense-categories records."""
        return self._client_call("dispatch", self._dispatch_body(
            "expense-categories", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_expense_categories(self, consumer_id=None, limit=None):
        """Fetch every expense-categories record, following cursors."""
        return list(self.iterate_expense_categories(consumer_id=consumer_id, limit=limit))

    def iterate_expense_categories(self, consumer_id=None, limit=None):
        """Yield every expense-categories record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_expense_categories(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_expense_categories(self, record_id, consumer_id=None):
        """Get one expense-categories record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "expense-categories", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_expense_categories(self, record, consumer_id=None):
        """Create an expense-categories record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "expense-categories", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_expense_categories(self, record_id, record, consumer_id=None):
        """Update an expense-categories record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "expense-categories", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_expense_categories(self, record_id, consumer_id=None):
        """Void an expense-categories record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "expense-categories", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_expense_categories(self, record_id, consumer_id=None):
        """Delete an expense-categories record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "expense-categories", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_expense_categories(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many expense-categories records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "expense-categories", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_taxes(self, consumer_id=None, limit=None, cursor=None):
        """List one page of taxes records."""
        return self._client_call("dispatch", self._dispatch_body(
            "taxes", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_taxes(self, consumer_id=None, limit=None):
        """Fetch every taxes record, following cursors."""
        return list(self.iterate_taxes(consumer_id=consumer_id, limit=limit))

    def iterate_taxes(self, consumer_id=None, limit=None):
        """Yield every taxes record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_taxes(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_taxes(self, record_id, consumer_id=None):
        """Get one taxes record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "taxes", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_taxes(self, record, consumer_id=None):
        """Create a taxes record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "taxes", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_taxes(self, record_id, record, consumer_id=None):
        """Update a taxes record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "taxes", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_taxes(self, record_id, consumer_id=None):
        """Void a taxes record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "taxes", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_taxes(self, record_id, consumer_id=None):
        """Delete a taxes record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "taxes", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_taxes(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many taxes records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "taxes", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_account(self, consumer_id=None, limit=None, cursor=None):
        """List one page of account records."""
        return self._client_call("dispatch", self._dispatch_body(
            "account", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_account(self, consumer_id=None, limit=None):
        """Fetch every account record, following cursors."""
        return list(self.iterate_account(consumer_id=consumer_id, limit=limit))

    def iterate_account(self, consumer_id=None, limit=None):
        """Yield every account record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_account(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_account(self, record_id, consumer_id=None):
        """Get one account record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "account", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_account(self, record, consumer_id=None):
        """Create an account record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "account", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_account(self, record_id, record, consumer_id=None):
        """Update an account record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "account", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_account(self, record_id, consumer_id=None):
        """Void an account record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "account", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_account(self, record_id, consumer_id=None):
        """Delete an account record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "account", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_account(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many account records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "account", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)


class BoundBillbooksConsumer:
    """A Billbooks client bound to one end user (consumer)."""

    def __init__(self, client, consumer_id):
        self._client = client
        self._consumer_id = consumer_id

    def _client_call(self, _kind, body, consumer_id=None):
        return self._client.dispatch_raw(body, consumer_id=self._consumer_id)

    def dispatch(self, resource, operation, **fields):
        return self._client.dispatch(resource, operation,
                                     consumer_id=self._consumer_id, **fields)

    def list_invoices(self, limit=None, cursor=None):
        """List one page of invoices records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "invoices", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_invoices(self, limit=None):
        """Fetch every invoices record, following cursors."""
        return list(self.iterate_invoices(limit=limit))

    def iterate_invoices(self, limit=None):
        """Yield every invoices record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_invoices(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_invoices(self, record_id):
        """Get one invoices record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "invoices", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_invoices(self, record):
        """Create an invoices record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "invoices", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_invoices(self, record_id, record):
        """Update an invoices record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "invoices", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_invoices(self, record_id):
        """Void an invoices record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "invoices", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_invoices(self, record_id):
        """Delete an invoices record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "invoices", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_invoices(self, records, item_operation="create"):
        """Run one operation over many invoices records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "invoices", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_estimates(self, limit=None, cursor=None):
        """List one page of estimates records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "estimates", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_estimates(self, limit=None):
        """Fetch every estimates record, following cursors."""
        return list(self.iterate_estimates(limit=limit))

    def iterate_estimates(self, limit=None):
        """Yield every estimates record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_estimates(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_estimates(self, record_id):
        """Get one estimates record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "estimates", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_estimates(self, record):
        """Create an estimates record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "estimates", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_estimates(self, record_id, record):
        """Update an estimates record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "estimates", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_estimates(self, record_id):
        """Void an estimates record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "estimates", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_estimates(self, record_id):
        """Delete an estimates record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "estimates", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_estimates(self, records, item_operation="create"):
        """Run one operation over many estimates records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "estimates", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_clients(self, limit=None, cursor=None):
        """List one page of clients records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "clients", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_clients(self, limit=None):
        """Fetch every clients record, following cursors."""
        return list(self.iterate_clients(limit=limit))

    def iterate_clients(self, limit=None):
        """Yield every clients record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_clients(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_clients(self, record_id):
        """Get one clients record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "clients", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_clients(self, record):
        """Create a clients record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "clients", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_clients(self, record_id, record):
        """Update a clients record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "clients", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_clients(self, record_id):
        """Void a clients record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "clients", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_clients(self, record_id):
        """Delete a clients record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "clients", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_clients(self, records, item_operation="create"):
        """Run one operation over many clients records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "clients", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_items(self, limit=None, cursor=None):
        """List one page of items records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "items", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_items(self, limit=None):
        """Fetch every items record, following cursors."""
        return list(self.iterate_items(limit=limit))

    def iterate_items(self, limit=None):
        """Yield every items record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_items(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_items(self, record_id):
        """Get one items record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "items", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_items(self, record):
        """Create an items record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "items", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_items(self, record_id, record):
        """Update an items record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "items", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_items(self, record_id):
        """Void an items record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "items", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_items(self, record_id):
        """Delete an items record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "items", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_items(self, records, item_operation="create"):
        """Run one operation over many items records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "items", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_expenses(self, limit=None, cursor=None):
        """List one page of expenses records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "expenses", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_expenses(self, limit=None):
        """Fetch every expenses record, following cursors."""
        return list(self.iterate_expenses(limit=limit))

    def iterate_expenses(self, limit=None):
        """Yield every expenses record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_expenses(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_expenses(self, record_id):
        """Get one expenses record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "expenses", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_expenses(self, record):
        """Create an expenses record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "expenses", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_expenses(self, record_id, record):
        """Update an expenses record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "expenses", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_expenses(self, record_id):
        """Void an expenses record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "expenses", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_expenses(self, record_id):
        """Delete an expenses record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "expenses", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_expenses(self, records, item_operation="create"):
        """Run one operation over many expenses records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "expenses", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_expense_categories(self, limit=None, cursor=None):
        """List one page of expense-categories records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "expense-categories", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_expense_categories(self, limit=None):
        """Fetch every expense-categories record, following cursors."""
        return list(self.iterate_expense_categories(limit=limit))

    def iterate_expense_categories(self, limit=None):
        """Yield every expense-categories record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_expense_categories(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_expense_categories(self, record_id):
        """Get one expense-categories record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "expense-categories", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_expense_categories(self, record):
        """Create an expense-categories record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "expense-categories", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_expense_categories(self, record_id, record):
        """Update an expense-categories record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "expense-categories", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_expense_categories(self, record_id):
        """Void an expense-categories record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "expense-categories", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_expense_categories(self, record_id):
        """Delete an expense-categories record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "expense-categories", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_expense_categories(self, records, item_operation="create"):
        """Run one operation over many expense-categories records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "expense-categories", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_taxes(self, limit=None, cursor=None):
        """List one page of taxes records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "taxes", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_taxes(self, limit=None):
        """Fetch every taxes record, following cursors."""
        return list(self.iterate_taxes(limit=limit))

    def iterate_taxes(self, limit=None):
        """Yield every taxes record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_taxes(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_taxes(self, record_id):
        """Get one taxes record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "taxes", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_taxes(self, record):
        """Create a taxes record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "taxes", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_taxes(self, record_id, record):
        """Update a taxes record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "taxes", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_taxes(self, record_id):
        """Void a taxes record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "taxes", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_taxes(self, record_id):
        """Delete a taxes record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "taxes", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_taxes(self, records, item_operation="create"):
        """Run one operation over many taxes records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "taxes", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_account(self, limit=None, cursor=None):
        """List one page of account records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "account", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_account(self, limit=None):
        """Fetch every account record, following cursors."""
        return list(self.iterate_account(limit=limit))

    def iterate_account(self, limit=None):
        """Yield every account record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_account(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_account(self, record_id):
        """Get one account record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "account", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_account(self, record):
        """Create an account record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "account", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_account(self, record_id, record):
        """Update an account record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "account", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_account(self, record_id):
        """Void an account record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "account", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_account(self, record_id):
        """Delete an account record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "account", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_account(self, records, item_operation="create"):
        """Run one operation over many account records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "account", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)


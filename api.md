# Billbooks API reference

All Billbooks calls go through Deskline unified dispatch:

```
POST /v1/platform/dispatch
{ "serviceId": "billbooks", "category": "accounting",
  "resource": "<resource>", "operation": "<operation>",
  "consumerId": "<end user id>", "record": { }, "id": "<record id>",
  "limit": 25, "cursor": "<cursor>", "scopes": ["<resource>:read"] }
```

List responses carry `data` plus a `pagination` block with
`nextCursor` and `hasMore`. Errors use the shared Deskline
envelope: `code`, `message`, `fix`, `guideUrl`, and `details`
with a `requestId`.

## Resources

### invoices

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_invoices(limit=, cursor=), list_all_invoices(), iterate_invoices()` |
| get | `get_invoices(record_id)` |
| create | `create_invoices(record)` |
| update | `update_invoices(record_id, record)` |
| void | `void_invoices(record_id)` |
| delete | `delete_invoices(record_id)` |
| batch | `batch_invoices(records, item_operation=)` |

### estimates

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_estimates(limit=, cursor=), list_all_estimates(), iterate_estimates()` |
| get | `get_estimates(record_id)` |
| create | `create_estimates(record)` |
| update | `update_estimates(record_id, record)` |
| void | `void_estimates(record_id)` |
| delete | `delete_estimates(record_id)` |
| batch | `batch_estimates(records, item_operation=)` |

### clients

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_clients(limit=, cursor=), list_all_clients(), iterate_clients()` |
| get | `get_clients(record_id)` |
| create | `create_clients(record)` |
| update | `update_clients(record_id, record)` |
| void | `void_clients(record_id)` |
| delete | `delete_clients(record_id)` |
| batch | `batch_clients(records, item_operation=)` |

### items

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_items(limit=, cursor=), list_all_items(), iterate_items()` |
| get | `get_items(record_id)` |
| create | `create_items(record)` |
| update | `update_items(record_id, record)` |
| void | `void_items(record_id)` |
| delete | `delete_items(record_id)` |
| batch | `batch_items(records, item_operation=)` |

### expenses

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_expenses(limit=, cursor=), list_all_expenses(), iterate_expenses()` |
| get | `get_expenses(record_id)` |
| create | `create_expenses(record)` |
| update | `update_expenses(record_id, record)` |
| void | `void_expenses(record_id)` |
| delete | `delete_expenses(record_id)` |
| batch | `batch_expenses(records, item_operation=)` |

### expense-categories

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_expense_categories(limit=, cursor=), list_all_expense_categories(), iterate_expense_categories()` |
| get | `get_expense_categories(record_id)` |
| create | `create_expense_categories(record)` |
| update | `update_expense_categories(record_id, record)` |
| void | `void_expense_categories(record_id)` |
| delete | `delete_expense_categories(record_id)` |
| batch | `batch_expense_categories(records, item_operation=)` |

### taxes

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_taxes(limit=, cursor=), list_all_taxes(), iterate_taxes()` |
| get | `get_taxes(record_id)` |
| create | `create_taxes(record)` |
| update | `update_taxes(record_id, record)` |
| void | `void_taxes(record_id)` |
| delete | `delete_taxes(record_id)` |
| batch | `batch_taxes(records, item_operation=)` |

### account

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_account(limit=, cursor=), list_all_account(), iterate_account()` |
| get | `get_account(record_id)` |
| create | `create_account(record)` |
| update | `update_account(record_id, record)` |
| void | `void_account(record_id)` |
| delete | `delete_account(record_id)` |
| batch | `batch_account(records, item_operation=)` |

## Platform endpoints this client also uses

| Endpoint | Purpose |
| --- | --- |
| POST /v1/platform/dispatch | Every resource operation above |
| GET /v1/platform/coverage | Live coverage list for all connectors |
| GET /v1/end-users, POST /v1/end-users | End users for hosted connect |
| POST /v1/auth-sessions | Hosted connect sessions |
| GET /v1/webhook-endpoints, POST /v1/webhook-endpoints | Webhook endpoints |
| GET /health | Service health |

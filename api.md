# Harvest API reference

All Harvest calls go through Deskline unified dispatch:

```
POST /v1/platform/dispatch
{ "serviceId": "harvest", "category": "time-registration",
  "resource": "<resource>", "operation": "<operation>",
  "consumerId": "<end user id>", "record": { }, "id": "<record id>",
  "limit": 25, "cursor": "<cursor>", "scopes": ["<resource>:read"] }
```

List responses carry `data` plus a `pagination` block with
`nextCursor` and `hasMore`. Errors use the shared Deskline
envelope: `code`, `message`, `fix`, `guideUrl`, and `details`
with a `requestId`.

## Resources

### time-entries

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_time_entries(limit=, cursor=), list_all_time_entries(), iterate_time_entries()` |
| get | `get_time_entries(record_id)` |
| create | `create_time_entries(record)` |
| update | `update_time_entries(record_id, record)` |
| void | `void_time_entries(record_id)` |
| delete | `delete_time_entries(record_id)` |
| batch | `batch_time_entries(records, item_operation=)` |

### projects

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_projects(limit=, cursor=), list_all_projects(), iterate_projects()` |
| get | `get_projects(record_id)` |
| create | `create_projects(record)` |
| update | `update_projects(record_id, record)` |
| void | `void_projects(record_id)` |
| delete | `delete_projects(record_id)` |
| batch | `batch_projects(records, item_operation=)` |

### users

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_users(limit=, cursor=), list_all_users(), iterate_users()` |
| get | `get_users(record_id)` |
| create | `create_users(record)` |
| update | `update_users(record_id, record)` |
| void | `void_users(record_id)` |
| delete | `delete_users(record_id)` |
| batch | `batch_users(records, item_operation=)` |

## Platform endpoints this client also uses

| Endpoint | Purpose |
| --- | --- |
| POST /v1/platform/dispatch | Every resource operation above |
| GET /v1/platform/coverage | Live coverage list for all connectors |
| GET /v1/end-users, POST /v1/end-users | End users for hosted connect |
| POST /v1/auth-sessions | Hosted connect sessions |
| GET /v1/webhook-endpoints, POST /v1/webhook-endpoints | Webhook endpoints |
| GET /health | Service health |

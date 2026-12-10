---
page_id: ref-api
summary: Exact supported HTTP and API boundaries, authentication, error, pagination, and rate-limit behavior.
content_type: landing
owner: platform-api
source_of_truth:
  - current API routers, schema, and authorization implementation
applicability: current
lifecycle: active
---

# API reference

The supported public boundaries currently include:

- analytics GraphQL at `POST /graphql`;
- Customer Push ingestion at `/api/v1/external-ingest/*`;
- Customer Push administration at `/api/v1/admin/customer-push/*`;
- provider webhook receivers at `/api/v1/webhooks/*`;
- deployment-specific product and administration routes documented by their owning task guides.

- [Authentication and authorization](authentication.md)
- [Errors, pagination, and rate limits](errors-pagination-rate-limits.md)

## Response encoding

Updated 2026-12-10. API responses use Go float spelling: 1.0 is written 1, and exponent forms follow Go `encoding/json`. The values are unchanged. On routes written by `policy.WriteJSON`, a NaN or infinite float is written as `null` and the route returns 200 where it returned 500 before. Stored hash inputs (hashform v1) are unchanged.

A route appearing in source does not by itself make it a supported customer API. This reference includes only boundaries with an approved reader task and contract.

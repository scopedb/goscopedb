# Changelog

All significant changes to the ScopeDB Go SDK are documented in this file.

## Unreleased

## v0.13.0 (2027-01-02)

### Breaking Changes

* Remove `Error.ServerRetryable`. Use `Error.Retryable` for retry decisions and `Error.RetryAfter` for the minimum delay. See [Upgrade from 0.12 to 0.13](docs/migration-0.13.md).

### Bug Fixes

* Classify HTTP 413 `payload_too_large` as a rejected append. Reduce the batch size before resubmitting.
* Mark interrupted statement reads, cancellation requests, Catalog reads, and previews as retryable. Suppress retries for malformed HTTP errors and writes with unknown outcomes.

## v0.12.0 (2026-12-22)

### New Features

* Add `MarshalAppendRow` to encode a Go value as one JSON object using the same rules as `AppendStream.Send` and `AppendStream.TrySend`, for preparing `Table.AppendNDJSON` input, including explicit float tokens for large float values.

### Bug Fixes

* Encode finite `float64` and `float32` row values with magnitude above `2^54` and below `1e21` with an explicit fractional digit so ScopeDB parses them as FLOAT tokens instead of signed 64-bit integers, which rejected the whole batch.

### Improvements

* Poll active statements in `StatementHandle.Wait(ctx)` immediately after server long-polls instead of unconditionally backing off up to 1 second, while enforcing a 100 ms minimum interval when the server replies quickly.

## v0.11.0 (2026-12-09)

### Breaking Changes

* Require the modern `{"error": {"code", "message", "details?"}}` HTTP error envelope and remove legacy `AppendRowError`, `AppendErrorDetails.RowErrors`, `AppendErrorDetails.RowErrorsTruncated`, `AppendLastFailure.RowErrors`, and `AppendLastFailure.RowErrorsTruncated`. Inspect `Error.Code`, `Error.Message`, and `Error.Details` instead. See [Upgrade from 0.10 to 0.11](docs/migration-0.11.md#require-the-modern-error-envelope).
* Remove legacy `"log"` string shorthand compatibility in `CatalogColumnIndex.UnmarshalJSON`; omit `analyzer` or pass `null`/`{}` for the default analyzer, or `{"patterns": [...]}` for custom patterns. See [Upgrade from 0.10 to 0.11](docs/migration-0.11.md#remove-the-log-analyzer-shorthand).
* Remove legacy full-snapshot decoding from `StatementHandle.Cancel(ctx)`; call `Refresh(ctx)` or `Wait(ctx)` after `Cancel(ctx)` to fetch full terminal details. See [Upgrade from 0.10 to 0.11](docs/migration-0.11.md#handle-the-slim-cancel-result).
* Disable automatic HTTP redirect following on SDK-owned `http.Client` instances so mutations cannot silently replay across hops. See [Upgrade from 0.10 to 0.11](docs/migration-0.11.md#supply-your-own-redirect-policy-when-needed).

### New Features

* Add defensively validated optional error helpers `Error.StatementTimeout()` (`StatementTimeoutDetails`), `Error.DiagnosticAnnotations()` (`DiagnosticAnnotation`), `Error.IsConditionNotMatch()`, `Error.IsConflict()`, and advisory `Error.IsTransient()`.

### Bug Fixes

* Mark validated HTTP `429` catalog mutation errors as `Retryable` (unless vetoed by `retryable: false`).
* Accept modern `401 unauthorized` and `403 forbidden` HTTP error responses instead of classifying `unauthorized` as an invalid error envelope.

### Improvements

* Add `StatementErrorCodeForbidden` (`"forbidden"`) for statement authorization failures.
* Send bodyless `POST` requests on statement cancellation and stop sending the legacy `X-ScopeDB-Uncompressed-Content-Length` header.

## v0.10.0 (2026-12-09)

### Breaking Changes

* Change `StatementHandle.Cancel(ctx)` to return `(*StatementCancelResult, error)` (`ID` and terminal `Status`) instead of `(*StatementSnapshot, error)`, and leave `StatementHandle.Snapshot()` nil after `Submit` when the server returns a chunked result manifest until `Refresh(ctx)` or `Wait(ctx)` fetches the chunks. Call `Wait(ctx)` or `Refresh(ctx)` after `Cancel(ctx)` when you need the full `ResultSet` or `StatementErrorDetails`. See [Upgrade from 0.9 to 0.10](docs/migration-0.10.md#statement-cancellation-and-chunked-results).
* Change statement identifiers from `uuid.UUID` to `string` in `StatementSnapshot.ID`, `StatementHandle.ID()`, `Client.StatementHandle(id)`, and `Error.StatementID`. Restricted API keys identify statements as `<statement-uuid>.<ownership-tag>`, which are not UUIDs; treat the identifier as an opaque server token and pass it back unchanged. See [Upgrade from 0.9 to 0.10](docs/migration-0.10.md#opaque-statement-identifiers).

### New Features

* Add `Table.Stats(ctx)` to read a table's row count and compressed and uncompressed storage sizes in bytes.
* Support ScopeDB chunked statement result delivery in `StatementHandle.Refresh(ctx)` and `StatementHandle.Wait(ctx)` (`delivery: "chunked"`), fetching result chunks transparently when hydrating terminal results.

### Improvements

* Send `X-ScopeDB-Client: goscopedb/<version>` on every request.

## v0.9.0 (2026-12-05)

### Breaking Changes

* Remove `Statement.ID`. ScopeDB assigns statement IDs on submission, so failed `Statement.Submit` calls leave `Error.StatementID` nil; post-submission errors and `StatementHandle.ID` retain the server-assigned ID. Only validated HTTP 429 admission refusals remain retryable on submission; reconcile possible side effects before replaying other submission failures. See [Upgrade from 0.8 to 0.9](docs/migration-0.9.md#statement-identifiers-and-submission-recovery).
* Change `CatalogColumnIndex.Analyzer` from `string` to `*CatalogSearchAnalyzer`. Leave `Analyzer` nil for the server's default tokenization patterns, or set `CatalogSearchAnalyzer.Patterns` for custom regular-expression rules. Typed reads normalize `null`, `{}`, and legacy `"log"` to `nil`, and omit `analyzer` on `Apply`. See [Catalog search index analyzers](docs/migration-0.9.md#catalog-search-index-analyzers).

### Bug Fixes

* Require HTTP 200 or 202 on Statement submission and HTTP 200 on Statement refresh and cancellation, routing unexpected 2xx statuses through response error handling.

## v0.8.0 (2026-11-02)

### Breaking Changes

* Remove `Statement.MaxEstimated`, which no longer has a server-side equivalent. Replace the old Statement failure constants with `StatementErrorCodeBadRequest`, `StatementErrorCodeInternalServerError`, and `StatementErrorCodeTimeout`. See [Statement migration](docs/migration-0.8.md#statement-recovery-and-diagnostics).
* Rename Catalog `ETag` / `IfMatch` to `Version` / `ExpectedVersion` and expose mutation certainty through `Error.CatalogOutcome` while preserving server error codes. See [Upgrade from 0.7 to 0.8](docs/migration-0.8.md).
* Replace `AppendState` with `AppendOutcome` (`Succeeded`, `Failed`, `Ambiguous`), rename `RetryUnknown` and unknown counters to `RetryAmbiguous` and ambiguous counters, and rename delivery outcomes to `AppendDeliverySucceeded` / `AppendDeliveryAmbiguous`. Outcome string/JSON values remain `committed`, `rejected`, and `unknown`; delivery outcome strings become `succeeded` and `ambiguous`.
* Retry remote Append failures automatically only for valid HTTP 429 rejections. Client timeouts with ambiguous outcomes are no longer replayed even when `RetryAmbiguous` is enabled; known-unsent temporary connection failures remain safe to retry.
* Require Go 1.27.3 or later to include its `crypto/x509` security update. Upgrade the Go toolchain before updating the SDK.

### Bug Fixes

* Honor explicit retry refusal at either error-envelope level even when another hint permits retry or other diagnostic fields are malformed. Such failures cannot trigger Append stream replay or mark Statement submission as retryable against the server's refusal.
* Reject malformed Statement result row counts, column counts, and wire cell types before caching a successful terminal observation, so the same handle can fetch a valid result after an invalid response. Value conversion remains deferred until reading rows.
* Preserve HTTP status, request ID, and retry delay when a custom redirect policy rejects Catalog requests or Statement refresh/cancellation requests.
* Send `Statement.MaxElapsed` as `timeout_seconds` so current servers enforce the configured elapsed time limit instead of silently using the default. Request JSON results through the `format` query parameter on submission.
* Accept Append HTTP 200 acknowledgements containing only `num_rows_inserted`. Use valid error envelopes and HTTP status to classify outcomes; malformed responses, including bodyless or truncated HTTP 429 responses, and all HTTP 5xx errors remain ambiguous. Expose the server's retry hint on `Error.ServerRetryable`.
* Limit HTTP error bodies and Append acknowledgements to 64 KiB and discard oversized diagnostics instead of retaining them in errors or stream statistics. `ErrResponseTooLarge` identifies overflow while HTTP metadata and conservative write-outcome classification remain available.
* Preserve `Error.StatementID` for statement recovery and stop marking `Query`/`Execute` failures as retryable after submission. Resume waiting on that ID instead of submitting another execution. Lost, interrupted, or malformed submission acknowledgements and unstructured gateway errors report `statement_submission_outcome_unknown`, and only valid HTTP 429 admission refusals remain retryable on submission; original causes and HTTP diagnostics remain available.
* Prefer a cached terminal Statement observation over a late in-flight request failure, so concurrent cancellation, completion, or statement failure is not hidden by an older polling or cancellation error.

### Improvements

* Decode Statement result rows once and reuse them across snapshots and conversions, avoiding repeated JSON decoding. `RawRows` returns an independent copy that callers can modify.
* Reuse prepared Append stream batches across retries, avoiding repeated request encoding and compression.
* Reuse zstd and gzip compression state to reduce allocations when sending Statements and Append requests.
* Keep up to 100 idle HTTP/1.1 connections per host in the default SDK transport, avoiding connection churn between concurrent request bursts.

## v0.7.1 (2026-10-26)

### Bug Fixes

* Allow append streams with `RetryUnknown` enabled to replay attempt timeouts within their existing retry count and delivery deadline. Cancellation remains terminal, and timeout errors retain their unknown outcome and non-retryable classification for callers that have not opted in.
* Classify connection failures before dispatch and HTTP 429 responses without ingest details as rejected appends. Streams can retry temporary failures safely; certificate verification errors and cancellation remain terminal. Missing outcomes after dispatch, including unstructured HTTP 503 responses, remain unknown.

## v0.7.0 (2026-10-23)

### Breaking Changes

* Require Go 1.26 or later. Upgrade the Go toolchain before updating the SDK.
* `AppendStreamOptions.AttemptTimeout` now takes `*time.Duration`. Omit it to inherit the client write timeout, use `new(duration)` with a positive duration to override it, or use `new(time.Duration)` to disable the per-attempt limit.
* Direct table appends now have a default 30-second HTTP attempt timeout, including response-body reads. Set `Config.WriteTimeout` to `new(time.Duration)` to disable the SDK limit; caller context deadlines and HTTP-client timeouts still apply. The same setting bounds Catalog mutations and dry runs.
* Replace partial Statement accessors and `StatementCancelResult` with complete `StatementSnapshot` values from `Snapshot`, `Refresh`, and `Cancel`. Confirmed cancellation is identifiable through `ErrStatementCancelled`.
* Replace `Statement.ExecTimeout` with `MaxElapsed` and `MaxEstimated` duration fields. Statement failures expose native codes through `Error.Code` and the string-backed `StatementErrorDetails.Code`. Replace prepare/execute error constants with `StatementErrorCodeFailed`; timeout and heartbeat string values now use the `statement_` prefix, and row/scan limit constants have been removed.
* Replace paginated Catalog APIs and table descriptions with complete declarative definitions. Use `Table.Catalog().Get` and `Delete` instead of `Table.Describe` and `Drop`, preserving ETags and explicitly authorizing destructive changes. Typed reads reject unknown fields; use `Raw()` for forward-compatible round trips.
* Rename append outcome fields from `AppendState` to `Status` and serialize them as `status`. Remove the historical `u_int` data type spelling; use `uint`.
* Remove the legacy transform Ingest stream API. Use table append APIs and transform rows in the producer. The [v0.6 to v0.7 migration guide](docs/migration-0.7.md) covers all API replacements and write behavior changes.

### New Features

* Add complete Catalog replacements and deletion with dry-run, ETags, conditional updates, views, computed columns, and explicit destructive-change authorization. Preserve structured error codes/details, including through append retries and `Stats().LastFailure`, and statement compute seconds.
* Add `Config.WriteTimeout` (`*time.Duration`): nil uses 30 seconds, zero disables the limit, and a positive duration overrides it. Client interruptions expose `Error.WriteDetails` with a `timeout` or `cancelled` reason and an `unknown` outcome while preserving error kinds, causes, and HTTP diagnostics. Catalog dry runs use the same timeout without reporting an unknown commit.
* Add configurable append retries and a five-minute default delivery budget per dispatched batch. Confirmed temporary rejections remain retryable by default. `RetryUnknown` explicitly opts into replaying other transient unknown outcomes, which may duplicate rows; client timeouts and cancellations are never retried. Direct `AppendNDJSON` remains a single SDK attempt.

### Bug Fixes

* Make Statement handles safe for concurrent waiting, refresh, cancellation, and local snapshots. Late responses cannot replace a terminal result, and snapshots do not share mutable fields with the cache.
* Preserve FIFO order for streaming write byte-budget waiters so newer or smaller records cannot starve an older blocked producer.

### Improvements

* Validate result row widths and identify failing rows and columns in decoding errors. Integer results retain their full `int64` and `uint64` ranges.
* The bulk append example imports NDJSON from standard input with bounded memory and reports partial writes.
* `AppendStream` now targets 4 MiB per batch by default; the maximum configurable target and uncompressed request limit remain 8 MiB.

## v0.6.3 (2026-08-26)

### Improvements

* Direct `AppendNDJSON` requests now use the client's configured compression and reject uncompressed bodies over 8 MiB.

## v0.6.2 (2026-08-22)

### Breaking Changes

* Moved the module from `github.com/scopedb/scopedb-sdk/go` to `github.com/scopedb/goscopedb`. Applications must update their import path.

### Improvements

* `AppendStream` now caps each uncompressed NDJSON request at 8 MiB.

## v0.6.1 (2026-08-20)

### Improvements

* `AppendStream` request batches now use the client's configured compression, which defaults to zstd. Direct `AppendNDJSON` requests remain identity-encoded.

## v0.6.0 (2026-08-08)

### Breaking Changes

* Redesigned `NewClient` to accept `Config` by value and return `(*Client, error)`; invalid endpoints now fail during construction.
* Replaced the old data cable API with bounded `AppendStream` and `IngestStream` write paths.
* Redesigned asynchronous statements around `StatementHandle.ID`, optional `LastStatus`, value-returning `Status`, and `Wait`, while retaining optional caller-provided IDs through `Statement.ID`.
* Removed public result-format configuration; query results use the supported JSON wire format internally.
* Replaced table schema discovery with `Table.Describe`, which returns the complete REST catalog resource.
* Renamed the table helper's destination field from `Table` to `Name`.

### New Features

* Added `Client.Query` and expanded result conversion with `RawRows`, `ToObjects`, and `First` alongside `ToValues`.
* Added structured statement failure details, complete pruning progress, and complete cancellation results.
* Added paged and lazy-iterator REST catalog APIs for databases, schemas, and tables.
* Added direct raw NDJSON table append through `Table.AppendNDJSON`, with committed, rejected, and unknown outcomes.
* Added bounded concurrent `AppendStream` batching with strict and continue failure policies, local admission backpressure, delivery reports, and lifetime statistics.
* Added bounded sequential `IngestStream` batching for transform-oriented JSON ingest.
* Added finite, configurable per-attempt timeouts to both background write streams.
* Added caller-provided HTTP client support while preserving caller ownership.
* Added structured API errors with HTTP status, request ID, retry metadata, append details, and wrapped causes.

### Bug Fixes

* Added the missing binary and null data type constants.
* Fixed `ResultSet.ToValues` conversion for binary and interval columns.
* Fixed result field decoding for the `data_type` wire field.
* Fixed statement polling and terminal failure propagation.
* Fixed cancellation races so cached finished status does not hide the result from `Wait`.
* Prevented blocked `IngestStream` producers from being admitted after a terminal batch failure.
* Preserved configured endpoint base paths and percent-encoded individual REST resource identifiers.
* Kept REST and ScopeQL table destinations aligned when only a database is configured.

## v0.5.0 (2026-04-23)

### Breaking Changes

* POST requests now use `zstd` compression by default. Set `Compression: scopedb.CompressionGzip` when talking to older ScopeDB deployments that do not support `zstd` yet.

## v0.4.0 (2026-04-22)

### Bug Fixes

* Added API key client configuration support for authenticated requests.

## v0.3.0 (2025-07-03)

### Breaking Changes

* Reworked the Go SDK to catch up with the latest ScopeDB APIs.
* Updated the statement lifecycle API to follow the latest server changes.
* Renamed task-related APIs to job-related APIs.
* Renamed variant-related APIs to `any`.
* Renamed `VariantBatchCable` to `RawDataBatchCable`.
* `ArrowBatchCable` now takes ownership of Arrow batches.
* Removed the inaccurate `nanos_to_finish` progress field from statement responses.

### New Features

* Added `ResultSet.ToValues`.
* Added the `Table` helper.
* Improved statement response handling.

### Bug Fixes

* Fixed array aliasing between goroutines in concurrent code paths.

### Improvements

* Improved error handling.
* Caught up new response and schema types from ScopeDB.

## v0.2.6 (2025-03-04)

### New Features

* Added support for caller-provided statement IDs.

## v0.2.5 (2025-02-11)

### New Features

* Added the `X-ScopeDB-Uncompressed-Content-Length` header for POST requests.

## v0.2.4 (2025-01-22)

### New Features

* Added support for `exec_timeout`.
* Added support for gzip-compressed requests.

### Bug Fixes

* Fixed a typo in `StatementStatus`.

## v0.2.3 (2025-01-10)

### New Features

* Added richer error types and cancel responses.

## v0.2.2 (2025-01-04)

### New Features

* Added statement cancellation and progress APIs.
* Added support for ingest formats.

### Improvements

* The client now respects caller-provided context timeouts.

## v0.2.1 (2024-11-30)

### Breaking Changes

* Dropped ingest channel helper functions.

## v0.2.0 (2024-11-27)

### New Features

* Added support for the ingest v2 one-for-all API.

## v0.1.0 (2024-11-20)

### New Features

* Initial release of the ScopeDB Go SDK.

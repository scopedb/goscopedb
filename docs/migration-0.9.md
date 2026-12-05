# Upgrade from 0.8 to 0.9

This guide covers breaking changes after v0.8.0. Existing applications upgrading from earlier releases should first follow [Upgrade from 0.7 to 0.8](migration-0.8.md) and [Upgrade from 0.6 to 0.7](migration-0.7.md).

## Statement identifiers and submission recovery

ScopeDB assigns each statement ID when accepting a submission and ignores caller-supplied identifiers. Remove `Statement.ID` assignments and read the server-assigned identifier from `StatementHandle.ID()` after `Submit` succeeds.

| In v0.8                                     | After v0.8                                                                         |
| ------------------------------------------- | ---------------------------------------------------------------------------------- |
| `statement.ID = new(id)`                    | Removed; ScopeDB assigns the ID and returns it on `StatementHandle.ID()`           |
| `Error.StatementID` when `Submit` fails     | `nil`; only post-submission failures carry the server-assigned `StatementID`       |
| Replaying lost submissions using a known ID | Reconcile side effects before replaying a write unless `Error.Retryable` is true   |

If `Statement.Submit` (or the submission step of `Statement.Execute` or `Client.Query`) fails before receiving a valid status snapshot, `Error.StatementID` is nil. Only validated HTTP 429 admission refusals report `Error.Retryable == true`; transport failures, timeouts, and HTTP 5xx or malformed responses leave acceptance uncertain.

Once `Submit` succeeds, `StatementHandle.ID()` and post-submission failures from `Statement.Execute`, `Client.Query`, `StatementHandle.Refresh`, `StatementHandle.Wait`, or `StatementHandle.Cancel` retain the server-assigned `StatementID` so you can inspect or resume waiting with `Client.StatementHandle(id)`. See [statement recovery](errors.md#statements).

## Catalog search index analyzers

`CatalogColumnIndex.Analyzer` changes from `string` to `*CatalogSearchAnalyzer` to support custom regular-expression tokenization rules while omitting `analyzer` for server defaults.

| In v0.8                                     | After v0.8                                                           |
| ------------------------------------------- | -------------------------------------------------------------------- |
| `Analyzer: ""` or `Analyzer: "log"`         | `Analyzer: nil` (omitted when marshaling `Apply` requests)           |
| Raw JSON workarounds for custom regex rules | `Analyzer: &scopedb.CatalogSearchAnalyzer{Patterns: []string{...}}`  |

Leave `Analyzer` nil to use the server's default tokenization patterns. Set `CatalogSearchAnalyzer{Patterns: []string{...}}` to specify custom regular-expression patterns, or pass a non-nil empty slice `[]string{}` to disable token extraction:

```go
defaultSearch := scopedb.CatalogColumn{
	Name:     "message",
	DataType: scopedb.StringDataType,
	Indexes: []scopedb.CatalogColumnIndex{
		{Type: "search"},
	},
}

customSearch := scopedb.CatalogColumnIndex{
	Type: "search",
	Analyzer: &scopedb.CatalogSearchAnalyzer{
		Patterns: []string{`[A-Za-z0-9_]+`, `req-[0-9]+`},
	},
}
```

Typed catalog reads normalize omitted `analyzer`, `null`, `{}`, and legacy `"log"` values to `nil`, and reject unknown analyzer strings, unknown fields, and non-string patterns. Use `Raw()` when preserving catalog definitions with fields unknown to this SDK.

# Upgrade from 0.10 to 0.11

This guide covers changes from v0.10.0 to v0.11.0. Existing applications upgrading from earlier releases should first follow [Upgrade from 0.9 to 0.10](migration-0.10.md).

## Require the modern error envelope

HTTP errors must use the modern `{"error": {"code", "message", "details?"}}` envelope. Legacy unwrapped error objects are no longer classified from their fields, and the per-row diagnostics carried by legacy append errors are removed. Read the server code and structured details from the returned error instead of any legacy append detail fields:

```go
if scopeErr, ok := errors.AsType[*scopedb.Error](err); ok {
	fmt.Println(scopeErr.Code, scopeErr.Message)
}
```

Modern `401 unauthorized` and `403 forbidden` responses are accepted as definite rejections. A response whose code does not match its HTTP status is treated as invalid: appends report an ambiguous outcome rather than a definite failure.

## Remove the "log" analyzer shorthand

`CatalogColumnIndex` no longer accepts the legacy `"analyzer": "log"` string. Omit `analyzer` (or pass `null`/`{}`) for the default analyzer, or pass an object with `patterns` for a custom search analyzer:

```go
index := scopedb.CatalogColumnIndex{
	Type: "search",
	// Analyzer omitted for the default analyzer, or:
	Analyzer: &scopedb.CatalogSearchAnalyzer{Patterns: []string{"[A-Za-z0-9_]+"}},
}
```

Definitions saved with the string shorthand fail to decode; rewrite them in the object form before upgrading.

## Handle the slim cancel result

`StatementHandle.Cancel(ctx)` no longer decodes a full terminal snapshot from the cancel response, because the server returns only the terminal outcome (`StatementCancelResult` with `ID` and `Status`). If cancellation races with completion or failure, call `Refresh(ctx)` or `Wait(ctx)` afterwards to fetch the full `ResultSet` or failure details:

```go
cancel, err := handle.Cancel(cancelCtx)
if err != nil {
	return err
}
if cancel.Status != scopedb.StatementStatusCancelled {
	result, err := handle.Wait(ctx)
	if err != nil {
		return err
	}
	fmt.Println(result.TotalRows)
}
```

## Supply your own redirect policy when needed

The SDK-owned HTTP client no longer follows redirects, so a mutation cannot silently replay across hops. A caller-supplied `Config.HTTPClient` keeps its own redirect policy unchanged. If you supply a client and want the same protection, set its `CheckRedirect` to return `http.ErrUseLastResponse`:

```go
client, err := scopedb.NewClient(scopedb.Config{
	HTTPClient: &http.Client{
		Transport:      transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	},
})
```

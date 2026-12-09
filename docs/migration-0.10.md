# Upgrade from 0.9 to 0.10

This guide covers changes from v0.9.0 to v0.10.0. Existing applications upgrading from earlier releases should first follow [Upgrade from 0.8 to 0.9](migration-0.9.md).

## Opaque statement identifiers

Statement identifiers are opaque strings rather than UUIDs. The server still assigns a UUID to each statement, but an API key restricted to selected tables returns `<statement-uuid>.<ownership-tag>` so that the proxy can verify the statement belongs to the key. A UUID-typed identifier rejects that value while decoding the response, so every statement call fails, including submission.

| In v0.9                                    | In v0.10                            |
| ------------------------------------------ | ----------------------------------- |
| `StatementHandle.ID()` returns `uuid.UUID` | `string`                            |
| `client.StatementHandle(id uuid.UUID)`     | `client.StatementHandle(id string)` |
| `StatementSnapshot.ID` is a `uuid.UUID`    | `string`                            |
| `Error.StatementID` is a `*uuid.UUID`      | `*string`                           |

Store and pass the identifier back unchanged. Submission returns it, and refresh, cancellation, and resume take it back unchanged, so responses are the only source of this string:

```go
handle, err := client.Statement("SELECT 1 AS ready").Submit(ctx)
if err != nil {
	return err
}
id := handle.ID()
// Later, in another process:
result, err := client.StatementHandle(id).Wait(ctx) // Handle is created without a request.
if err != nil {
	return err
}
fmt.Println(result.TotalRows)
```

Recovering from a failed query keeps working with the new type, because `Error.StatementID` remains a pointer so that a failed submission stays distinguishable from a known identifier:

```go
if scopeErr, ok := errors.AsType[*scopedb.Error](err); ok && scopeErr.StatementID != nil {
	result, err := client.StatementHandle(*scopeErr.StatementID).Wait(recoveryCtx)
	if err != nil {
		return err
	}
	fmt.Println(result.TotalRows)
}
```

Code that parsed the identifier to inspect or log parts of it should key on the string instead. If you must recover the server-assigned UUID, split on the first `.` and parse that part:

```go
kernelID, _, _ := strings.Cut(handle.ID(), ".")
id, err := uuid.Parse(kernelID)
```

This split is only informational: pass the complete identifier from `handle.ID()` or `Error.StatementID` back to the SDK. A restricted key presents only its own statements, so an identifier accepted by `Client.StatementHandle` always belongs to the key that created it.

See [statement recovery](errors.md#statements) for submission and polling contracts.

## Statement cancellation and chunked results

`StatementHandle.Cancel(ctx)` now returns `*StatementCancelResult` with `ID` and terminal `Status` instead of `*StatementSnapshot`. Call `Wait(ctx)` or `Refresh(ctx)` when cancellation races with completion or failure and you need the full `ResultSet` or `StatementErrorDetails`.

| In v0.9                                                | In v0.10                                                                                                   |
| ------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------- |
| `Cancel(ctx)` returns `*StatementSnapshot`             | `*StatementCancelResult` (`ID`, `Status`); use `Wait(ctx)` or `Refresh(ctx)` for `ResultSet` or `Error`    |
| `Submit(ctx)` always caches `Snapshot()` on completion | `Snapshot()` remains `nil` for chunked result manifests until `Refresh(ctx)` or `Wait(ctx)` fetches chunks |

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

When a submitted statement finishes with a chunked result manifest, `StatementHandle.Snapshot()` remains `nil` until `Refresh(ctx)` or `Wait(ctx)` fetches the result chunks. `Statement.Execute(ctx)` and `Client.Query(ctx, scopeql)` hydrate chunked results automatically before returning.

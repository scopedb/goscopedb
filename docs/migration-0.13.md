# Upgrade from 0.12 to 0.13

Replace checks of `Error.ServerRetryable` with `Error.Retryable` and honor `Error.RetryAfter` when scheduling the next attempt. The SDK uses the operation, HTTP status, and error code to determine [retry safety](errors.md). An ambiguous write requires reconciliation before you replay it.

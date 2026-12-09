/*
 * Copyright 2024 ScopeDB, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package scopedb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"time"
)

// ErrResponseTooLarge means an HTTP error body, Append acknowledgement, or
// table stats response exceeded the 64 KiB read limit. The body is discarded.
var ErrResponseTooLarge = errors.New("response body exceeds the 64 KiB limit")

// ErrorKind identifies the operation-level category of a ScopeDB error.
type ErrorKind string

const (
	// ErrorKindUnexpected is an error that has no more specific classification.
	ErrorKindUnexpected ErrorKind = "Unexpected"
	// ErrorKindConfigInvalid indicates invalid client configuration or arguments.
	ErrorKindConfigInvalid ErrorKind = "ConfigInvalid"
	// ErrorKindStatementFailed indicates a failed or cancelled statement.
	ErrorKindStatementFailed ErrorKind = "StatementFailed"
	// ErrorKindCatalogFailed indicates a catalog request failure or unknown commit outcome.
	ErrorKindCatalogFailed ErrorKind = "CatalogFailed"
	// ErrorKindAppendRowsFailed indicates a rejected append or an unknown commit outcome.
	ErrorKindAppendRowsFailed ErrorKind = "AppendRowsFailed"
)

// WriteErrorReason identifies why a write attempt was interrupted.
type WriteErrorReason string

const (
	// WriteErrorReasonTimeout means a client or transport deadline expired.
	WriteErrorReasonTimeout WriteErrorReason = "timeout"
	// WriteErrorReasonCancelled means the caller cancelled an in-flight write.
	WriteErrorReasonCancelled WriteErrorReason = "cancelled"
)

// WriteErrorDetails describes an interrupted write. An unknown outcome may have
// committed; replay requires explicit acceptance of possible duplicates.
type WriteErrorDetails struct {
	Reason  WriteErrorReason `json:"reason"`
	Outcome AppendOutcome    `json:"outcome"`
}

// CatalogMutationOutcome describes whether a failed Catalog mutation committed.
type CatalogMutationOutcome string

const (
	// CatalogMutationRejected means the server rejected the mutation.
	CatalogMutationRejected CatalogMutationOutcome = "rejected"
	// CatalogMutationUnknown means the mutation may have committed.
	CatalogMutationUnknown CatalogMutationOutcome = "unknown"
)

// Error represents a ScopeDB client or API error.
type Error struct {
	// Details preserves code-specific HTTP or statement error information from the server.
	Details json.RawMessage
	Kind    ErrorKind
	// Code is the server error code, when provided, or an SDK outcome-unknown
	// code when a Statement submission could not be confirmed.
	// Unknown server codes are retained.
	Code       string
	Message    string
	HTTPStatus int
	RequestID  string
	RetryAfter time.Duration
	// ServerRetryable preserves the server hint independently of safe replay policy.
	// A valid false hint at either envelope level takes precedence over true,
	// even when other diagnostic fields are malformed.
	ServerRetryable *bool
	// CatalogOutcome is empty for reads, dry runs, and local validation failures.
	CatalogOutcome CatalogMutationOutcome
	// Retryable classifies temporary failures. After successful submission,
	// Query and Execute return false because replay would submit another statement.
	Retryable     bool
	AppendDetails *AppendErrorDetails
	// WriteDetails identifies a client or transport timeout or cancellation.
	// Outcome distinguishes an unsent append from a potentially committed write.
	// Existing error kinds, causes, and HTTP diagnostics remain available.
	WriteDetails *WriteErrorDetails
	// StatementID identifies the statement on post-submission failures when known.
	// It is nil when Submit fails before receiving a valid server snapshot.
	StatementID *string
	// StatementDetails contains the structured server failure for a failed
	// statement, when available.
	StatementDetails *StatementErrorDetails

	cause error
}

// StatementTimeoutCause identifies why a statement terminated with statement_timeout.
type StatementTimeoutCause string

const (
	// StatementTimeoutCauseQueued means the statement expired in the pending queue before execution started.
	StatementTimeoutCauseQueued StatementTimeoutCause = "queued"
	// StatementTimeoutCauseRunning means the deadline expired after execution began.
	StatementTimeoutCauseRunning StatementTimeoutCause = "running"
	// StatementTimeoutCauseEstimatedExceeded means execution aborted early because the adaptive estimate exceeded the timeout.
	StatementTimeoutCauseEstimatedExceeded StatementTimeoutCause = "estimated"
	// StatementTimeoutCauseUnknown means the server omitted or returned an unrecognized cause.
	StatementTimeoutCauseUnknown StatementTimeoutCause = "unknown"
)

// StatementTimeoutDetails holds parsed timeout diagnostics from a terminal statement_timeout failure.
type StatementTimeoutDetails struct {
	Timeout   time.Duration
	Estimated *time.Duration
	Cause     StatementTimeoutCause
}

// DiagnosticAnnotation locates a UTF-8 byte span in a submitted ScopeQL statement.
type DiagnosticAnnotation struct {
	Start   int
	End     int
	Message string
}

// Error returns the human-readable error message.
func (e *Error) Error() string {
	return e.Message
}

// Unwrap returns the transport, decoding, or configuration error that caused this error.
func (e *Error) Unwrap() error {
	return e.cause
}

// IsConditionNotMatch reports whether a caller-supplied precondition failed (HTTP 412 precondition_failed).
func (e *Error) IsConditionNotMatch() bool {
	return e != nil && (e.HTTPStatus == http.StatusPreconditionFailed || e.Code == "precondition_failed")
}

// IsConflict reports whether the server reported a state conflict (HTTP 409 conflict).
func (e *Error) IsConflict() bool {
	return e != nil && (e.HTTPStatus == http.StatusConflict || e.Code == "conflict")
}

// IsTransient reports whether the underlying failure condition is transient (advisory).
// A transient failure on an ambiguous mutation is not automatically safe to replay;
// check Retryable and AppendDetails/CatalogOutcome before repeating the same call.
func (e *Error) IsTransient() bool {
	if e == nil {
		return false
	}
	return e.Retryable || e.HTTPStatus == http.StatusRequestTimeout || e.HTTPStatus == http.StatusTooManyRequests || e.HTTPStatus >= 500 || e.WriteDetails != nil
}

// StatementTimeout parses structured timeout diagnostics from a terminal statement_timeout failure.
// Returns (nil, false) for non-timeout failures, client wait timeouts, or malformed details.
func (e *Error) StatementTimeout() (*StatementTimeoutDetails, bool) {
	if e == nil || e.StatementDetails == nil || e.StatementDetails.Code != StatementErrorCodeTimeout || len(e.StatementDetails.Details) == 0 {
		return nil, false
	}
	var raw struct {
		TimeoutSeconds   *float64 `json:"timeout_seconds"`
		EstimatedSeconds *float64 `json:"estimated_seconds"`
		Cause            *string  `json:"cause"`
	}
	if err := json.Unmarshal(e.StatementDetails.Details, &raw); err != nil || raw.TimeoutSeconds == nil {
		return nil, false
	}
	timeout, ok := positiveDurationSeconds(*raw.TimeoutSeconds)
	if !ok {
		return nil, false
	}
	var estimated *time.Duration
	if raw.EstimatedSeconds != nil {
		d, ok := positiveDurationSeconds(*raw.EstimatedSeconds)
		if !ok {
			return nil, false
		}
		estimated = &d
	}
	cause := StatementTimeoutCauseUnknown
	if raw.Cause != nil {
		switch *raw.Cause {
		case "queued":
			cause = StatementTimeoutCauseQueued
		case "running":
			cause = StatementTimeoutCauseRunning
		case "estimated":
			cause = StatementTimeoutCauseEstimatedExceeded
		}
	} else if estimated != nil {
		cause = StatementTimeoutCauseEstimatedExceeded
	}
	return &StatementTimeoutDetails{
		Timeout:   timeout,
		Estimated: estimated,
		Cause:     cause,
	}, true
}

// DiagnosticAnnotations parses validated UTF-8 byte-span annotations from error details.
func (e *Error) DiagnosticAnnotations() ([]DiagnosticAnnotation, bool) {
	if e == nil {
		return nil, false
	}
	rawDetails := e.Details
	if len(rawDetails) == 0 && e.StatementDetails != nil {
		rawDetails = e.StatementDetails.Details
	}
	if len(rawDetails) == 0 {
		return nil, false
	}
	var raw struct {
		Annotations []struct {
			Start   *int    `json:"start"`
			End     *int    `json:"end"`
			Message *string `json:"message"`
		} `json:"annotations"`
	}
	if err := json.Unmarshal(rawDetails, &raw); err != nil || len(raw.Annotations) == 0 {
		return nil, false
	}
	annotations := make([]DiagnosticAnnotation, 0, len(raw.Annotations))
	for _, item := range raw.Annotations {
		if item.Start == nil || item.End == nil || item.Message == nil || *item.Start < 0 || *item.Start > *item.End {
			return nil, false
		}
		annotations = append(annotations, DiagnosticAnnotation{
			Start:   *item.Start,
			End:     *item.End,
			Message: *item.Message,
		})
	}
	return annotations, true
}

func positiveDurationSeconds(seconds float64) (time.Duration, bool) {
	if math.IsNaN(seconds) || math.IsInf(seconds, 0) || seconds <= 0 {
		return 0, false
	}
	nanos := seconds * float64(time.Second)
	if nanos > float64(math.MaxInt64) {
		return 0, false
	}
	return time.Duration(nanos), true
}

func newError(kind ErrorKind, message string, cause error) *Error {
	return &Error{Kind: kind, Message: message, cause: cause}
}

func writeErrorDetails(cause error) *WriteErrorDetails {
	var timeoutErr interface{ Timeout() bool }
	var reason WriteErrorReason
	switch {
	case errors.Is(cause, context.DeadlineExceeded) ||
		(errors.As(cause, &timeoutErr) && timeoutErr.Timeout()):
		reason = WriteErrorReasonTimeout
	case errors.Is(cause, context.Canceled):
		reason = WriteErrorReasonCancelled
	default:
		return nil
	}
	return &WriteErrorDetails{Reason: reason, Outcome: AppendOutcomeAmbiguous}
}

func (e *Error) withWriteContext(ctx context.Context) *Error {
	if err := ctx.Err(); err != nil {
		e.WriteDetails = writeErrorDetails(err)
	}
	return e
}

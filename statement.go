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
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Statement configures a ScopeQL statement before submission.
type Statement struct {
	c *Client

	stmt string

	// MaxElapsed limits server-side time from submission, including queueing,
	// preparation, and execution. Polling does not reset it. Zero uses the
	// server default of one hour; negative durations are invalid.
	MaxElapsed time.Duration
}

// Statement creates a new statement with the given ScopeQL statement.
func (c *Client) Statement(stmt string) *Statement {
	return &Statement{c: c, stmt: stmt}
}

// Query submits a ScopeQL statement and waits for all result rows. A context
// error stops local waiting without cancelling server execution.
// Error.StatementID can be used to resume waiting on the same execution.
// Use Statement.Submit and retain its handle for explicit lifecycle management.
func (c *Client) Query(ctx context.Context, scopeql string) (*ResultSet, error) {
	return c.Statement(scopeql).Execute(ctx)
}

// Submit submits the statement for execution. ScopeDB assigns its ID on acceptance.
// Failed submissions leave Error.StatementID nil. Only validated HTTP 429 admission
// refusals are retryable. If the response is lost or the outcome is uncertain,
// reconcile side effects before replaying a write. If the server returns a chunked
// result manifest, Snapshot is nil until Refresh or Wait fetches the chunks.
func (s *Statement) Submit(ctx context.Context) (*StatementHandle, error) {
	if s.MaxElapsed < 0 {
		return nil, newError(ErrorKindConfigInvalid, "statement elapsed time limit must not be negative", nil)
	}
	resp, err := s.c.submitStatement(ctx, &statementRequest{
		Statement:      s.stmt,
		Format:         statementResultFormat,
		TimeoutSeconds: s.MaxElapsed.Seconds(),
	})
	if err != nil {
		return nil, err
	}

	handle := s.c.StatementHandle(resp.ID)
	if resp.isChunked() {
		handle.pendingChunked.Store(resp)
	} else {
		handle.resp.Store(resp)
	}
	return handle, nil
}

// Execute submits the statement to ScopeDB for execution and waits for its completion.
// After submission, errors include Error.StatementID and are not marked retryable:
// use Client.StatementHandle with that ID to resume the existing execution.
func (s *Statement) Execute(ctx context.Context) (*ResultSet, error) {
	handle, err := s.Submit(ctx)
	if err != nil {
		return nil, err
	}
	result, err := handle.Wait(ctx)
	if err != nil {
		failure := statementError(err, &handle.id)
		failure.Retryable = false
		return nil, failure
	}
	return result, nil
}

// StatementHandle tracks a submitted statement. Its methods are safe to call
// concurrently, including Cancel while another goroutine is waiting.
// A handle must not be copied after first use.
type StatementHandle struct {
	c *Client
	// mu orders snapshot updates with publication of a slim cancel result.
	mu             sync.Mutex
	resp           atomic.Pointer[statementResponse]
	pendingChunked atomic.Pointer[statementResponse]
	cancelResp     atomic.Pointer[StatementCancelResult]
	id             string
}

// StatementSnapshot is one observation of a statement. Error is present for a
// failed statement; ResultSet is present for a finished statement. Snapshots
// belong to the caller: modifying one does not change the handle's cache.
type StatementSnapshot struct {
	ID        string
	CreatedAt time.Time
	Status    StatementStatus
	Progress  StatementProgress
	Error     *StatementErrorDetails
	ResultSet *ResultSet
}

// StatementCancelResult reports the terminal status confirmed by Cancel.
type StatementCancelResult struct {
	ID     string
	Status StatementStatus
}

// ErrStatementCancelled means the server confirmed cancellation. It is distinct
// from context.Canceled, which only describes a local request or wait.
var ErrStatementCancelled = errors.New("statement was cancelled")

// StatementHandle creates a handle for an existing statement ID without
// making a request. The ID is opaque: store it verbatim and pass it back
// unchanged, because restricted API keys receive IDs with an ownership tag.
func (c *Client) StatementHandle(id string) *StatementHandle {
	return &StatementHandle{
		c:  c,
		id: id,
	}
}

// ID returns the server-assigned statement ID represented by this handle.
func (h *StatementHandle) ID() string {
	return h.id
}

// Snapshot returns the latest local observation without making a request.
// It is nil until Submit, Refresh, or a full-response Cancel receives a complete observation.
// After Submit receives a chunked result manifest, Snapshot is nil until Refresh or Wait fetches the chunks.
func (h *StatementHandle) Snapshot() *StatementSnapshot {
	return h.resp.Load().snapshot()
}

func (r *statementResponse) snapshot() *StatementSnapshot {
	if r == nil {
		return nil
	}
	snapshot := &StatementSnapshot{
		ID: r.ID, CreatedAt: r.Created, Status: r.Status,
		Progress: r.Progress, ResultSet: r.ResultSet.snapshot(),
	}
	if r.Error != nil {
		failure := *r.Error
		failure.Details = slices.Clone(failure.Details)
		snapshot.Error = &failure
	}
	return snapshot
}

// Refresh fetches one complete observation. A cached terminal observation is
// returned without making another request. If a concurrent request caches a
// terminal observation, it also takes precedence over this request's failure.
// Other request failures leave the cache intact and retain their retry classification.
func (h *StatementHandle) Refresh(ctx context.Context) (*StatementSnapshot, error) {
	chunked := h.pendingChunked.Load()
	if cached := h.resp.Load(); cached != nil && cached.Status.Terminated() {
		return cached.snapshot(), nil
	}
	if chunked != nil {
		return h.observe(h.c.hydrateChunkedResponse(ctx, h.id, chunked))
	}

	resp, err := h.c.fetchStatement(ctx, h.id)
	return h.observe(resp, err)
}

func (h *StatementHandle) observe(resp *statementResponse, err error) (*StatementSnapshot, error) {
	if err != nil {
		if cached := h.resp.Load(); cached != nil && cached.Status.Terminated() {
			return cached.snapshot(), nil
		}
		return nil, h.c.redactError(statementError(err, &h.id))
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	previous := h.resp.Load()
	if h.cancelResp.Load() != nil && !resp.Status.Terminated() {
		if previous != nil {
			return previous.snapshot(), nil
		}
		return resp.snapshot(), nil
	}
	// Requests can complete out of order. Never replace a terminal response
	// or move a running statement back to pending. Within one active state,
	// retain the observation with the greater elapsed time.
	if previous != nil && (previous.Status.Terminated() ||
		(previous.Status == StatementStatusRunning && resp.Status == StatementStatusPending) ||
		(previous.Status == resp.Status && previous.Progress.NanosFromSubmitted > resp.Progress.NanosFromSubmitted)) {
		return previous.snapshot(), nil
	}
	h.resp.Store(resp)
	if resp.Status.Terminated() {
		h.pendingChunked.Store(nil)
	}
	return resp.snapshot(), nil
}

// Wait polls until the statement is finished, failed, or cancelled.
//
// A context error stops local waiting; it does not cancel the server statement.
// Use Cancel with a live context to request server cancellation. Terminal
// results remain cached even after the server expires its saved result.
func (h *StatementHandle) Wait(ctx context.Context) (*ResultSet, error) {
	delay := 5 * time.Millisecond
	maxDelay := time.Second
	for {
		if h.cancelledWithoutSnapshot() {
			return nil, h.cancelledError()
		}
		snapshot, err := h.Refresh(ctx)
		if h.cancelledWithoutSnapshot() {
			return nil, h.cancelledError()
		}
		if err != nil {
			return nil, err
		}

		switch snapshot.Status {
		case StatementStatusFinished:
			return snapshot.ResultSet, nil
		case StatementStatusFailed:
			failure := snapshot.Error
			return nil, &Error{
				Kind:             ErrorKindStatementFailed,
				Code:             string(failure.Code),
				Details:          failure.Details,
				Message:          failure.Message,
				StatementDetails: failure,
				StatementID:      new(h.id),
			}
		case StatementStatusCancelled:
			return nil, h.cancelledError()
		case StatementStatusPending, StatementStatusRunning:
			// Keep polling below.
		default:
			return nil, &Error{
				Kind:        ErrorKindUnexpected,
				Message:     fmt.Sprintf("unknown statement status %q", snapshot.Status),
				StatementID: new(h.id),
			}
		}

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, statementError(ctx.Err(), &h.id)
		case <-timer.C:
		}
		if delay < maxDelay {
			delay = min(delay*2, maxDelay)
		}
	}
}

func (h *StatementHandle) cancelledWithoutSnapshot() bool {
	cancel := h.cancelResp.Load()
	if cancel == nil || cancel.Status != StatementStatusCancelled {
		return false
	}
	full := h.resp.Load()
	return full == nil || !full.Status.Terminated()
}

func (h *StatementHandle) cancelledError() *Error {
	return &Error{
		Kind:        ErrorKindStatementFailed,
		Message:     fmt.Sprintf("statement %s was cancelled", h.id),
		cause:       ErrStatementCancelled,
		StatementID: new(h.id),
	}
}

// Cancel requests server cancellation and returns the confirmed terminal status.
// If execution finished or failed, use Wait to retrieve its result or error.
func (h *StatementHandle) Cancel(ctx context.Context) (*StatementCancelResult, error) {
	if cached := h.cachedCancelResult(); cached != nil {
		return cached, nil
	}
	result, full, err := h.c.cancelStatement(ctx, h.id)
	if err != nil {
		if cached := h.cachedCancelResult(); cached != nil {
			return cached, nil
		}
		return nil, h.c.redactError(statementError(err, &h.id))
	}
	if full.isChunked() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if cached := h.resp.Load(); cached == nil || !cached.Status.Terminated() {
			h.pendingChunked.Store(full)
		}
		return h.cachedCancelResult(), nil
	}
	if full != nil {
		snapshot, _ := h.observe(full, nil)
		return &StatementCancelResult{ID: snapshot.ID, Status: snapshot.Status}, nil
	}
	h.mu.Lock()
	h.cancelResp.CompareAndSwap(nil, result)
	h.mu.Unlock()
	return h.cachedCancelResult(), nil
}

func (h *StatementHandle) cachedCancelResult() *StatementCancelResult {
	pending := h.pendingChunked.Load()
	if cached := h.resp.Load(); cached != nil && cached.Status.Terminated() {
		return &StatementCancelResult{ID: cached.ID, Status: cached.Status}
	}
	if pending != nil {
		return &StatementCancelResult{ID: pending.ID, Status: pending.Status}
	}
	if cached := h.cancelResp.Load(); cached != nil {
		return new(*cached)
	}
	return nil
}

// StatementStatus is a string that represents the status of a statement.
type StatementStatus string

const (
	// StatementStatusPending indicates the query is not started yet.
	StatementStatusPending StatementStatus = "pending"
	// StatementStatusRunning indicates the query is not finished yet.
	StatementStatusRunning StatementStatus = "running"
	// StatementStatusFinished indicates the query is finished.
	StatementStatusFinished StatementStatus = "finished"
	// StatementStatusFailed indicates the query is failed.
	StatementStatusFailed StatementStatus = "failed"
	// StatementStatusCancelled indicates the query is cancelled.
	StatementStatusCancelled StatementStatus = "cancelled"
)

// StatementErrorCode identifies the reason a statement failed. Unknown values
// are preserved for forward compatibility.
type StatementErrorCode string

const (
	// StatementErrorCodeBadRequest indicates that the statement could not be
	// prepared or executed because of invalid input.
	StatementErrorCodeBadRequest StatementErrorCode = "bad_request"
	// StatementErrorCodeInternalServerError indicates an internal execution failure.
	StatementErrorCodeInternalServerError StatementErrorCode = "internal_server_error"
	// StatementErrorCodeTimeout indicates that the server-side time limit was
	// exceeded during queueing, preparation, or execution.
	StatementErrorCodeTimeout StatementErrorCode = "statement_timeout"
)

// StatementErrorDetails contains the structured failure returned for a failed
// statement. Details is code-specific JSON and is nil when the server did not
// provide additional details.
type StatementErrorDetails struct {
	Code    StatementErrorCode `json:"code"`
	Message string             `json:"message"`
	Details json.RawMessage    `json:"details,omitempty"`
}

// Terminated returns true if the statement is finished, failed, or cancelled.
func (s StatementStatus) Terminated() bool {
	switch s {
	case StatementStatusFinished, StatementStatusFailed, StatementStatusCancelled:
		return true
	case StatementStatusRunning, StatementStatusPending:
		return false
	default:
		return false
	}
}

// StatementProgress is a struct that represents the progress of a statement.
type StatementProgress struct {
	// ComputeSeconds is cumulative server compute time, not elapsed wall time.
	ComputeSeconds float64 `json:"compute_seconds"`
	// TotalPercentage denotes the total progress in percentage: [0.0, 100.0].
	TotalPercentage float64 `json:"total_percentage"`
	// NanosFromSubmitted denotes the duration in nanoseconds since the statement is submitted.
	NanosFromSubmitted int64 `json:"nanos_from_submitted"`
	// NanosFromStarted denotes the duration in nanoseconds since the statement is started.
	NanosFromStarted int64 `json:"nanos_from_started"`
	// TotalStages denotes the total number of stages to execute.
	TotalStages int64 `json:"total_stages"`
	// TotalPartitions denotes the estimated total number of partitions to scan.
	TotalPartitions int64 `json:"total_partitions"`
	// TotalRows denotes the estimated total number of rows to scan.
	TotalRows int64 `json:"total_rows"`
	// TotalCompressedBytes denotes the estimated total number of compressed bytes to scan.
	TotalCompressedBytes int64 `json:"total_compressed_bytes"`
	// TotalUncompressedBytes denotes the estimated total number of uncompressed bytes to scan.
	TotalUncompressedBytes int64 `json:"total_uncompressed_bytes"`
	// ScannedStages denotes the total number of stages executed.
	ScannedStages int64 `json:"scanned_stages"`
	// ScannedPartitions denotes the number of partitions scanned.
	ScannedPartitions int64 `json:"scanned_partitions"`
	// ScannedRows denotes the number of rows scanned.
	ScannedRows int64 `json:"scanned_rows"`
	// ScannedCompressedBytes denotes the number of compressed bytes scanned.
	ScannedCompressedBytes int64 `json:"scanned_compressed_bytes"`
	// ScannedUncompressedBytes denotes the number of uncompressed bytes scanned.
	ScannedUncompressedBytes int64 `json:"scanned_uncompressed_bytes"`
	// SkippedPartitions denotes the number of partitions skipped by pruning.
	SkippedPartitions int64 `json:"skipped_partitions"`
	// SkippedRows denotes the number of rows skipped by pruning.
	SkippedRows int64 `json:"skipped_rows"`
	// SkippedCompressedBytes denotes the number of compressed bytes skipped by pruning.
	SkippedCompressedBytes int64 `json:"skipped_compressed_bytes"`
	// SkippedUncompressedBytes denotes the number of uncompressed bytes skipped by pruning.
	SkippedUncompressedBytes int64 `json:"skipped_uncompressed_bytes"`
}

// statementError adds recovery context without mutating a transport-owned error.
func statementError(err error, id *string) *Error {
	failure := newError(ErrorKindUnexpected, err.Error(), err)
	if original, ok := errors.AsType[*Error](err); ok {
		*failure = *original
		failure.cause = err
	}
	failure.StatementID = nil
	if id != nil {
		failure.StatementID = new(*id)
	}
	return failure
}

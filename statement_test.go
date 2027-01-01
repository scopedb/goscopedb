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
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

const finishedResult = `,"result_set":{"format":"json","metadata":{"fields":[{"name":"n","data_type":"int"}],"num_rows":1},"rows":[["42"]]}`

func statementJSON(id string, status, extra string) string {
	return fmt.Sprintf(`{"statement_id":%q,"created_at":"2026-10-27T00:00:00Z","status":%q%s}`, id, status, extra)
}

func chunkedResult(numRows uint64, chunks string) string {
	return fmt.Sprintf(`,"result_set":{"format":"json","delivery":"chunked","metadata":{"fields":[{"name":"n","data_type":"int"}],"num_rows":%d},"chunks":%s}`, numRows, chunks)
}

func TestStatementInlineDelivery(t *testing.T) {
	for _, tc := range []struct{ version, result string }{
		{"v0.7.0", finishedResult},
		{"v0.8.0", strings.Replace(finishedResult, `"rows":`, `"delivery":"inline","rows":`, 1)},
	} {
		t.Run(tc.version, func(t *testing.T) {
			id := uuid.NewString()
			client := newTestClient(t, func(r *http.Request) (*http.Response, error) {
				require.Equal(t, http.MethodPost, r.Method)
				return httpResponse(200, statementJSON(id, "finished", tc.result)), nil
			})
			handle, err := client.Statement("SELECT 42").Submit(t.Context())
			require.NoError(t, err)
			values, err := handle.Snapshot().ResultSet.ToValues()
			require.NoError(t, err)
			require.Equal(t, [][]Value{{int64(42)}}, values)
		})
	}
}

func TestStatementChunkedDelivery(t *testing.T) {
	const chunks = `[{"num_rows":2,"uncompressed_bytes":32},{"num_rows":1,"uncompressed_bytes":16}]`
	for _, source := range []string{"submit", "refresh"} {
		t.Run(source, func(t *testing.T) {
			id := uuid.NewString()
			path := "/v1/statements/" + id
			manifest := statementJSON(id, "finished", chunkedResult(3, chunks))
			var calls []string
			client := newTestClient(t, func(r *http.Request) (*http.Response, error) {
				call := r.Method + " " + r.URL.Path
				calls = append(calls, call)
				switch call {
				case "POST /v1/statements", "GET " + path:
					return httpResponse(200, manifest), nil
				case "GET " + path + "/chunks/0":
					return httpResponse(200, `{"rows":[["17"],[null]]}`), nil
				case "GET " + path + "/chunks/1":
					return httpResponse(200, `{"rows":[["42"]]}`), nil
				default:
					t.Fatalf("unexpected request %s", call)
					return nil, nil
				}
			})
			handle := client.StatementHandle(id)
			firstCall := "GET " + path
			if source == "submit" {
				var err error
				handle, err = client.Statement("SELECT n").Submit(t.Context())
				require.NoError(t, err)
				firstCall = "POST /v1/statements"
				require.Nil(t, handle.Snapshot())
				cancel, err := handle.Cancel(t.Context())
				require.NoError(t, err)
				require.Equal(t, &StatementCancelResult{ID: id, Status: StatementStatusFinished}, cancel)
				require.Equal(t, []string{firstCall}, calls)
			}
			result, err := handle.Wait(t.Context())
			require.NoError(t, err)
			values, err := result.ToValues()
			require.NoError(t, err)
			require.Equal(t, [][]Value{{int64(17)}, {nil}, {int64(42)}}, values)
			require.Equal(t, result, handle.Snapshot().ResultSet)
			require.Equal(t, []string{firstCall, "GET " + path + "/chunks/0", "GET " + path + "/chunks/1"}, calls)
		})
	}
}

func TestStatementChunkedEmpty(t *testing.T) {
	id := uuid.NewString()
	client := newTestClient(t, func(r *http.Request) (*http.Response, error) {
		require.Equal(t, "/v1/statements/"+id, r.URL.Path)
		return httpResponse(200, statementJSON(id, "finished", chunkedResult(0, "[]"))), nil
	})
	snapshot, err := client.StatementHandle(id).Refresh(t.Context())
	require.NoError(t, err)
	result := snapshot.ResultSet
	raw, err := result.RawRows()
	require.NoError(t, err)
	require.Equal(t, [][]*string{}, raw)
	values, err := result.ToValues()
	require.NoError(t, err)
	require.Equal(t, [][]Value{}, values)
	objects, err := result.ToObjects()
	require.NoError(t, err)
	require.Equal(t, []map[string]Value{}, objects)
	first, found, err := result.First()
	require.NoError(t, err)
	require.False(t, found)
	require.Nil(t, first)
}

func TestStatementChunkFailures(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    int
		body      string
		retryable bool
	}{
		{"count", 200, `{"rows":[]}`, false},
		{"width", 200, `{"rows":[["1","2"]]}`, false},
		{"rate limited", 429, `{"error":{"code":"too_many_requests","message":"try again"}}`, true},
		{"unavailable", 503, `{"error":{"code":"service_unavailable","message":"try again"}}`, true},
		{"mismatched code", 503, `{"error":{"code":"bad_request","message":"invalid"}}`, false},
		{"gateway", 502, "Bad Gateway", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := uuid.NewString()
			chunkCalls := 0
			client := newTestClient(t, func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodPost {
					result := chunkedResult(1, `[{"num_rows":1,"uncompressed_bytes":12}]`)
					return httpResponse(200, statementJSON(id, "finished", result)), nil
				}
				require.Equal(t, "/v1/statements/"+id+"/chunks/0", r.URL.Path)
				chunkCalls++
				if chunkCalls == 2 {
					return httpResponse(200, `{"rows":[["42"]]}`), nil
				}
				return httpResponse(tc.status, tc.body), nil
			})
			statement := client.Statement("SELECT 42")
			handle, err := statement.Submit(t.Context())
			require.NoError(t, err)
			_, err = handle.Wait(t.Context())
			failure := requireError(t, err)
			require.Equal(t, id, *failure.StatementID)
			require.Equal(t, tc.retryable, failure.Retryable)
			require.Nil(t, handle.Snapshot())
			result, err := handle.Wait(t.Context())
			require.NoError(t, err)
			values, err := result.ToValues()
			require.NoError(t, err)
			require.Equal(t, [][]Value{{int64(42)}}, values)
			_, err = statement.Execute(t.Context())
			failure = requireError(t, err)
			require.Equal(t, id, *failure.StatementID)
			require.False(t, failure.Retryable)
		})
	}
}

func TestStatementInvalidChunkedManifest(t *testing.T) {
	id := uuid.NewString()
	for _, tc := range []struct{ name, result string }{
		{"unknown delivery", strings.Replace(finishedResult, `"rows":`, `"delivery":"other","rows":`, 1)},
		{"missing chunks", strings.Replace(chunkedResult(0, "[]"), `,"chunks":[]`, "", 1)},
		{"null chunk", chunkedResult(0, "[null]")},
		{"missing num_rows", chunkedResult(0, `[{"uncompressed_bytes":0}]`)},
		{"missing uncompressed_bytes", chunkedResult(0, `[{"num_rows":0}]`)},
		{"too few rows", chunkedResult(1, "[]")},
		{"overflow", chunkedResult(0, `[{"num_rows":18446744073709551615,"uncompressed_bytes":0},{"num_rows":1,"uncompressed_bytes":0}]`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newTestClient(t, func(r *http.Request) (*http.Response, error) {
				require.Equal(t, "/v1/statements/"+id, r.URL.Path)
				return httpResponse(200, statementJSON(id, "finished", tc.result)), nil
			})
			handle := client.StatementHandle(id)
			_, err := handle.Refresh(t.Context())
			require.Equal(t, ErrorKindUnexpected, requireError(t, err).Kind)
			require.Nil(t, handle.Snapshot())
		})
	}
}

func TestStatementResumesWithoutResubmission(t *testing.T) {
	for _, tc := range []struct {
		name    string
		execute bool
	}{{"execute", true}, {"wait", false}} {
		t.Run(tc.name, func(t *testing.T) {
			id := uuid.NewString()
			submissions, polls := 0, 0
			client := newTestClient(t, func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodPost {
					submissions++
					body, err := decodeCompressedRequestBody(r)
					require.NoError(t, err)
					require.Equal(t, "", r.URL.RawQuery)
					require.JSONEq(t, `{"statement":"FROM staging INSERT INTO events","format":"json","timeout_seconds":0.25}`, string(body))
					return httpResponse(202, statementJSON(id, "running", "")), nil
				}
				require.Equal(t, "/v1/statements/"+id, r.URL.Path)
				require.Equal(t, "", r.URL.RawQuery)
				polls++
				if polls == 1 {
					resp := httpResponse(503, `{"error":{"code":"service_unavailable","message":"poll failed","details":{"phase":"poll"}}}`)
					resp.Header.Set("X-Request-ID", "poll-request")
					resp.Header.Set("Retry-After", "2")
					return resp, nil
				}
				return httpResponse(200, statementJSON(id, "finished", finishedResult)), nil
			})
			statement := client.Statement("FROM staging INSERT INTO events")
			statement.MaxElapsed = 250 * time.Millisecond
			var err error
			if tc.execute {
				_, err = statement.Execute(t.Context())
			} else {
				handle, submitErr := statement.Submit(t.Context())
				require.NoError(t, submitErr)
				require.Equal(t, id, handle.ID())
				_, err = handle.Wait(t.Context())
			}
			failure := requireError(t, err)
			require.Equal(t, !tc.execute, failure.Retryable)
			require.Equal(t, id, *failure.StatementID)
			require.Equal(t, "service_unavailable", failure.Code)
			require.Equal(t, "poll-request", failure.RequestID)
			require.Equal(t, 2*time.Second, failure.RetryAfter)
			require.JSONEq(t, `{"phase":"poll"}`, string(failure.Details))
			result, err := client.StatementHandle(*failure.StatementID).Wait(t.Context())
			require.NoError(t, err)
			row, found, err := result.First()
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, int64(42), row["n"])
			require.Equal(t, 1, submissions)
		})
	}
}

func TestStatementRejectsNegativeTimeoutBeforeSubmission(t *testing.T) {
	client := newTestClient(t, func(*http.Request) (*http.Response, error) {
		t.Fatal("invalid timeout must not submit a statement")
		return nil, nil
	})
	statement := client.Statement("SELECT 1")
	statement.MaxElapsed = -time.Nanosecond
	_, err := statement.Submit(t.Context())
	require.Equal(t, ErrorKindConfigInvalid, requireError(t, err).Kind)
}

func TestStatementFailurePreservesServerDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		code     string
		want     StatementErrorCode
		deferred bool
		details  string
	}{
		{"statement_timeout", StatementErrorCodeTimeout, false, `{"timeout_seconds":0.25}`},
		{"statement_timeout", StatementErrorCodeTimeout, true, `{"timeout_seconds":0.25}`},
		{"bad_request", StatementErrorCodeBadRequest, false, `{"annotations":[{"start":7,"end":25,"message":"unknown function"}]}`},
		{"future_failure", StatementErrorCode("future_failure"), false, `{"timeout_seconds":0.25}`},
	} {
		t.Run(fmt.Sprintf("%s/deferred=%t", tc.code, tc.deferred), func(t *testing.T) {
			id := uuid.NewString()
			submissions, polls := 0, 0
			client := newTestClient(t, func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodPost {
					submissions++
					if tc.deferred {
						return httpResponse(http.StatusAccepted, statementJSON(id, "pending", "")), nil
					}
				} else {
					polls++
				}
				extra := fmt.Sprintf(`,"error":{"code":%q,"message":"statement failed","details":%s}`, tc.code, tc.details)
				return httpResponse(http.StatusOK, statementJSON(id, "failed", extra)), nil
			})
			_, err := client.Query(t.Context(), "SELECT 1")
			failure := requireError(t, err)
			require.Equal(t, ErrorKindStatementFailed, failure.Kind)
			require.Equal(t, tc.code, failure.Code)
			require.NotNil(t, failure.StatementDetails)
			require.Equal(t, tc.want, failure.StatementDetails.Code)
			require.JSONEq(t, tc.details, string(failure.Details))
			require.Equal(t, failure.Details, failure.StatementDetails.Details)
			require.Equal(t, id, *failure.StatementID)
			require.False(t, failure.Retryable)
			require.Equal(t, 1, submissions)
			if tc.deferred {
				require.Equal(t, 1, polls)
			} else {
				require.Zero(t, polls)
			}
		})
	}
}

func TestStatementSubmissionOutcome(t *testing.T) {
	id := uuid.NewString()
	lost := errors.New("acknowledgement lost")
	for _, tc := range []struct {
		name           string
		status         int
		body           string
		cause          error
		cancelInFlight bool
		wantStatus     StatementStatus
		code           string
		retryable      bool
	}{
		{name: "lost acknowledgement", cause: lost, code: "statement_submission_outcome_unknown"},
		{name: "in-flight context timeout", cancelInFlight: true, code: "statement_submission_outcome_unknown"},
		{name: "gateway", status: 503, body: "unavailable", code: "statement_submission_outcome_unknown"},
		{name: "invalid acknowledgement", status: 200, body: `{}`, code: "statement_submission_outcome_unknown"},
		{name: "accepted", status: 202, body: statementJSON(id, "pending", ""), wantStatus: StatementStatusPending},
		{name: "finished", status: 200, body: statementJSON(id, "finished", finishedResult), wantStatus: StatementStatusFinished},
		{name: "unexpected created", status: 201, body: statementJSON(id, "pending", ""), code: "statement_submission_outcome_unknown"},
		{name: "unexpected no content", status: 204, code: "statement_submission_outcome_unknown"},
		{name: "uncoded 429", status: 429, body: `{"error":{"message":"busy"}}`, code: "statement_submission_outcome_unknown"},
		{name: "empty-code 429", status: 429, body: `{"error":{"code":"","message":"busy"}}`, code: "statement_submission_outcome_unknown"},
		{name: "request timeout", status: 408, body: `{"error":{"code":"request_timeout","message":"timeout"}}`, code: "request_timeout"},
		{name: "bad request", status: 400, body: `{"error":{"code":"bad_request","message":"invalid"}}`, code: "bad_request"},
		{name: "unauthorized", status: 401, body: `{"error":{"code":"unauthorized","message":"missing credentials"}}`, code: "unauthorized"},
		{name: "forbidden", status: 403, body: `{"error":{"code":"forbidden","message":"access denied"}}`, code: "forbidden"},
		{name: "unfollowed redirect", status: 307, body: "", code: "statement_submission_outcome_unknown"},
		{name: "coded server error", status: 503, body: `{"error":{"code":"service_unavailable","message":"busy"}}`, code: "service_unavailable", retryable: false},
		{name: "confirmed rejection", status: 429, body: `{"error":{"code":"too_many_requests","message":"rejected"}}`, code: "too_many_requests", retryable: true},
		{name: "invalid 429 envelope", status: 429, body: `{"error":{"code":"bad_request","message":"rejected"}}`, code: "statement_submission_outcome_unknown", retryable: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			client := newTestClient(t, func(r *http.Request) (*http.Response, error) {
				if tc.cancelInFlight {
					cancel(context.DeadlineExceeded)
					return nil, context.Cause(r.Context())
				}
				if tc.cause != nil {
					return nil, tc.cause
				}
				resp := httpResponse(tc.status, tc.body)
				resp.Header.Set("X-Request-ID", "submit-request")
				return resp, nil
			})
			statement := client.Statement("FROM staging INSERT INTO events")
			handle, err := statement.Submit(ctx)
			if tc.wantStatus != "" {
				require.NoError(t, err)
				require.Equal(t, id, handle.ID())
				require.Equal(t, tc.wantStatus, handle.Snapshot().Status)
				return
			}
			require.Nil(t, handle)
			failure := requireError(t, err)
			require.Equal(t, tc.code, failure.Code)
			require.Equal(t, tc.retryable, failure.Retryable)
			if tc.status != 0 {
				require.Equal(t, tc.status, failure.HTTPStatus)
				require.Equal(t, "submit-request", failure.RequestID)
			}
			require.Nil(t, failure.StatementID)
			if tc.cause != nil {
				require.ErrorIs(t, err, tc.cause)
			}
			if tc.cancelInFlight {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}
		})
	}
}

func TestStatementReadInterrupted(t *testing.T) {
	id := uuid.NewString()
	client := newTestClient(t, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodGet {
			return nil, io.ErrUnexpectedEOF
		}
		return &http.Response{StatusCode: http.StatusOK, Body: errorReadCloser{io.ErrUnexpectedEOF}}, nil
	})
	handle := client.StatementHandle(id)
	_, err := handle.Refresh(t.Context())
	require.True(t, requireError(t, err).Retryable)
	_, err = handle.Cancel(t.Context())
	require.True(t, requireError(t, err).Retryable)
	_, err = client.Statement("SELECT 1").Submit(t.Context())
	require.False(t, requireError(t, err).Retryable)
}

func TestStatementLocalCancellationPreservesRecoveryID(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	id := uuid.NewString()
	client := newTestClient(t, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPost {
			return httpResponse(200, statementJSON(id, "running", "")), nil
		}
		cancel()
		return nil, r.Context().Err()
	})
	_, err := client.Query(ctx, "SELECT 1")
	require.ErrorIs(t, err, context.Canceled)
	failure := requireError(t, err)
	require.Equal(t, id, *failure.StatementID)
	require.False(t, failure.Retryable)
}

func TestStatementTerminalWinsOverInFlightRequest(t *testing.T) {
	for _, tc := range []struct {
		operation, late, terminal, extra string
	}{
		{"wait", "http error", "cancelled", ""},
		{"refresh", "stale success", "finished", finishedResult},
		{"refresh", "mismatched ID", "finished", finishedResult},
		{"cancel", "transport error", "failed", `,"error":{"code":"internal_server_error","message":"execution failed","details":{"phase":"execute"}}`},
	} {
		t.Run(tc.operation+"/"+tc.late, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				id := uuid.NewString()
				started, release := make(chan struct{}), make(chan struct{})
				calls := 0
				client := newTestClient(t, func(r *http.Request) (*http.Response, error) {
					calls++
					if calls == 1 {
						close(started)
						<-release
						switch tc.late {
						case "http error":
							return httpResponse(503, `{"error":{"code":"service_unavailable","message":"stale failure"}}`), nil
						case "transport error":
							return nil, errors.New("connection lost")
						case "mismatched ID":
							return httpResponse(200, statementJSON(uuid.NewString(), "running", "")), nil
						default:
							return httpResponse(200, statementJSON(id, "running", "")), nil
						}
					}
					if strings.HasSuffix(r.URL.Path, "/cancel") {
						require.Nil(t, r.Body)
						require.Empty(t, r.Header.Get("Content-Encoding"))
						return httpResponse(200, slimCancelJSON(id, StatementStatus(tc.terminal))), nil
					}
					return httpResponse(200, statementJSON(id, tc.terminal, tc.extra)), nil
				})
				handle := client.StatementHandle(id)
				done := make(chan error, 1)
				go func() {
					var err error
					switch tc.operation {
					case "wait":
						_, err = handle.Wait(t.Context())
					case "refresh":
						_, err = handle.Refresh(t.Context())
					case "cancel":
						_, err = handle.Cancel(t.Context())
					}
					done <- err
				}()
				<-started
				var terminal *StatementCancelResult
				var err error
				if tc.terminal == "cancelled" {
					terminal, err = handle.Cancel(t.Context())
					require.NoError(t, err)
					require.Equal(t, StatementCancelResult{ID: id, Status: StatementStatusCancelled}, *terminal)
				} else {
					snap, refreshErr := handle.Refresh(t.Context())
					require.NoError(t, refreshErr)
					require.Equal(t, StatementStatus(tc.terminal), snap.Status)
				}
				close(release)
				if tc.operation == "wait" {
					require.ErrorIs(t, <-done, ErrStatementCancelled)
				} else {
					require.NoError(t, <-done)
				}
				result, err := handle.Wait(t.Context())
				switch tc.terminal {
				case "cancelled":
					require.ErrorIs(t, err, ErrStatementCancelled)
					require.NotErrorIs(t, err, context.Canceled)
					require.Nil(t, handle.Snapshot())
				case "failed":
					failure := requireError(t, err)
					require.Equal(t, StatementErrorCodeInternalServerError, failure.StatementDetails.Code)
					require.Equal(t, "execution failed", failure.Message)
					require.JSONEq(t, `{"phase":"execute"}`, string(failure.StatementDetails.Details))
					snapshot := handle.Snapshot()
					snapshot.Error.Details[0] = '['
					require.JSONEq(t, `{"phase":"execute"}`, string(handle.Snapshot().Error.Details))
				case "finished":
					require.NoError(t, err)
					row, found, err := result.First()
					require.NoError(t, err)
					require.True(t, found)
					require.Equal(t, int64(42), row["n"])
					snapshot := handle.Snapshot()
					snapshot.ResultSet.Schema[0].Name = "changed"
					require.Equal(t, "n", handle.Snapshot().ResultSet.Schema[0].Name)
					require.Equal(t, StatementStatusFinished, handle.Snapshot().Status)
				}
				require.Equal(t, 2, calls, "terminal observations must remain cached")
			})
		})
	}
}

func TestStatementRejectsIncompleteOrMismatchedResponses(t *testing.T) {
	id := uuid.NewString()
	for _, body := range []string{
		statementJSON(uuid.NewString(), "running", ""),
		statementJSON(id, "failed", ""),
		statementJSON(id, "finished", ""),
		statementJSON(id, "finished", `,"result_set":{"format":"json","metadata":{"fields":[]},"rows":[]}`),
		statementJSON(id, "finished", `,"result_set":{"format":"json","metadata":{"fields":[],"num_rows":0}}`),
		statementJSON(id, "finished", `,"result_set":{"format":"json","metadata":{"fields":[],"num_rows":0},"rows":null}`),
		statementJSON(id, "finished", `,"result_set":{"format":"json","metadata":{"fields":[],"num_rows":0},"rows":{}}`),
		statementJSON(id, "finished", `,"result_set":{"format":"json","metadata":{"fields":[null],"num_rows":0},"rows":[]}`),
		statementJSON(id, "finished", strings.Replace(finishedResult, `"int"`, `"unsigned"`, 1)),
		statementJSON(id, "finished", strings.Replace(finishedResult, `[["42"]]`, `[[]]`, 1)),
		statementJSON(id, "finished", strings.Replace(finishedResult, `[["42"]]`, `[null]`, 1)),
		statementJSON(id, "finished", strings.Replace(finishedResult, `[["42"]]`, `[[42]]`, 1)),
	} {
		client := newTestClient(t, func(*http.Request) (*http.Response, error) { return httpResponse(200, body), nil })
		handle := client.StatementHandle(id)
		_, err := handle.Refresh(t.Context())
		require.Equal(t, ErrorKindUnexpected, requireError(t, err).Kind)
		require.Nil(t, handle.Snapshot())
	}
}

func TestStatementMalformedRowsDoNotCacheTerminalState(t *testing.T) {
	for _, operation := range []string{"submit", "refresh"} {
		t.Run(operation, func(t *testing.T) {
			id := uuid.NewString()
			calls := 0
			client := newTestClient(t, func(*http.Request) (*http.Response, error) {
				calls++
				extra := finishedResult
				if calls == 1 {
					extra = strings.Replace(extra, `[["42"]]`, `[]`, 1)
				}
				return httpResponse(http.StatusOK, statementJSON(id, "finished", extra)), nil
			})
			handle := client.StatementHandle(id)
			var err error
			switch operation {
			case "submit":
				statement := client.Statement("SELECT 42")
				submitted, submitErr := statement.Submit(t.Context())
				require.Nil(t, submitted)
				err = submitErr
			case "refresh":
				_, err = handle.Refresh(t.Context())
			case "cancel":
				_, err = handle.Cancel(t.Context())
			}
			failure := requireError(t, err)
			if operation == "submit" {
				require.Nil(t, failure.StatementID)
				require.Equal(t, statementSubmissionOutcomeUnknownCode, failure.Code)
			} else {
				require.Equal(t, id, *failure.StatementID)
			}
			require.Nil(t, handle.Snapshot())
			result, err := handle.Wait(t.Context())
			require.NoError(t, err)
			row, found, err := result.First()
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, int64(42), row["n"])
			require.Equal(t, 2, calls, "malformed rows must not prevent fetching a valid result")
		})
	}
}

func TestStatementHandleAcceptsOpaqueStatementID(t *testing.T) {
	id := uuid.NewString() + "." + strings.Repeat("a", 64)
	client := newTestClient(t, func(r *http.Request) (*http.Response, error) {
		require.Equal(t, "/v1/statements/"+id, r.URL.Path)
		return httpResponse(http.StatusOK, statementJSON(id, "finished", finishedResult)), nil
	})
	handle := client.StatementHandle(id)
	snapshot, err := handle.Refresh(t.Context())
	require.NoError(t, err)
	require.Equal(t, id, handle.ID())
	require.Equal(t, id, snapshot.ID)
}

func TestStatementHandleRejectsAcceptedStatus(t *testing.T) {
	id := uuid.NewString()
	client := newTestClient(t, func(*http.Request) (*http.Response, error) {
		return httpResponse(http.StatusAccepted, statementJSON(id, "running", "")), nil
	})
	handle := client.StatementHandle(id)
	_, refreshErr := handle.Refresh(t.Context())
	_, cancelErr := handle.Cancel(t.Context())
	for _, err := range []error{refreshErr, cancelErr} {
		failure := requireError(t, err)
		require.Equal(t, http.StatusAccepted, failure.HTTPStatus)
		require.Equal(t, id, *failure.StatementID)
		require.Nil(t, handle.Snapshot())
	}
}

func slimCancelJSON(id string, status StatementStatus) string {
	return fmt.Sprintf(`{"statement_id":%q,"status":%q}`, id, status)
}

func TestStatementSlimCancel(t *testing.T) {
	for _, status := range []StatementStatus{StatementStatusCancelled, StatementStatusFinished, StatementStatusFailed} {
		t.Run(string(status), func(t *testing.T) {
			id := uuid.NewString()
			path := "/v1/statements/" + id
			calls := 0
			client := newTestClient(t, func(r *http.Request) (*http.Response, error) {
				calls++
				if calls == 1 {
					require.Equal(t, http.MethodPost, r.Method)
					require.Equal(t, path+"/cancel", r.URL.Path)
					return httpResponse(200, slimCancelJSON(id, status)), nil
				}
				require.Equal(t, 2, calls)
				require.Equal(t, http.MethodGet, r.Method)
				require.Equal(t, path, r.URL.Path)
				extra := finishedResult
				if status == StatementStatusFailed {
					extra = `,"error":{"code":"bad_request","message":"invalid query"}`
				}
				return httpResponse(200, statementJSON(id, string(status), extra)), nil
			})
			handle := client.StatementHandle(id)
			want := StatementCancelResult{ID: id, Status: status}
			cancel, err := handle.Cancel(t.Context())
			require.NoError(t, err)
			require.Equal(t, want, *cancel)
			*cancel = StatementCancelResult{}
			cancel, err = handle.Cancel(t.Context())
			require.NoError(t, err)
			require.Equal(t, want, *cancel)
			require.Nil(t, handle.Snapshot())
			require.Equal(t, 1, calls)

			result, err := handle.Wait(t.Context())
			switch status {
			case StatementStatusCancelled:
				require.ErrorIs(t, err, ErrStatementCancelled)
				require.Nil(t, handle.Snapshot())
				require.Equal(t, 1, calls)
				return
			case StatementStatusFinished:
				require.NoError(t, err)
				row, found, err := result.First()
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, int64(42), row["n"])
			case StatementStatusFailed:
				details := requireError(t, err).StatementDetails
				require.Equal(t, &StatementErrorDetails{Code: StatementErrorCodeBadRequest, Message: "invalid query"}, details)
			case StatementStatusPending, StatementStatusRunning:
				t.Fatalf("unexpected non-terminal status %q", status)
			default:
				t.Fatalf("unexpected status %q", status)
			}
			require.Equal(t, status, handle.Snapshot().Status)
			require.Equal(t, 2, calls)
		})
	}
}

func TestStatementSlimCancelDuringWait(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		pending bool
	}{
		{"poll unavailable", 503, false},
		{"stale running without snapshot", 200, false},
		{"stale running after pending", 200, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := uuid.NewString()
			started, release := make(chan struct{}), make(chan struct{})
			client := newTestClient(t, func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodPost {
					if tc.pending && !strings.HasSuffix(r.URL.Path, "/cancel") {
						return httpResponse(202, statementJSON(id, "pending", "")), nil
					}
					return httpResponse(200, slimCancelJSON(id, StatementStatusCancelled)), nil
				}
				close(started)
				<-release
				if tc.status == 503 {
					return httpResponse(503, `{"error":{"code":"service_unavailable","message":"unavailable"}}`), nil
				}
				return httpResponse(200, statementJSON(id, "running", "")), nil
			})
			handle := client.StatementHandle(id)
			if tc.pending {
				var err error
				handle, err = client.Statement("SELECT 1").Submit(t.Context())
				require.NoError(t, err)
			}
			previous := handle.Snapshot()
			done := make(chan error, 1)
			go func() {
				_, err := handle.Wait(t.Context())
				done <- err
			}()
			<-started
			result, err := handle.Cancel(t.Context())
			close(release)
			require.NoError(t, err)
			require.Equal(t, StatementStatusCancelled, result.Status)
			require.ErrorIs(t, <-done, ErrStatementCancelled)
			require.Equal(t, previous, handle.Snapshot())
		})
	}
}

func TestStatementCancelRejectsInvalidResponse(t *testing.T) {
	id := uuid.NewString()
	for _, body := range []string{
		`{"status":"cancelled"}`,
		slimCancelJSON(uuid.NewString(), StatementStatusCancelled),
		fmt.Sprintf(`{"statement_id":%q}`, id),
		slimCancelJSON(id, StatementStatusRunning),
		slimCancelJSON(id, StatementStatusPending),
		slimCancelJSON(id, "unknown"),
	} {
		client := newTestClient(t, func(*http.Request) (*http.Response, error) { return httpResponse(200, body), nil })
		result, err := client.StatementHandle(id).Cancel(t.Context())
		require.Nil(t, result)
		failure := requireError(t, err)
		require.Equal(t, ErrorKindUnexpected, failure.Kind)
		require.Equal(t, &id, failure.StatementID)
	}
}

func TestErrorTypedViewsAndHelpers(t *testing.T) {
	id := uuid.NewString()
	t.Run("estimated timeout", func(t *testing.T) {
		client := newTestClient(t, func(*http.Request) (*http.Response, error) {
			return httpResponse(200, fmt.Sprintf(`{"statement_id":%q,"status":"failed","created_at":"2026-01-01T00:00:00Z","progress":{},"error":{"code":"statement_timeout","message":"estimated to exceed","details":{"timeout_seconds":30.0,"estimated_seconds":120.5}}}`, id)), nil
		})
		_, err := client.Statement("SELECT 1").Execute(t.Context())
		failure := requireError(t, err)
		timeout, ok := failure.StatementTimeout()
		require.True(t, ok)
		require.Equal(t, 30*time.Second, timeout.Timeout)
		require.NotNil(t, timeout.Estimated)
		require.Equal(t, 120500*time.Millisecond, *timeout.Estimated)
	})
	t.Run("elapsed timeout and malformed fallback", func(t *testing.T) {
		elapsed := &Error{StatementDetails: &StatementErrorDetails{Code: StatementErrorCodeTimeout, Details: json.RawMessage(`{"timeout_seconds":5}`)}}
		timeout, ok := elapsed.StatementTimeout()
		require.True(t, ok)
		require.Equal(t, 5*time.Second, timeout.Timeout)
		require.Nil(t, timeout.Estimated)

		malformed := &Error{StatementDetails: &StatementErrorDetails{Code: StatementErrorCodeTimeout, Details: json.RawMessage(`{"timeout_seconds":-1}`)}}
		_, ok = malformed.StatementTimeout()
		require.False(t, ok)

		badEstimate := &Error{StatementDetails: &StatementErrorDetails{Code: StatementErrorCodeTimeout, Details: json.RawMessage(`{"timeout_seconds":5,"estimated_seconds":"120"}`)}}
		timeout, ok = badEstimate.StatementTimeout()
		require.True(t, ok)
		require.Equal(t, 5*time.Second, timeout.Timeout)
		require.Nil(t, timeout.Estimated)

		zeroTimeout := &Error{StatementDetails: &StatementErrorDetails{Code: StatementErrorCodeTimeout, Details: json.RawMessage(`{"timeout_seconds":1e-12}`)}}
		_, ok = zeroTimeout.StatementTimeout()
		require.False(t, ok)
	})
	t.Run("diagnostic annotations and precondition helpers", func(t *testing.T) {
		syntax := &Error{Details: json.RawMessage(`{"annotations":[{"start":7,"end":11,"message":"unknown"}]}`)}
		annotations, ok := syntax.DiagnosticAnnotations()
		require.True(t, ok)
		require.Equal(t, []DiagnosticAnnotation{{Start: 7, End: 11, Message: "unknown"}}, annotations)

		badSpan := &Error{Details: json.RawMessage(`{"annotations":[{"start":12,"end":11,"message":"bad"}]}`)}
		_, ok = badSpan.DiagnosticAnnotations()
		require.False(t, ok)

		require.True(t, (&Error{HTTPStatus: 412, Code: "precondition_failed"}).IsConditionNotMatch())
		require.True(t, (&Error{Code: "precondition_failed"}).IsConditionNotMatch())
		require.False(t, (&Error{HTTPStatus: 412, Code: "internal_server_error"}).IsConditionNotMatch())
		require.False(t, (&Error{HTTPStatus: 500, Code: "precondition_failed"}).IsConditionNotMatch())
		require.False(t, (&Error{HTTPStatus: 412}).IsConditionNotMatch())
		require.True(t, (&Error{HTTPStatus: 409, Code: "conflict"}).IsConflict())
		require.False(t, (&Error{HTTPStatus: 409, Code: "precondition_failed"}).IsConflict())
		require.True(t, (&Error{HTTPStatus: 503}).IsTransient())
		require.True(t, (&Error{HTTPStatus: 429}).IsTransient())
		require.False(t, (&Error{WriteDetails: &WriteErrorDetails{Reason: WriteErrorReasonCancelled}}).IsTransient())
		require.True(t, (&Error{WriteDetails: &WriteErrorDetails{Reason: WriteErrorReasonTimeout}}).IsTransient())

		// Statement details are the authoritative source when present.
		nested := &Error{
			Details:          json.RawMessage(`{}`),
			StatementDetails: &StatementErrorDetails{Code: "bad_request", Details: json.RawMessage(`{"annotations":[{"start":7,"end":11,"message":"unknown"}]}`)},
		}
		annotations, ok = nested.DiagnosticAnnotations()
		require.True(t, ok)
		require.Equal(t, []DiagnosticAnnotation{{Start: 7, End: 11, Message: "unknown"}}, annotations)
		emptyMessage := &Error{Details: json.RawMessage(`{"annotations":[{"start":7,"end":11,"message":""}]}`)}
		_, ok = emptyMessage.DiagnosticAnnotations()
		require.False(t, ok)
	})
}

func TestStatementWaitLongPollAndMinInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		id := uuid.NewString()
		var (
			attempt   int
			lastReply time.Time
			gaps      []time.Duration
		)
		client := newTestClient(t, func(*http.Request) (*http.Response, error) {
			arrived := time.Now()
			if !lastReply.IsZero() {
				gaps = append(gaps, arrived.Sub(lastReply))
			}
			current := attempt
			attempt++
			var body string
			switch current {
			case 0, 1:
				body = statementJSON(id, "running", "")
			case 2:
				time.Sleep(time.Second)
				body = statementJSON(id, "running", "")
			case 3:
				time.Sleep(30 * time.Millisecond)
				body = statementJSON(id, "running", "")
			default:
				body = statementJSON(id, "finished", finishedResult)
			}
			lastReply = time.Now()
			return httpResponse(200, body), nil
		})

		result, err := client.StatementHandle(id).Wait(t.Context())
		require.NoError(t, err)
		row, found, err := result.First()
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, int64(42), row["n"])
		require.Equal(t, []time.Duration{
			100 * time.Millisecond,
			100 * time.Millisecond,
			0,
			70 * time.Millisecond,
		}, gaps)
	})
}

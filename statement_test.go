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
	"errors"
	"fmt"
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
					require.Equal(t, "json", r.URL.Query().Get("format"))
					require.JSONEq(t, `{"statement":"FROM staging INSERT INTO events","timeout_seconds":0.25}`, string(body))
					return httpResponse(202, statementJSON(id, "running", "")), nil
				}
				require.Equal(t, "/v1/statements/"+id, r.URL.Path)
				require.Equal(t, "json", r.URL.Query().Get("format"))
				polls++
				if polls == 1 {
					resp := httpResponse(503, `{"code":"unavailable","message":"poll failed","retryable":true,"details":{"phase":"poll"}}`)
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
			require.Equal(t, "unavailable", failure.Code)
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
		{name: "uncoded 429", status: 429, body: `{"message":"busy"}`, code: "statement_submission_outcome_unknown"},
		{name: "empty-code 429", status: 429, body: `{"code":"","message":"busy"}`, code: "statement_submission_outcome_unknown"},
		{name: "request timeout", status: 408, body: `{"code":"request_timeout","message":"timeout","retryable":true}`, code: "request_timeout"},
		{name: "bad request", status: 400, body: `{"code":"bad_request","message":"invalid"}`, code: "bad_request"},
		{name: "unfollowed redirect", status: 307, body: "", code: "statement_submission_outcome_unknown"},
		{name: "coded server error", status: 503, body: `{"error":{"code":"service_unavailable","message":"busy","retryable":true}}`, code: "service_unavailable", retryable: false},
		{name: "confirmed rejection", status: 429, body: `{"error":{"code":"too_many_requests","message":"rejected","retryable":true}}`, code: "too_many_requests", retryable: true},
		{name: "outer retry refusal", status: 429, body: `{"error":{"code":"too_many_requests","message":"rejected","retryable":true},"retryable":false}`, code: "too_many_requests", retryable: false},
		{name: "invalid 429 envelope", status: 429, body: `{"error":{"code":"bad_request","message":"rejected"}}`, code: "statement_submission_outcome_unknown", retryable: false},
		{name: "malformed outer 429 envelope", status: 429, body: `{"error":{"code":"too_many_requests","message":"rejected"},"retryable":"false"}`, code: "statement_submission_outcome_unknown", retryable: false},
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
				client := newTestClient(t, func(*http.Request) (*http.Response, error) {
					calls++
					if calls == 1 {
						close(started)
						<-release
						switch tc.late {
						case "http error":
							return httpResponse(503, `{"message":"stale failure"}`), nil
						case "transport error":
							return nil, errors.New("connection lost")
						case "mismatched ID":
							return httpResponse(200, statementJSON(uuid.NewString(), "running", "")), nil
						default:
							return httpResponse(200, statementJSON(id, "running", "")), nil
						}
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
				terminal, err := handle.Cancel(t.Context())
				close(release)
				require.NoError(t, err)
				if tc.operation == "wait" {
					require.ErrorIs(t, <-done, ErrStatementCancelled)
				} else {
					require.NoError(t, <-done)
				}
				terminal.Status = StatementStatusPending
				if terminal.Error != nil {
					terminal.Error.Details[0] = '['
				}
				if terminal.ResultSet != nil {
					terminal.ResultSet.Schema[0].Name = "changed"
				}
				result, err := handle.Wait(t.Context())
				switch tc.terminal {
				case "cancelled":
					require.ErrorIs(t, err, ErrStatementCancelled)
					require.NotErrorIs(t, err, context.Canceled)
				case "failed":
					failure := requireError(t, err)
					require.Equal(t, StatementErrorCodeInternalServerError, failure.StatementDetails.Code)
					require.Equal(t, "execution failed", failure.Message)
					require.JSONEq(t, `{"phase":"execute"}`, string(failure.StatementDetails.Details))
				case "finished":
					require.NoError(t, err)
					row, found, err := result.First()
					require.NoError(t, err)
					require.True(t, found)
					require.Equal(t, int64(42), row["n"])
				}
				require.Equal(t, StatementStatus(tc.terminal), handle.Snapshot().Status)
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
	for _, operation := range []string{"submit", "refresh", "cancel"} {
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
	for _, operation := range []func(context.Context) (*StatementSnapshot, error){handle.Refresh, handle.Cancel} {
		_, err := operation(t.Context())
		failure := requireError(t, err)
		require.Equal(t, http.StatusAccepted, failure.HTTPStatus)
		require.Equal(t, id, *failure.StatementID)
		require.Nil(t, handle.Snapshot())
	}
}

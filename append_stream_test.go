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
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

type streamResult struct {
	report AppendDeliveryReport
	err    error
}

func newTestAppendStream(t *testing.T, options AppendStreamOptions, transport roundTripFunc) *AppendStream {
	t.Helper()
	stream, err := newTestClient(t, transport).Table("events").AppendStream(options)
	require.NoError(t, err)
	return stream
}

func appendSuccess(rows int) *http.Response {
	return httpResponse(200, fmt.Sprintf(`{"num_rows_inserted":%d}`, rows))
}

func appendFailure(status int) *http.Response {
	code := map[int]string{400: "bad_request", 401: "unauthorized", 429: "too_many_requests", 503: "service_unavailable"}[status]
	return httpResponse(status, fmt.Sprintf(`{"error":{"code":%q,"message":"append failed","details":{"reason":"test"}}}`, code))
}

func TestAppendStreamBatchBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options AppendStreamOptions
	}{
		{"rows", AppendStreamOptions{MaxBatchRows: 2}},
		{"bytes", AppendStreamOptions{TargetBatchBytes: 17}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var bodies []string
			tc.options.MaxConcurrentBatches, tc.options.FlushInterval = 1, time.Hour
			stream := newTestAppendStream(t, tc.options, func(r *http.Request) (*http.Response, error) {
				data, err := decodeCompressedRequestBody(r)
				if err != nil {
					return nil, err
				}
				bodies = append(bodies, string(data))
				return appendSuccess(len(strings.Split(string(data), "\n"))), nil
			})
			for id := range 3 {
				row := map[string]int{"id": id}
				require.NoError(t, stream.Send(t.Context(), row))
				row["id"] = 99 // Admitted data must no longer depend on the caller's value.
			}
			report, err := stream.Shutdown(t.Context())
			require.NoError(t, err)
			require.EqualValues(t, 3, report.CommittedRows)
			require.Equal(t, []string{"{\"id\":0}\n{\"id\":1}", "{\"id\":2}"}, bodies)
		})
	}
}

func TestAppendStreamFlushesPartialBatchOnTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		stream := newTestAppendStream(t, AppendStreamOptions{FlushInterval: time.Second}, func(*http.Request) (*http.Response, error) {
			calls.Add(1)
			return appendSuccess(1), nil
		})
		require.NoError(t, stream.Send(t.Context(), map[string]int{"id": 1}))
		synctest.Wait()
		require.Zero(t, calls.Load())
		synctest.Sleep(time.Second)
		require.EqualValues(t, 1, calls.Load())
		_, err := stream.Shutdown(t.Context())
		require.NoError(t, err)
	})
}

func TestAppendStreamBackpressureAndCanceledSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		stream := newTestAppendStream(t, AppendStreamOptions{TargetBatchBytes: 1, MaxBufferedBytes: 9}, func(*http.Request) (*http.Response, error) {
			<-release
			return appendSuccess(1), nil
		})
		require.NoError(t, stream.Send(t.Context(), map[string]int{"id": 1}))
		synctest.Wait()
		require.ErrorIs(t, stream.TrySend(map[string]int{"id": 2}), ErrAppendStreamFull)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- stream.Send(ctx, map[string]int{"id": 2}) }()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("full stream admitted a row: %v", err)
		default:
		}
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		unblock()
		require.NoError(t, stream.Send(t.Context(), map[string]int{"id": 3}))
		report, err := stream.Shutdown(t.Context())
		require.NoError(t, err)
		require.EqualValues(t, 2, report.CommittedRows)
		require.EqualValues(t, 1, report.DroppedRows)
		require.Zero(t, stream.Stats().PendingBytes)
	})
}

func TestAppendStreamFlushAccountsOnlyItsPrefix(t *testing.T) {
	for _, mode := range []string{"success", "stop on failure", "canceled wait"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				defer unblock()
				calls := 0
				stream := newTestAppendStream(t, AppendStreamOptions{TargetBatchBytes: 1, MaxConcurrentBatches: 1, FlushInterval: time.Hour}, func(*http.Request) (*http.Response, error) {
					calls++
					<-release
					if mode == "stop on failure" {
						return appendFailure(400), nil
					}
					return appendSuccess(1), nil
				})
				require.NoError(t, stream.Send(t.Context(), map[string]int{"id": 1}))
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan streamResult, 1)
				go func() { report, err := stream.Flush(ctx); done <- streamResult{report: report, err: err} }()
				synctest.Wait() // Flush has enqueued its barrier and is waiting for the first batch.
				require.NoError(t, stream.Send(t.Context(), map[string]int{"id": 2}))
				if mode == "canceled wait" {
					cancel()
					result := <-done
					require.ErrorIs(t, result.err, context.Canceled)
					require.Zero(t, result.report)
				}
				unblock()
				synctest.Wait()
				if mode != "canceled wait" {
					result := <-done
					require.Equal(t, mode == "stop on failure", result.err != nil)
					require.EqualValues(t, 1, result.report.AcceptedRows)
				} else {
					require.EqualValues(t, 1, stream.Stats().LastReport.CommittedRows)
				}
				final, err := stream.Shutdown(t.Context())
				require.Equal(t, mode == "stop on failure", err != nil)
				require.EqualValues(t, 1, final.AcceptedRows)
				if mode == "stop on failure" {
					require.EqualValues(t, 1, final.FailedRows)
					require.Equal(t, 1, calls)
				} else {
					require.EqualValues(t, 1, final.CommittedRows)
				}
				require.Zero(t, stream.Stats().PendingRows)
			})
		})
	}
}

func TestAppendStreamFailurePoliciesAndDiagnosticOwnership(t *testing.T) {
	for _, policy := range []AppendFailurePolicy{AppendFailureStop, AppendFailureContinue} {
		t.Run(fmt.Sprint(policy), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				defer unblock()
				calls := 0
				stream := newTestAppendStream(t, AppendStreamOptions{FailurePolicy: policy, TargetBatchBytes: 1, MaxConcurrentBatches: 1}, func(*http.Request) (*http.Response, error) {
					<-release
					calls++
					if calls == 1 {
						return appendFailure(400), nil
					}
					return appendSuccess(1), nil
				})
				for id := range 3 {
					require.NoError(t, stream.Send(t.Context(), map[string]int{"id": id}))
				}
				unblock()
				report, err := stream.Shutdown(t.Context())
				if policy == AppendFailureStop {
					require.Error(t, err)
					require.Equal(t, 1, calls)
					require.EqualValues(t, 3, report.FailedRows)
				} else {
					require.NoError(t, err)
					require.Equal(t, AppendDeliveryPartial, report.Outcome)
					require.EqualValues(t, 2, report.CommittedRows)
					require.EqualValues(t, 1, report.FailedRows)
				}
				failure := stream.Stats().LastFailure
				require.Equal(t, "bad_request", failure.Code)
				failure.Details[0] = '['
				require.True(t, json.Valid(stream.Stats().LastFailure.Details))
				require.Zero(t, stream.Stats().PendingBytes)
			})
		})
	}
}

func TestAppendStreamConcurrencyAndShutdownSettlement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rejected, unknown := make(chan struct{}), make(chan struct{})
		releaseRejected := sync.OnceFunc(func() { close(rejected) })
		releaseUnknown := sync.OnceFunc(func() { close(unknown) })
		defer releaseRejected()
		defer releaseUnknown()
		var calls atomic.Int32
		stream := newTestAppendStream(t, AppendStreamOptions{TargetBatchBytes: 1, MaxConcurrentBatches: 2}, func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			body, err := decodeCompressedRequestBody(r)
			if err != nil {
				return nil, err
			}
			if strings.Contains(string(body), `"id":0`) {
				<-rejected
				return appendFailure(400), nil
			}
			<-unknown
			return appendFailure(503), nil
		})
		for id := range 3 {
			require.NoError(t, stream.Send(t.Context(), map[string]int{"id": id}))
		}
		synctest.Wait()
		require.EqualValues(t, 2, calls.Load(), "the third batch must remain queued")
		releaseRejected()
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan streamResult, 1)
		go func() { report, err := stream.Shutdown(ctx); done <- streamResult{report: report, err: err} }()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("shutdown did not wait for the in-flight batch")
		default:
		}
		cancel()
		waiting := <-done
		require.ErrorIs(t, waiting.err, context.Canceled)
		require.Zero(t, waiting.report)
		releaseUnknown()
		report, err := stream.Shutdown(t.Context())
		require.Equal(t, AppendOutcomeAmbiguous, requireError(t, err).AppendDetails.Status)
		require.EqualValues(t, 1, report.AmbiguousRows)
		require.EqualValues(t, 2, report.FailedRows)
		require.Equal(t, AppendDeliveryAmbiguous, report.Outcome)
		require.EqualValues(t, 2, calls.Load())
		require.Zero(t, stream.Stats().PendingBytes)
	})
}

func TestAppendStreamConcurrentSendAndShutdown(t *testing.T) {
	var mu sync.Mutex
	seen := make(map[int]bool)
	stream := newTestAppendStream(t, AppendStreamOptions{MaxBatchRows: 1}, func(r *http.Request) (*http.Response, error) {
		body, err := decodeCompressedRequestBody(r)
		if err != nil {
			return nil, err
		}
		var row map[string]int
		if err := json.Unmarshal(body, &row); err != nil {
			return nil, err
		}
		mu.Lock()
		if seen[row["id"]] {
			t.Errorf("duplicate row %d", row["id"])
		}
		seen[row["id"]] = true
		mu.Unlock()
		return appendSuccess(1), nil
	})
	require.NoError(t, stream.Send(t.Context(), map[string]int{"id": 100}))
	start := make(chan struct{})
	results := make(chan error, 32)
	var producers sync.WaitGroup
	for id := range 32 {
		producers.Go(func() { <-start; results <- stream.Send(t.Context(), map[string]int{"id": id}) })
	}
	done := make(chan streamResult, 1)
	go func() {
		<-start
		report, err := stream.Shutdown(t.Context())
		done <- streamResult{report: report, err: err}
	}()
	close(start)
	producers.Wait()
	accepted := 1
	for range 32 {
		if err := <-results; err == nil {
			accepted++
		} else {
			require.ErrorIs(t, err, ErrAppendStreamClosed)
		}
	}
	final := <-done
	require.NoError(t, final.err)
	require.EqualValues(t, accepted, final.report.AcceptedRows)
	require.EqualValues(t, accepted, final.report.CommittedRows)
	mu.Lock()
	require.Len(t, seen, accepted)
	mu.Unlock()
	again, err := stream.Shutdown(t.Context())
	require.NoError(t, err)
	require.Equal(t, final.report, again)
	require.ErrorIs(t, stream.TrySend(map[string]int{"id": 99}), ErrAppendStreamClosed)
}

func TestAppendStreamEncodesLargeFloatValuesAsFloatTokens(t *testing.T) {
	var body string
	stream := newTestAppendStream(t, AppendStreamOptions{}, func(r *http.Request) (*http.Response, error) {
		data, err := decodeCompressedRequestBody(r)
		if err != nil {
			return nil, err
		}
		body = string(data)
		return appendSuccess(1), nil
	})
	row := largeFloatAppendRow{
		ID:       42,
		Small:    1.5,
		Large:    18022417839848888,
		Negative: -18022202128902568,
		Float32:  1e20,
		Exact:    1 << 54,
		Exponent: 1e21,
		Quoted:   18022417839848888,
		Raw:      json.Number("18022417839848888"),
		Nested: map[string]any{
			"items": []any{1e20, map[string]any{"negative": -18022202128902568.0}},
		},
	}
	require.NoError(t, stream.Send(t.Context(), row))
	_, err := stream.Shutdown(t.Context())
	require.NoError(t, err)
	require.Equal(t, `{"id":42,"small":1.5,"large":18022417839848888.0,"negative":-18022202128902568.0,"float32":100000002004087734272.0,"exact":18014398509481984,"exponent":1e+21,"quoted":"18022417839848890","raw":18022417839848888,"nested":{"items":[100000000000000000000.0,{"negative":-18022202128902568.0}]}}`, body)
}

func TestAppendStreamKeepsStandardRowEncodingOutsideLargeFloats(t *testing.T) {
	for _, tc := range []struct {
		name string
		row  any
	}{
		{"nil containers", map[string]any{"slice": []int(nil), "object": map[string]int(nil)}},
		{"omitempty and html escaping", struct {
			Empty float64 `json:"empty,omitempty"`
			Text  string  `json:"text"`
		}{0, "<&>"}},
		{"raw message", map[string]json.RawMessage{"raw": json.RawMessage(`{"nested":18022417839848888}`)}},
		{"custom marshaler", literalAppendRow{}},
		{"time and bytes", map[string]any{"time": time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), "data": []byte("hi")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var body string
			stream := newTestAppendStream(t, AppendStreamOptions{}, func(r *http.Request) (*http.Response, error) {
				data, err := decodeCompressedRequestBody(r)
				if err != nil {
					return nil, err
				}
				body = string(data)
				return appendSuccess(1), nil
			})
			expected, err := json.Marshal(tc.row)
			require.NoError(t, err)
			require.NoError(t, stream.Send(t.Context(), tc.row))
			_, err = stream.Shutdown(t.Context())
			require.NoError(t, err)
			require.Equal(t, string(expected), body)
		})
	}
}

type largeFloatAppendRow struct {
	ID       int64          `json:"id"`
	Small    float64        `json:"small"`
	Large    float64        `json:"large"`
	Negative float64        `json:"negative"`
	Float32  float32        `json:"float32"`
	Exact    float64        `json:"exact"`
	Exponent float64        `json:"exponent"`
	Quoted   float64        `json:"quoted,string"`
	Raw      json.Number    `json:"raw"`
	Nested   map[string]any `json:"nested"`
}

type literalAppendRow struct{}

func (literalAppendRow) MarshalJSON() ([]byte, error) {
	return []byte(`{"custom":18022417839848888}`), nil
}

func TestMarshalAppendRow(t *testing.T) {
	line, err := MarshalAppendRow(map[string]any{"id": 1, "value": 18022417839848888.0})
	require.NoError(t, err)
	require.Equal(t, `{"id":1,"value":18022417839848888.0}`, string(line))

	_, err = MarshalAppendRow([]int{1})
	require.ErrorIs(t, err, ErrAppendRowInvalid)
	_, err = MarshalAppendRow(map[string]float64{"value": math.NaN()})
	require.ErrorIs(t, err, ErrAppendRowInvalid)
	_, err = MarshalAppendRow(map[string]string{"data": strings.Repeat("x", 8*1024*1024)})
	require.ErrorIs(t, err, ErrAppendRowTooLarge)
}

func TestAppendStreamRejectsUnsendableRows(t *testing.T) {
	stream := newTestAppendStream(t, AppendStreamOptions{}, func(*http.Request) (*http.Response, error) {
		t.Error("invalid row was dispatched")
		return appendSuccess(0), nil
	})
	require.ErrorIs(t, stream.TrySend([]int{1}), ErrAppendRowInvalid)
	require.ErrorIs(t, stream.Send(t.Context(), nil), ErrAppendRowInvalid)
	require.ErrorIs(t, stream.TrySend(map[string]string{"data": strings.Repeat("x", 8*1024*1024)}), ErrAppendRowTooLarge)
	require.ErrorIs(t, stream.TrySend(map[string]float64{"value": math.NaN()}), ErrAppendRowInvalid)
	report, err := stream.Shutdown(t.Context())
	require.NoError(t, err)
	require.Zero(t, report.AcceptedRows)
	require.EqualValues(t, 3, report.DroppedRows, "Send failures do not count as TrySend drops")
}

func TestAppendStreamShutdownDuringRowEncoding(t *testing.T) {
	stream := newTestAppendStream(t, AppendStreamOptions{}, func(*http.Request) (*http.Response, error) {
		t.Error("a row rejected during shutdown reached transport")
		return appendSuccess(0), nil
	})
	row := blockedRow{started: make(chan struct{}), release: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- stream.TrySend(row) }()
	<-row.started
	_, err := stream.Shutdown(t.Context())
	close(row.release)
	require.NoError(t, err)
	require.ErrorIs(t, <-done, ErrAppendStreamClosed)
	require.Zero(t, stream.Stats().AcceptedRows)
	require.Zero(t, stream.Stats().DroppedByReason.BufferFull)
}

type blockedRow struct{ started, release chan struct{} }

func (row blockedRow) MarshalJSON() ([]byte, error) {
	close(row.started)
	<-row.release
	return []byte(`{"id":1}`), nil
}

func TestAppendStreamOptionsAndFIFOBudget(t *testing.T) {
	table := newTestClient(t, func(*http.Request) (*http.Response, error) { return appendSuccess(0), nil }).Table("events")
	for _, options := range []AppendStreamOptions{
		{FailurePolicy: AppendFailurePolicy(99)},
		{TargetBatchBytes: -1},
		{TargetBatchBytes: maxAppendBodyBytes + 1},
		{MaxBatchRows: -1},
		{MaxBatchRows: maxAppendRows + 1},
		{FlushInterval: -time.Second},
		{MaxBufferedBytes: -1},
		{MaxConcurrentBatches: -1},
		{MaxConcurrentBatches: maxAppendConcurrentBatches + 1},
		{AttemptTimeout: new(-time.Second)},
		{Retry: &AppendRetryOptions{MaxRetries: -1}},
		{Retry: &AppendRetryOptions{InitialBackoff: 2 * time.Second, MaxBackoff: time.Second}},
	} {
		_, err := table.AppendStream(options)
		require.Equal(t, ErrorKindConfigInvalid, requireError(t, err).Kind)
	}

	synctest.Test(t, func(t *testing.T) {
		budget := newAppendByteBudget(10)
		require.NoError(t, budget.acquire(t.Context(), 6))

		ctx1, cancel1 := context.WithCancel(t.Context())
		defer cancel1()
		waiter1 := make(chan error, 1)
		go func() { waiter1 <- budget.acquire(ctx1, 8) }()
		synctest.Wait()

		// A smaller waiter must not bypass the older blocked waiter even though 2 <= 10-6.
		require.False(t, budget.tryAcquire(2))
		waiter2 := make(chan error, 1)
		go func() { waiter2 <- budget.acquire(t.Context(), 2) }()
		synctest.Wait()
		select {
		case err := <-waiter2:
			t.Fatalf("smaller waiter bypassed blocked head waiter: %v", err)
		default:
		}

		// Cancelling the head waiter drains the queue and grants capacity to waiter2.
		cancel1()
		require.ErrorIs(t, <-waiter1, context.Canceled)
		require.NoError(t, <-waiter2)
		budget.release(8)
	})
}

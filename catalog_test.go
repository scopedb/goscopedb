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
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCatalogConditionalWorkflow(t *testing.T) {
	calls := 0
	client := newTestClient(t, func(r *http.Request) (*http.Response, error) {
		calls++
		require.Equal(t, "/v1/catalog/databases/scopedb/schemas/public/tables/events.a%2Fb", r.URL.EscapedPath())
		var body string
		switch calls {
		case 1:
			require.Equal(t, http.MethodGet, r.Method)
			body = `{"name":"events.a/b","columns":[{"name":"id","data_type":"int"}]}`
		case 2, 3:
			require.Equal(t, http.MethodPut, r.Method)
			require.Equal(t, `"7"`, r.Header.Get("If-Match"))
			require.Equal(t, calls == 2, r.URL.Query().Get("dry_run") == "true")
			require.Empty(t, r.Header.Get("Content-Encoding"))
			data, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			require.JSONEq(t, `{"name":"events.a/b","comment":"edited","columns":[{"name":"id","data_type":"int"}],"distinct":{}}`, string(data))
			body = `{"before":{"name":"events.a/b"},"after":{"name":"events.a/b","comment":"edited"},"destructive":false}`
		case 4:
			require.Equal(t, http.MethodDelete, r.Method)
			require.Equal(t, `"8"`, r.Header.Get("If-Match"))
			require.Equal(t, "true", r.URL.Query().Get("allow_destructive"))
			body = `{"before":{"name":"events.a/b"},"after":null,"destructive":true}`
		default:
			t.Errorf("unexpected request %d", calls)
		}
		resp := httpResponse(200, body)
		resp.Header.Set("ETag", `"7"`)
		if calls >= 3 {
			resp.Header.Set("ETag", `"8"`)
		}
		return resp, nil
	})
	resource := client.Table("events.a/b").Catalog()
	snapshot, err := resource.Get(t.Context())
	require.NoError(t, err)
	snapshot.Definition.Comment = new("edited")
	plan, err := resource.Apply(t.Context(), snapshot.Definition, CatalogOptions{DryRun: true, ExpectedVersion: snapshot.Version})
	require.NoError(t, err)
	require.Equal(t, snapshot.Version, plan.Version)
	result, err := resource.Apply(t.Context(), snapshot.Definition, CatalogOptions{ExpectedVersion: plan.Version})
	require.NoError(t, err)
	require.Equal(t, "edited", *result.After.Comment)
	deleted, err := resource.Delete(t.Context(), CatalogOptions{ExpectedVersion: result.Version, AllowDestructive: true})
	require.NoError(t, err)
	require.True(t, deleted.Destructive)
	require.Nil(t, deleted.After)
	require.Equal(t, 4, calls)
}

func TestCatalogRawPreservesUnknownNestedFields(t *testing.T) {
	const definition = `{"name":"events","columns":[{"name":"id","data_type":"int","future":true}]}`
	client := newTestClient(t, func(r *http.Request) (*http.Response, error) {
		body := definition
		if r.Method == http.MethodPut {
			data, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			require.JSONEq(t, definition, string(data))
			body = `{"before":` + definition + `,"after":` + definition + `,"destructive":false}`
		}
		resp := httpResponse(200, body)
		resp.Header.Set("ETag", `"1"`)
		return resp, nil
	})
	resource := client.Table("events").Catalog()
	_, err := resource.Get(t.Context())
	require.ErrorContains(t, err, "use Raw")
	snapshot, err := resource.Raw().Get(t.Context())
	require.NoError(t, err)
	result, err := resource.Raw().Apply(t.Context(), snapshot.Definition, CatalogOptions{ExpectedVersion: snapshot.Version})
	require.NoError(t, err)
	require.JSONEq(t, definition, string(result.After))
	_, err = client.Catalog().Raw().Delete(t.Context())
	require.Equal(t, ErrorKindConfigInvalid, requireError(t, err).Kind)
}

func TestCatalogTransportFailures(t *testing.T) {
	client := newTestClient(t, func(*http.Request) (*http.Response, error) {
		return nil, io.ErrUnexpectedEOF
	})
	catalog := client.Catalog()
	_, err := catalog.Get(t.Context())
	require.True(t, requireError(t, err).Retryable)
	_, err = catalog.Apply(t.Context(), &CatalogDocument{}, CatalogOptions{DryRun: true})
	require.True(t, requireError(t, err).Retryable)
	_, err = catalog.Apply(t.Context(), &CatalogDocument{})
	failure := requireError(t, err)
	require.Equal(t, CatalogMutationUnknown, failure.CatalogOutcome)
	require.False(t, failure.Retryable)

	cancelled := newTestClient(t, func(*http.Request) (*http.Response, error) {
		return nil, context.Canceled
	})
	_, err = cancelled.Catalog().Get(t.Context())
	require.False(t, requireError(t, err).Retryable)
}

func TestCatalogMutationOutcome(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    int
		body      string
		readError bool
		dryRun    bool
		code      string
		outcome   CatalogMutationOutcome
		retryable bool
	}{
		{"version conflict", 412, `{"error":{"code":"precondition_failed","message":"stale"}}`, false, false, "precondition_failed", CatalogMutationRejected, false},
		{"rate limited", 429, `{"error":{"code":"too_many_requests","message":"busy"}}`, false, false, "too_many_requests", CatalogMutationRejected, true},
		{"unauthorized", 401, `{"error":{"code":"unauthorized","message":"missing credentials"}}`, false, false, "unauthorized", CatalogMutationRejected, false},
		{"forbidden", 403, `{"error":{"code":"forbidden","message":"access denied"}}`, false, false, "forbidden", CatalogMutationRejected, false},
		{"empty error code", 412, `{"error":{"code":"","message":"stale"}}`, false, false, "", CatalogMutationUnknown, false},
		{"mismatched error code", 412, `{"error":{"code":"internal_server_error","message":"stale"}}`, false, false, "internal_server_error", CatalogMutationUnknown, false},
		{"missing error message", 412, `{"error":{"code":"precondition_failed"}}`, false, false, "precondition_failed", CatalogMutationUnknown, false},
		{"legacy unwrapped error", 412, `{"code":"precondition_failed","message":"stale"}`, false, false, "", CatalogMutationUnknown, false},
		{"gateway", 502, "response lost", false, false, "", CatalogMutationUnknown, false},
		{"truncated acknowledgement", 200, "", true, false, "", CatalogMutationUnknown, false},
		{"missing acknowledgement", 200, `{}`, false, false, "", CatalogMutationUnknown, false},
		{"truncated preview", 200, "", true, true, "", "", true},
		{"unavailable preview", 503, `{"error":{"code":"service_unavailable","message":"busy"}}`, false, true, "service_unavailable", "", true},
		{"inconsistent preview", 503, `{"error":{"code":"bad_request","message":"invalid"}}`, false, true, "bad_request", "", false},
		{"gateway preview", 502, "response lost", false, true, "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newTestClient(t, func(*http.Request) (*http.Response, error) {
				resp := httpResponse(tc.status, tc.body)
				resp.Header.Set("X-Request-ID", "catalog-request")
				if tc.readError {
					resp.Body = errorReadCloser{io.ErrUnexpectedEOF}
				}
				return resp, nil
			})
			_, err := client.Catalog().Apply(t.Context(), &CatalogDocument{}, CatalogOptions{DryRun: tc.dryRun})
			failure := requireError(t, err)
			require.Equal(t, tc.code, failure.Code)
			require.Equal(t, tc.outcome, failure.CatalogOutcome)
			require.Equal(t, tc.retryable, failure.Retryable)
			require.Equal(t, "catalog-request", failure.RequestID)
			if tc.readError {
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			}
		})
	}
}

func TestTableIdentifierEscapesConfiguredParts(t *testing.T) {
	table := &Table{Database: "analytics`archive", Schema: "event\nlogs", Name: "request\\completed"}
	require.Equal(t, "`analytics\\`archive`.`event\\nlogs`.`request\\\\completed`", table.Identifier())
	table.Schema = ""
	require.Equal(t, "`analytics\\`archive`.`public`.`request\\\\completed`", table.Identifier())
}

func TestCatalogErrorCertaintyPreservesDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		mode    string
		status  int
		code    string
		outcome CatalogMutationOutcome
	}{
		{"write", 412, "precondition_failed", CatalogMutationRejected},
		{"write", 408, "request_timeout", CatalogMutationUnknown},
		{"write", 503, "service_unavailable", CatalogMutationUnknown},
		{"read", 412, "precondition_failed", ""},
		{"preview", 412, "precondition_failed", ""},
	} {
		t.Run(tc.code+"/"+tc.mode, func(t *testing.T) {
			client := newTestClient(t, func(*http.Request) (*http.Response, error) {
				return httpResponse(tc.status, `{"error":{"code":"`+tc.code+`","message":"failed","details":{"reason":"test"}},"request_id":"catalog-request"}`), nil
			})
			resource := client.Table("events").Catalog()
			var err error
			if tc.mode == "read" {
				_, err = resource.Get(t.Context())
			} else {
				_, err = resource.Apply(t.Context(), &CatalogTable{Name: "events"}, CatalogOptions{DryRun: tc.mode == "preview"})
			}
			failure := requireError(t, err)
			require.Equal(t, tc.code, failure.Code)
			require.Equal(t, "catalog-request", failure.RequestID)
			require.JSONEq(t, `{"reason":"test"}`, string(failure.Details))
			require.Equal(t, tc.outcome, failure.CatalogOutcome)
			require.False(t, failure.Retryable)
		})
	}
}

func TestCatalogSearchAnalyzerRoundTrip(t *testing.T) {
	data, err := (&CatalogSearchAnalyzer{}).MarshalJSON()
	require.NoError(t, err)
	require.JSONEq(t, `{"patterns":[]}`, string(data))

	definition := func(field string) string {
		return `{"name":"events","distinct":{},"columns":[{"name":"msg","data_type":"string","indexes":[{"type":"search"` + field + `}]}]}`
	}
	for _, tc := range []struct {
		name  string
		field string
		want  *CatalogSearchAnalyzer
	}{
		{"omitted", "", nil},
		{"null", `,"analyzer":null`, nil},
		{"default", `,"analyzer":{}`, nil},
		{"disabled", `,"analyzer":{"patterns":[]}`, &CatalogSearchAnalyzer{Patterns: []string{}}},
		{"custom", `,"analyzer":{"patterns":["[A-Za-z0-9_]+","req-[0-9]+"]}`, &CatalogSearchAnalyzer{Patterns: []string{"[A-Za-z0-9_]+", "req-[0-9]+"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newTestClient(t, func(r *http.Request) (*http.Response, error) {
				body := definition(tc.field)
				if r.Method == http.MethodPut {
					expected := body
					if tc.want == nil {
						expected = definition("")
					}
					data, err := io.ReadAll(r.Body)
					require.NoError(t, err)
					require.JSONEq(t, expected, string(data))
					body = `{"before":null,"after":` + expected + `,"destructive":false}`
				}
				resp := httpResponse(200, body)
				resp.Header.Set("ETag", `"1"`)
				return resp, nil
			})
			resource := client.Table("events").Catalog()
			snapshot, err := resource.Get(t.Context())
			require.NoError(t, err)
			require.Equal(t, tc.want, snapshot.Definition.Columns[0].Indexes[0].Analyzer)
			result, err := resource.Apply(t.Context(), snapshot.Definition)
			require.NoError(t, err)
			require.Equal(t, tc.want, result.After.Columns[0].Indexes[0].Analyzer)
		})
	}
}

func TestCatalogRejectsUnsupportedSearchIndexes(t *testing.T) {
	for _, field := range []string{
		`"future":1`, `"analyzer":"log"`, `"analyzer":"custom"`, `"analyzer":123`, `"analyzer":[]`, `"analyzer":true`,
		`"analyzer":{"patterns":[],"future":1}`, `"analyzer":{"future":1}`, `"analyzer":{"patterns":null}`,
		`"analyzer":{"patterns":["a",null]}`, `"analyzer":{"patterns":[1]}`,
	} {
		t.Run(field, func(t *testing.T) {
			client := newTestClient(t, func(*http.Request) (*http.Response, error) {
				resp := httpResponse(200, `{"columns":[{"indexes":[{"type":"search",`+field+`}]}]}`)
				resp.Header.Set("ETag", `"1"`)
				return resp, nil
			})
			_, err := client.Table("events").Catalog().Get(t.Context())
			require.ErrorContains(t, err, "use Raw")
		})
	}
}

func TestCatalogSearchAnalyzerRequiresPatterns(t *testing.T) {
	var analyzer CatalogSearchAnalyzer
	for _, data := range []string{`{}`, `null`, `"log"`, `[]`, `{"patterns":null}`} {
		require.Error(t, analyzer.UnmarshalJSON([]byte(data)), data)
	}
	require.NoError(t, analyzer.UnmarshalJSON([]byte(`{"patterns":["custom"]}`)))
	require.Equal(t, []string{"custom"}, analyzer.Patterns)
}

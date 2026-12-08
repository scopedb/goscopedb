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
	"net/http"
	"net/http/httptest"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClientWireRequests(t *testing.T) {
	for _, tc := range []struct {
		name   string
		codec  Compression
		client string
	}{
		{name: "defaults"},
		{name: "overrides", codec: CompressionGzip, client: "scopedb-cli/0.3.0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := uuid.NewString()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "Bearer test-key", r.Header.Get("Authorization"))
				if tc.client == "" {
					assert.Regexp(t, `^goscopedb/(dev|[0-9]+\.[0-9]+\.[0-9]+([-+][0-9A-Za-z.+-]+)?)$`, r.Header.Get("X-ScopeDB-Client"))
				} else {
					assert.Equal(t, tc.client, r.Header.Get("X-ScopeDB-Client"))
				}
				if r.Method == http.MethodGet {
					assert.Equal(t, "/proxy/v1/catalog/databases/db%2Farchive/schemas/public/tables/events%3F%23%2Fraw", r.URL.EscapedPath())
					w.Header().Set("ETag", `"1"`)
					_, _ = w.Write([]byte(`{"name":"events?#/raw"}`))
					return
				}
				assert.Equal(t, http.MethodPost, r.Method)
				wantCodec := tc.codec
				if wantCodec == "" {
					wantCodec = CompressionZstd
				}
				assert.Equal(t, string(wantCodec), r.Header.Get("Content-Encoding"))
				body, err := decodeCompressedRequestBody(r)
				if !assert.NoError(t, err) {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if strings.HasSuffix(r.URL.Path, "/statements") {
					assert.Equal(t, "/proxy/v1/statements", r.URL.Path)
					assert.Equal(t, strconv.Itoa(len(body)), r.Header.Get("X-ScopeDB-Uncompressed-Content-Length"))
					assert.Equal(t, "", r.URL.RawQuery)
					assert.JSONEq(t, `{"statement":"SELECT 42","format":"json"}`, string(body))
					_, _ = w.Write([]byte(statementJSON(id, "finished", finishedResult)))
				} else {
					assert.Equal(t, "/proxy/v1/catalog/databases/db%2Farchive/schemas/public/tables/events%3F%23%2Fraw/ingest", r.URL.EscapedPath())
					assert.Equal(t, "application/x-ndjson", r.Header.Get("Content-Type"))
					assert.Equal(t, "{}\n\n  \n{}", string(body))
					_, _ = w.Write([]byte(`{"status":"committed","num_rows_inserted":2}`))
				}
			}))
			t.Cleanup(server.Close)
			client, err := NewClient(Config{Endpoint: server.URL + "/proxy", APIKey: "test-key", Compression: tc.codec, Client: tc.client})
			require.NoError(t, err)
			t.Cleanup(client.Close)
			result, err := client.Query(t.Context(), "SELECT 42")
			require.NoError(t, err)
			row, found, err := result.First()
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, int64(42), row["n"])
			table := client.Table("events?#/raw")
			table.Database = "db/archive"
			appended, err := table.AppendNDJSON(t.Context(), []byte("{}\n\n  \n{}"))
			require.NoError(t, err)
			require.EqualValues(t, 2, appended.NumRowsInserted)
			_, err = table.Catalog().Get(t.Context())
			require.NoError(t, err)
		})
	}
}

func TestNormalizeModuleVersion(t *testing.T) {
	for raw, want := range map[string]string{
		"v0.9.0":                               "0.9.0",
		"v0.9.0-rc.1":                          "0.9.0-rc.1",
		"v0.9.0+build.2":                       "0.9.0+build.2",
		"":                                     "dev",
		"(devel)":                              "dev",
		"v0.9":                                 "dev",
		"v0.9.00":                              "dev",
		"v0.9.0+dirty":                         "dev",
		"v0.0.0-20261208010203-abcdef123456":   "dev",
		"v0.9.1-0.20261208010203-abcdef123456": "dev",
		"v0.9.0-rc.1.0.20261208010203-abcdef123456": "dev",
	} {
		require.Equal(t, want, normalizeModuleVersion(raw), "version %q", raw)
	}
}

func TestSDKModuleVersion(t *testing.T) {
	sdk := debug.Module{Path: "github.com/scopedb/goscopedb", Version: "v0.9.0"}
	info := &debug.BuildInfo{Main: sdk}
	require.Equal(t, sdk.Version, sdkModuleVersion(info))

	info.Main = debug.Module{Path: "example.com/app", Version: "v1.2.3"}
	require.Empty(t, sdkModuleVersion(info))
	info.Deps = []*debug.Module{&sdk}
	require.Equal(t, sdk.Version, sdkModuleVersion(info))

	sdk.Replace = &debug.Module{Path: "example.com/fork", Version: "v0.9.1-rc.1"}
	require.Equal(t, sdk.Replace.Version, sdkModuleVersion(info))
	sdk.Replace = &debug.Module{Path: "../goscopedb"}
	require.Empty(t, sdkModuleVersion(info))
}

func TestClientRejectsInvalidClientHeader(t *testing.T) {
	for _, value := range []string{" ", " sdk", "sdk ", "sdk\nname", "sdk\tname", "sdk\x00name", "sdk\x7fname"} {
		_, err := NewClient(Config{Endpoint: "https://example.com", Client: value})
		require.Equal(t, ErrorKindConfigInvalid, requireError(t, err).Kind, "header %q", value)
	}
}

func TestClientRedirectPolicyAndOwnership(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/destination" {
			w.Header().Set("X-Request-ID", "redirect-request")
			http.Redirect(w, r, "/destination", http.StatusTemporaryRedirect)
			return
		}
		body, err := decodeCompressedRequestBody(r)
		assert.NoError(t, err)
		assert.Equal(t, `{}`, string(body))
		_, _ = w.Write([]byte(`{"status":"committed","num_rows_inserted":1}`))
	}))
	t.Cleanup(server.Close)
	owned, err := NewClient(Config{Endpoint: server.URL})
	require.NoError(t, err)
	t.Cleanup(owned.Close)
	_, err = owned.Table("events").AppendNDJSON(t.Context(), []byte(`{}`))
	require.NoError(t, err)

	transport := &trackedTransport{Transport: http.DefaultTransport.(*http.Transport).Clone()}
	t.Cleanup(transport.Transport.CloseIdleConnections)
	injected, err := NewClient(Config{Endpoint: server.URL, HTTPClient: &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}})
	require.NoError(t, err)
	_, err = injected.Table("events").AppendNDJSON(t.Context(), []byte(`{}`))
	require.Equal(t, http.StatusTemporaryRedirect, requireError(t, err).HTTPStatus)
	injected.Close()
	require.False(t, transport.closed, "the injected transport belongs to its caller")
}

func TestRedirectErrorsPreserveHTTPDiagnostics(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", "redirect-request")
		w.Header().Set("Retry-After", "2")
		http.Redirect(w, r, "/destination", http.StatusTemporaryRedirect)
	}))
	t.Cleanup(server.Close)
	refusal := errors.New("redirects disabled")
	httpClient := server.Client()
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return refusal }
	t.Cleanup(httpClient.CloseIdleConnections)
	client, err := NewClient(Config{Endpoint: server.URL, HTTPClient: httpClient})
	require.NoError(t, err)
	id := uuid.NewString()
	for _, operation := range []string{"append", "submit", "refresh", "cancel", "catalog read", "catalog write"} {
		t.Run(operation, func(t *testing.T) {
			var err error
			switch operation {
			case "append":
				_, err = client.Table("events").AppendNDJSON(t.Context(), []byte(`{}`))
			case "submit":
				statement := client.Statement("SELECT 42")
				_, err = statement.Submit(t.Context())
			case "refresh":
				_, err = client.StatementHandle(id).Refresh(t.Context())
			case "cancel":
				_, err = client.StatementHandle(id).Cancel(t.Context())
			case "catalog read":
				_, err = client.Table("events").Catalog().Get(t.Context())
			case "catalog write":
				_, err = client.Table("events").Catalog().Apply(t.Context(), &CatalogTable{Name: "events"})
			}
			require.ErrorIs(t, err, refusal)
			failure := requireError(t, err)
			require.Equal(t, http.StatusTemporaryRedirect, failure.HTTPStatus)
			require.Equal(t, "redirect-request", failure.RequestID)
			require.Equal(t, 2*time.Second, failure.RetryAfter)
			require.False(t, failure.Retryable)
			switch operation {
			case "append":
				require.Equal(t, AppendOutcomeAmbiguous, failure.AppendDetails.Status)
			case "submit":
				require.Nil(t, failure.StatementID)
			case "refresh", "cancel":
				require.Equal(t, id, *failure.StatementID)
			case "catalog write":
				require.Equal(t, CatalogMutationUnknown, failure.CatalogOutcome)
			case "catalog read":
				require.Empty(t, failure.CatalogOutcome)
			}
		})
	}
}

type trackedTransport struct {
	*http.Transport
	closed bool
}

func (t *trackedTransport) CloseIdleConnections() {
	t.closed = true
	t.Transport.CloseIdleConnections()
}

func TestClientRejectsUnsafeDestinations(t *testing.T) {
	for _, endpoint := range []string{"", "localhost:6543", "ftp://example.com", "https://user:password@example.com", "https://example.com?query=true", "https://example.com#fragment"} {
		_, err := NewClient(Config{Endpoint: endpoint})
		require.Equal(t, ErrorKindConfigInvalid, requireError(t, err).Kind, endpoint)
	}
	client := newTestClient(t, func(*http.Request) (*http.Response, error) {
		t.Error("unsafe destination reached transport")
		return nil, errors.New("unexpected request")
	})
	for _, name := range []string{"", ".", ".."} {
		_, err := client.Table(name).Catalog().Delete(t.Context(), CatalogOptions{AllowDestructive: true})
		require.Equal(t, ErrorKindConfigInvalid, requireError(t, err).Kind)
		_, err = client.Table(name).AppendNDJSON(t.Context(), []byte(`{}`))
		require.Error(t, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := client.Query(ctx, "SELECT 1")
	require.ErrorIs(t, err, context.Canceled)
	_, err = client.Table("events").AppendNDJSON(ctx, []byte(`{}`))
	require.ErrorIs(t, err, context.Canceled)
}

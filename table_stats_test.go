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
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTableStats(t *testing.T) {
	for _, tc := range []struct {
		name, database, schema, table, path, body string
		want                                      TableStats
	}{
		{
			name: "defaults", table: "events", path: "/scopedb/schemas/public/tables/events/stats",
			body: `{"num_rows":9007199254740993,"compressed_bytes":64,"uncompressed_bytes":9223372036854775807,"extra":{}}`,
			want: TableStats{NumRows: 9007199254740993, CompressedBytes: 64, UncompressedBytes: math.MaxInt64},
		},
		{
			name: "qualified", database: "db/archive", schema: "a b", table: "events%?#",
			path: "/db%2Farchive/schemas/a%20b/tables/events%25%3F%23/stats",
			body: `{"num_rows":null,"compressed_bytes":null,"uncompressed_bytes":null}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
			defer cancel()
			want, _ := ctx.Deadline()
			client, err := NewClient(Config{
				Endpoint: "https://example.com/base", APIKey: "test-key",
				HTTPClient: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					require.Equal(t, http.MethodGet, r.Method)
					require.Equal(t, "/base/v1/catalog/databases"+tc.path, r.URL.RequestURI())
					require.Equal(t, "Bearer test-key", r.Header.Get("Authorization"))
					require.Equal(t, clientHeader, r.Header.Get("X-ScopeDB-Client"))
					deadline, ok := r.Context().Deadline()
					require.True(t, ok)
					require.Equal(t, want, deadline)
					return httpResponse(http.StatusOK, tc.body), nil
				})},
			})
			require.NoError(t, err)
			t.Cleanup(client.Close)
			table := client.Table(tc.table)
			table.Database, table.Schema = tc.database, tc.schema
			stats, err := table.Stats(ctx)
			require.NoError(t, err)
			require.Equal(t, tc.want, stats)
		})
	}
}

func TestTableStatsInvalidResponse(t *testing.T) {
	for _, body := range []string{
		`{`, `null`, `[]`, `{}`, `{} {}`,
		`{"compressed_bytes":0,"uncompressed_bytes":0}`,
		`{"num_rows":0,"uncompressed_bytes":0}`,
		`{"num_rows":0,"compressed_bytes":0}`,
		`{"NUM_ROWS":0,"compressed_bytes":0,"uncompressed_bytes":0}`,
		`{"num_rows":0,"num_rows":1,"compressed_bytes":0,"uncompressed_bytes":0}`,
		`{"num_rows":1.0,"compressed_bytes":0,"uncompressed_bytes":0}`,
		`{"num_rows":0,"compressed_bytes":"1","uncompressed_bytes":0}`,
		`{"num_rows":0,"compressed_bytes":0,"uncompressed_bytes":true}`,
		`{"num_rows":-1,"compressed_bytes":0,"uncompressed_bytes":0}`,
		`{"num_rows":0,"compressed_bytes":-2,"uncompressed_bytes":0}`,
		`{"num_rows":0,"compressed_bytes":0,"uncompressed_bytes":-3}`,
		`{"num_rows":9223372036854775808,"compressed_bytes":0,"uncompressed_bytes":0}`,
	} {
		t.Run(body, func(t *testing.T) {
			client := newTestClient(t, func(*http.Request) (*http.Response, error) {
				resp := httpResponse(http.StatusOK, body)
				resp.Header.Set("X-Request-ID", "stats-request")
				return resp, nil
			})
			stats, err := client.Table("events").Stats(t.Context())
			failure := requireError(t, err)
			require.Equal(t, TableStats{}, stats)
			require.Equal(t, ErrorKindCatalogFailed, failure.Kind)
			require.Equal(t, http.StatusOK, failure.HTTPStatus)
			require.Equal(t, "stats-request", failure.RequestID)
		})
	}
}

func TestTableStatsHTTPError(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   string
	}{
		{http.StatusNotFound, "not_found"},
		{http.StatusForbidden, "forbidden"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			client := newTestClient(t, func(*http.Request) (*http.Response, error) {
				return httpResponse(tc.status, `{"error":{"code":"`+tc.code+`","message":"table unavailable"},"request_id":"stats-request"}`), nil
			})
			_, err := client.Table("events").Stats(t.Context())
			failure := requireError(t, err)
			require.Equal(t, ErrorKindCatalogFailed, failure.Kind)
			require.Equal(t, tc.status, failure.HTTPStatus)
			require.Equal(t, tc.code, failure.Code)
			require.Equal(t, "table unavailable", failure.Message)
			require.Equal(t, "stats-request", failure.RequestID)
			require.Empty(t, failure.CatalogOutcome)
		})
	}
}

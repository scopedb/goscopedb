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

package integration_test

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	scopedb "github.com/scopedb/goscopedb"
	"github.com/stretchr/testify/require"
)

func TestCatalogAppendAndStatementLifecycle(t *testing.T) {
	client := newClient(t, os.Getenv("SCOPEDB_API_KEY"))
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	table := client.Table("go_sdk_" + uuid.NewString())
	definition := &scopedb.CatalogTable{Name: table.Name, Columns: []scopedb.CatalogColumn{
		{Name: "i", DataType: scopedb.IntDataType}, {Name: "u", DataType: scopedb.UIntDataType}, {Name: "object", DataType: scopedb.ObjectDataType},
	}}
	plan, err := table.Catalog().Apply(ctx, definition, scopedb.CatalogOptions{DryRun: true})
	require.NoError(t, err)
	_, err = table.Catalog().Get(ctx)
	require.Equal(t, 404, requireError(t, err).HTTPStatus, "dry run must not create the table")
	cleanupTable(t, table)
	created, err := table.Catalog().Apply(ctx, definition, scopedb.CatalogOptions{ExpectedVersion: plan.Version})
	require.NoError(t, err)
	definition.Comment = new("updated")
	_, err = table.Catalog().Apply(ctx, definition, scopedb.CatalogOptions{ExpectedVersion: created.Version})
	require.NoError(t, err)
	_, err = table.Catalog().Delete(ctx, scopedb.CatalogOptions{ExpectedVersion: created.Version, AllowDestructive: true})
	require.Equal(t, 412, requireError(t, err).HTTPStatus)
	_, err = table.Catalog().Delete(ctx)
	require.Equal(t, 409, requireError(t, err).HTTPStatus)

	_, err = table.AppendNDJSON(ctx, []byte(`{"u":18446744073709551615}`))
	require.Equal(t, scopedb.AppendOutcomeFailed, requireError(t, err).AppendDetails.Status)
	_, err = table.AppendNDJSON(ctx, []byte(`{"i":-9223372036854775808,"u":9223372036854775807,"object":{"id":9007199254740993}}`))
	require.NoError(t, err)
	stream, err := table.AppendStream(scopedb.AppendStreamOptions{})
	require.NoError(t, err)
	require.NoError(t, stream.Send(ctx, map[string]any{"i": int64(1<<63 - 1), "u": uint64(1<<63 - 1)}))
	report, err := stream.Shutdown(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, report.CommittedRows)

	handle, err := client.Statement("FROM " + table.Identifier() + " ORDER BY i").Submit(ctx)
	require.NoError(t, err)
	result, err := handle.Wait(ctx)
	require.NoError(t, err)
	rows, err := result.ToObjects()
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, int64(-1<<63), rows[0]["i"])
	require.Equal(t, int64(1<<63-1), rows[1]["i"])
	require.Equal(t, uint64(1<<63-1), rows[0]["u"])
	var object map[string]any
	decoder := json.NewDecoder(strings.NewReader(rows[0]["object"].(string)))
	decoder.UseNumber()
	require.NoError(t, decoder.Decode(&object))
	require.Equal(t, map[string]any{"id": json.Number("9007199254740993")}, object)
	lateHandle := client.StatementHandle(handle.ID())
	late, err := lateHandle.Cancel(ctx)
	require.NoError(t, err)
	require.Equal(t, scopedb.StatementStatusFinished, late.Status)
	result, err = lateHandle.Wait(ctx)
	require.NoError(t, err)
	require.NotNil(t, result, "cancellation of a completed statement must preserve its result")

	result, err = client.Query(ctx, "SELECT '18446744073709551615'::uint AS u")
	require.NoError(t, err)
	row, found, err := result.First()
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, uint64(1<<64-1), row["u"])
	_, err = client.Query(ctx, "SELECT UNKNOWN_FUNCTION()")
	failure := requireError(t, err)
	require.Equal(t, "bad_request", failure.Code)
	require.NotNil(t, failure.StatementDetails)
	require.Equal(t, scopedb.StatementErrorCodeBadRequest, failure.StatementDetails.Code)
}

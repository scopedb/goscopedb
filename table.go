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
	"cmp"
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"strings"
)

// Table references a ScopeDB table.
type Table struct {
	c *Client

	// Database is the database name. Empty uses "scopedb" for REST APIs.
	Database string
	// Schema is the schema name. Empty uses "public" for REST APIs.
	Schema string
	// Name is the name of the table.
	Name string
}

// Table creates a new Table object with the given name.
func (c *Client) Table(tableName string) *Table {
	return &Table{
		c:    c,
		Name: tableName,
	}
}

// Catalog selects this table's complete definition for Get, Apply, Delete, or Raw.
// The selector captures the current database, schema, and name.
func (t *Table) Catalog() *CatalogResource[*CatalogTable] {
	return t.c.Catalog().Table(t.databaseName(), t.schemaName(), t.Name)
}

// TableStats holds row count and storage sizes for a table.
type TableStats struct {
	NumRows           int64 `json:"num_rows"`
	CompressedBytes   int64 `json:"compressed_bytes"`
	UncompressedBytes int64 `json:"uncompressed_bytes"`
}

// Stats returns the table's row count and storage sizes. A null count or size is reported as zero.
func (t *Table) Stats(ctx context.Context) (TableStats, error) {
	resource := append(t.Catalog().resource, "stats")
	data, resp, err := t.c.catalogRequest(ctx, http.MethodGet, resource, nil, CatalogOptions{}, maxDiagnosticBodyBytes)
	if err != nil {
		return TableStats{}, err
	}
	const missing = -1
	stats := &TableStats{NumRows: missing, CompressedBytes: missing, UncompressedBytes: missing}
	if err := json.Unmarshal(data, &stats); err != nil {
		return TableStats{}, newResponseError(resp, ErrorKindCatalogFailed, "invalid table stats response", err)
	}
	if stats == nil || stats.NumRows < 0 || stats.CompressedBytes < 0 || stats.UncompressedBytes < 0 {
		return TableStats{}, newResponseError(resp, ErrorKindCatalogFailed, "invalid table stats response: missing or negative count", nil)
	}
	return *stats, nil
}

// AppendNDJSON sends one caller-encoded NDJSON request of at most 8 MiB
// uncompressed and 200,000 rows. The body contains one JSON object per non-empty
// line. It uses Config.Compression and Config.WriteTimeout and makes one SDK
// attempt without batching or retries. An error with an unknown commit outcome
// may follow a remote commit; inspect Error.AppendDetails before replaying.
//
// Response bodies are limited to 64 KiB. Overflow returns an error matching
// [ErrResponseTooLarge].
func (t *Table) AppendNDJSON(ctx context.Context, ndjson []byte) (AppendRowsResult, error) {
	return t.c.appendNDJSON(ctx, t.databaseName(), t.schemaName(), t.Name, ndjson, t.c.writeTimeout)
}

// Identifier returns the quoted table identifier.
func (t *Table) Identifier() string {
	var b strings.Builder
	if t.Database != "" {
		b.WriteString(quoteIdentifier(t.Database))
		b.WriteByte('.')
		b.WriteString(quoteIdentifier(t.schemaName()))
		b.WriteByte('.')
	} else if t.Schema != "" {
		b.WriteString(quoteIdentifier(t.Schema))
		b.WriteByte('.')
	}
	b.WriteString(quoteIdentifier(t.Name))
	return b.String()
}

func (t *Table) databaseName() string {
	return cmp.Or(t.Database, "scopedb")
}

func (t *Table) schemaName() string {
	return cmp.Or(t.Schema, "public")
}

func quoteIdentifier(s string) string {
	const quote = '`'
	var b strings.Builder
	b.WriteRune(quote)
	for _, c := range s {
		switch c {
		case '\t':
			b.WriteString("\\t")
		case '\n':
			b.WriteString("\\n")
		case '\r':
			b.WriteString("\\r")
		case '\\':
			b.WriteString("\\\\")
		default:
			if c == quote {
				b.WriteRune('\\')
				b.WriteRune(c)
				break
			}

			if c < 0x20 {
				_, _ = fmt.Fprintf(&b, "\\x%02x", c)
				break
			}

			b.WriteRune(c)
		}
	}
	b.WriteRune(quote)
	return b.String()
}

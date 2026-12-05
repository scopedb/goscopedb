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
	"bytes"
	"encoding/json"
	"fmt"
)

// CatalogDocument defines the complete user catalog of a tenant.
type CatalogDocument struct {
	Databases []CatalogDatabase `json:"databases,omitempty"`
}

// CatalogDatabase defines a database and its schemas.
type CatalogDatabase struct {
	Name    string          `json:"name"`
	Comment *string         `json:"comment,omitempty"`
	Schemas []CatalogSchema `json:"schemas,omitempty"`
}

// CatalogSchema defines a schema, including its tables and views.
type CatalogSchema struct {
	Name    string         `json:"name"`
	Comment *string        `json:"comment,omitempty"`
	Tables  []CatalogTable `json:"tables,omitempty"`
	Views   []CatalogView  `json:"views,omitempty"`
}

// CatalogTable defines a table. Omitted collections are empty; omitted optional
// fields are cleared. Storage is accepted at creation and omitted from exports.
type CatalogTable struct {
	Name          string          `json:"name"`
	Comment       *string         `json:"comment,omitempty"`
	Columns       []CatalogColumn `json:"columns,omitempty"`
	PartitionBy   []string        `json:"partition_by,omitempty"`
	ClusterBy     []string        `json:"cluster_by,omitempty"`
	Distinct      CatalogDistinct `json:"distinct"`
	RetentionDays *int32          `json:"retention_days,omitempty"`
	Storage       json.RawMessage `json:"storage,omitempty"`
}

// CatalogColumn defines a stored or computed column and its additional indexes.
type CatalogColumn struct {
	Name       string               `json:"name"`
	DataType   DataType             `json:"data_type"`
	Expression *string              `json:"expression,omitempty"`
	Comment    *string              `json:"comment,omitempty"`
	Indexes    []CatalogColumnIndex `json:"indexes,omitempty"`
}

// CatalogColumnIndex defines an additional column index.
// Only Type "search" is supported. A nil Analyzer uses the server default patterns.
type CatalogColumnIndex struct {
	Type     string                 `json:"type"`
	Analyzer *CatalogSearchAnalyzer `json:"analyzer,omitempty"`
}

// UnmarshalJSON decodes a column index and accepts the "log" analyzer shorthand.
func (index *CatalogColumnIndex) UnmarshalJSON(data []byte) error {
	var wire struct {
		Type     string           `json:"type"`
		Analyzer *json.RawMessage `json:"analyzer"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil {
		return err
	}
	var analyzer *CatalogSearchAnalyzer
	if wire.Analyzer != nil {
		raw := bytes.TrimSpace(*wire.Analyzer)
		if len(raw) > 0 && raw[0] == '"' {
			var name string
			if err := json.Unmarshal(raw, &name); err != nil {
				return err
			}
			if name != "log" {
				return fmt.Errorf("unknown search analyzer %q", name)
			}
		} else {
			var err error
			analyzer, err = decodeSearchAnalyzer(raw, true)
			if err != nil {
				return err
			}
		}
	}
	*index = CatalogColumnIndex{Type: wire.Type, Analyzer: analyzer}
	return nil
}

// CatalogSearchAnalyzer defines token extraction patterns. Leave CatalogColumnIndex.Analyzer
// nil for server defaults. An explicit empty Patterns slice disables token extraction.
type CatalogSearchAnalyzer struct {
	Patterns []string `json:"patterns"`
}

// MarshalJSON encodes nil patterns as an empty array.
func (a CatalogSearchAnalyzer) MarshalJSON() ([]byte, error) {
	type wire CatalogSearchAnalyzer
	if a.Patterns == nil {
		a.Patterns = []string{}
	}
	return json.Marshal(wire(a))
}

// UnmarshalJSON decodes a search analyzer and requires an array of string patterns.
func (a *CatalogSearchAnalyzer) UnmarshalJSON(data []byte) error {
	analyzer, err := decodeSearchAnalyzer(data, false)
	if err != nil {
		return err
	}
	*a = *analyzer
	return nil
}

func decodeSearchAnalyzer(data []byte, allowEmpty bool) (*CatalogSearchAnalyzer, error) {
	var wire struct {
		Patterns json.RawMessage `json:"patterns"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil {
		return nil, err
	}
	if wire.Patterns == nil && allowEmpty {
		return nil, nil
	}
	var patterns []*string
	if wire.Patterns == nil || bytes.Equal(bytes.TrimSpace(wire.Patterns), []byte("null")) {
		return nil, fmt.Errorf("search analyzer requires a patterns array")
	}
	if err := json.Unmarshal(wire.Patterns, &patterns); err != nil {
		return nil, err
	}
	analyzer := &CatalogSearchAnalyzer{Patterns: make([]string, len(patterns))}
	for i, pattern := range patterns {
		if pattern == nil {
			return nil, fmt.Errorf("search analyzer patterns[%d] is null", i)
		}
		analyzer.Patterns[i] = *pattern
	}
	return analyzer, nil
}

// CatalogDistinct defines a table's distinct keys and ordering expressions.
type CatalogDistinct struct {
	On []string `json:"on,omitempty"`
	By []string `json:"by,omitempty"`
}

// CatalogView defines a view.
type CatalogView struct {
	Name      string  `json:"name"`
	Statement string  `json:"statement"`
	Comment   *string `json:"comment,omitempty"`
}

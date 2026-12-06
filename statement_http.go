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
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
)

const (
	statementResultFormat                 = "json"
	statementSubmissionOutcomeUnknownCode = "statement_submission_outcome_unknown"
)

type statementRequest struct {
	Statement      string  `json:"statement"`
	Format         string  `json:"format,omitempty"`
	TimeoutSeconds float64 `json:"timeout_seconds,omitempty"`
}

type statementResponse struct {
	ID       uuid.UUID         `json:"statement_id"`
	Progress StatementProgress `json:"progress"`
	Status   StatementStatus   `json:"status"`
	Created  time.Time         `json:"created_at"`

	// Error is required when the statement failed.
	Error *StatementErrorDetails `json:"error"`

	// ResultSet is set when the statement was successfully finished.
	ResultSet *statementResult `json:"result_set"`
}

func (r *statementResponse) isChunked() bool {
	return r != nil && r.Status == StatementStatusFinished && r.ResultSet != nil && r.ResultSet.Delivery == statementResultDeliveryChunked
}

type statementResultDelivery string

const (
	statementResultDeliveryInline  statementResultDelivery = "inline"
	statementResultDeliveryChunked statementResultDelivery = "chunked"
)

type statementResultChunk struct {
	NumRows           *uint64 `json:"num_rows"`
	UncompressedBytes *uint64 `json:"uncompressed_bytes"`
}

type statementChunkResponse struct {
	Rows json.RawMessage `json:"rows"`
}

type statementResult struct {
	Metadata *statementResultMetadata `json:"metadata"`
	Format   string                   `json:"format"`
	Delivery statementResultDelivery  `json:"delivery"`
	Chunks   []*statementResultChunk  `json:"chunks"`
	Rows     json.RawMessage          `json:"rows"`
	rows     [][]*string
}

type statementResultMetadata struct {
	Fields  []*statementResultField `json:"fields"`
	NumRows *uint64                 `json:"num_rows"`
}

type statementResultField struct {
	Name     string   `json:"name"`
	DataType DataType `json:"data_type"`
}

func (rs *statementResult) snapshot() *ResultSet {
	if rs == nil || rs.Metadata == nil || rs.Metadata.NumRows == nil {
		return nil
	}
	schema := make(Schema, len(rs.Metadata.Fields))
	for i, field := range rs.Metadata.Fields {
		if field == nil {
			return nil
		}
		schema[i] = &FieldSchema{
			Name: field.Name,
			Type: field.DataType,
		}
	}

	return &ResultSet{
		TotalRows: *rs.Metadata.NumRows,
		Schema:    schema,
		rows:      rs.rows,
	}
}

func (c *Client) submitStatement(ctx context.Context, request *statementRequest) (*statementResponse, error) {
	req, err := c.resourceURL("statements")
	if err != nil {
		return nil, err
	}

	body, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	resp, err := c.postJSON(ctx, req, body)
	if err != nil {
		failure := statementError(newResponseError(resp, ErrorKindUnexpected, err.Error(), err), nil)
		failure.Code = statementSubmissionOutcomeUnknownCode
		failure.Retryable = false
		return nil, c.redactError(failure)
	}
	defer closeResponseBody(resp.Body)
	result, validError, err := readStatementResponse(resp, nil, "", true)
	if err != nil {
		failure := statementError(err, nil)
		// Only a valid HTTP 429 response establishes admission refusal before
		// registration. A malformed acknowledgement, redirect, 408/5xx response,
		// or unstructured gateway error may follow registration.
		if resp.StatusCode < 400 ||
			(!validError && (resp.StatusCode == http.StatusRequestTimeout ||
				resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500)) {
			failure.Code = statementSubmissionOutcomeUnknownCode
		}
		if !validError || resp.StatusCode != http.StatusTooManyRequests {
			failure.Retryable = false
		}
		return nil, c.redactError(failure)
	}
	return result, nil
}

func (c *Client) fetchStatement(ctx context.Context, id uuid.UUID) (*statementResponse, error) {
	req, err := c.resourceURL("statements", id.String())
	if err != nil {
		return nil, err
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, req.String(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.do(request)
	if err != nil {
		return nil, newResponseError(resp, ErrorKindUnexpected, err.Error(), err)
	}
	defer closeResponseBody(resp.Body)
	result, _, err := readStatementResponse(resp, &id, "statement response ID does not match handle", false)
	if result.isChunked() {
		return c.hydrateChunkedResponse(ctx, id, result)
	}
	return result, err
}

func (c *Client) hydrateChunkedResponse(ctx context.Context, id uuid.UUID, manifest *statementResponse) (*statementResponse, error) {
	result := *manifest.ResultSet
	allRows := make([][]*string, 0)
	for i, chunk := range result.Chunks {
		endpoint, err := c.resourceURL("statements", id.String(), "chunks", strconv.Itoa(i))
		if err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
		if err != nil {
			return nil, err
		}
		resp, err := c.do(req)
		if err != nil {
			return nil, newResponseError(resp, ErrorKindUnexpected, err.Error(), err)
		}
		accepted := resp.StatusCode == http.StatusOK
		maxBytes := 0
		if !accepted {
			maxBytes = maxDiagnosticBodyBytes
		}
		data, err := readResponseBody(resp.Body, maxBytes)
		closeResponseBody(resp.Body)
		if err != nil {
			return nil, newResponseError(resp, ErrorKindUnexpected, "failed to read statement chunk", err)
		}
		if !accepted {
			failure, _ := decodeResponseError(resp, data, ErrorKindUnexpected)
			return nil, failure
		}
		var chunkResp statementChunkResponse
		if err := json.Unmarshal(data, &chunkResp); err != nil {
			return nil, newResponseError(resp, ErrorKindUnexpected, "failed to decode statement chunk", err)
		}
		rows, err := decodeResultRows(chunkResp.Rows, *chunk.NumRows, len(result.Metadata.Fields))
		if err != nil {
			return nil, newResponseError(resp, ErrorKindUnexpected, fmt.Sprintf("invalid statement chunk %d rows: %v", i, err), err)
		}
		allRows = append(allRows, rows...)
	}
	result.rows = allRows
	result.Rows = nil
	hydrated := *manifest
	hydrated.ResultSet = &result
	return &hydrated, nil
}

func (c *Client) cancelStatement(ctx context.Context, statementID uuid.UUID) (*StatementCancelResult, *statementResponse, error) {
	req, err := c.resourceURL("statements", statementID.String(), "cancel")
	if err != nil {
		return nil, nil, err
	}

	resp, err := c.postJSON(ctx, req, []byte{})
	if err != nil {
		return nil, nil, newResponseError(resp, ErrorKindUnexpected, err.Error(), err)
	}
	defer closeResponseBody(resp.Body)
	accepted := resp.StatusCode == http.StatusOK
	maxBytes := 0
	if !accepted {
		maxBytes = maxDiagnosticBodyBytes
	}
	data, err := readResponseBody(resp.Body, maxBytes)
	if err != nil {
		return nil, nil, newResponseError(resp, ErrorKindUnexpected, "failed to read cancel response", err)
	}
	if !accepted {
		failure, _ := decodeResponseError(resp, data, ErrorKindUnexpected)
		return nil, nil, failure
	}

	var stmtResp statementResponse
	if err := json.Unmarshal(data, &stmtResp); err != nil {
		return nil, nil, newResponseError(resp, ErrorKindUnexpected, "failed to decode cancel response", err)
	}
	if stmtResp.ID == uuid.Nil || stmtResp.ID != statementID {
		return nil, nil, newResponseError(resp, ErrorKindUnexpected, "cancel response ID is missing or does not match handle", nil)
	}
	if !stmtResp.Status.Terminated() {
		return nil, nil, newResponseError(resp, ErrorKindUnexpected, fmt.Sprintf("invalid cancel response status %q", stmtResp.Status), nil)
	}
	result := &StatementCancelResult{ID: stmtResp.ID, Status: stmtResp.Status}
	if stmtResp.Created.IsZero() {
		return result, nil, nil
	}
	if err := validateStatementResponse(&stmtResp); err != nil {
		return nil, nil, newResponseError(resp, ErrorKindUnexpected, "invalid statement response: "+err.Error(), err)
	}
	return result, &stmtResp, nil
}

func readStatementResponse(resp *http.Response, expectedID *uuid.UUID, mismatchMessage string, submit bool) (*statementResponse, bool, error) {
	accepted := resp.StatusCode == http.StatusOK || (submit && resp.StatusCode == http.StatusAccepted)
	maxBytes := 0
	if !accepted {
		maxBytes = maxDiagnosticBodyBytes
	}
	data, err := readResponseBody(resp.Body, maxBytes)
	if err != nil {
		return nil, false, newResponseError(
			resp,
			ErrorKindUnexpected,
			"failed to read statement response",
			err,
		)
	}
	if !accepted {
		failure, payload := decodeResponseError(resp, data, ErrorKindUnexpected)
		return nil, payload.valid, failure
	}

	var stmtResp statementResponse
	if err := json.Unmarshal(data, &stmtResp); err != nil {
		return nil, false, newResponseError(
			resp,
			ErrorKindUnexpected,
			"failed to decode statement response",
			err,
		)
	}
	if stmtResp.Status == "" {
		return nil, false, newResponseError(
			resp,
			ErrorKindUnexpected,
			"statement response is missing status",
			nil,
		)
	}
	if stmtResp.ID != uuid.Nil && expectedID != nil && stmtResp.ID != *expectedID {
		return nil, false, newResponseError(
			resp,
			ErrorKindUnexpected,
			mismatchMessage,
			nil,
		)
	}
	if err := validateStatementResponse(&stmtResp); err != nil {
		return nil, false, newResponseError(
			resp,
			ErrorKindUnexpected,
			"invalid statement response: "+err.Error(),
			err,
		)
	}
	return &stmtResp, false, nil
}

func validateStatementResponse(resp *statementResponse) error {
	if resp.ID == uuid.Nil {
		return fmt.Errorf("statement_id is missing")
	}
	if resp.Created.IsZero() {
		return fmt.Errorf("created_at is missing")
	}
	switch resp.Status {
	case StatementStatusPending,
		StatementStatusRunning,
		StatementStatusCancelled:
		return nil
	case StatementStatusFailed:
		if resp.Error == nil {
			return fmt.Errorf("failed statement has no error")
		}
		if resp.Error.Code == "" {
			return fmt.Errorf("failed statement error has no code")
		}
		if resp.Error.Message == "" {
			return fmt.Errorf("failed statement error has no message")
		}
		return nil
	case StatementStatusFinished:
		return validateFinishedResult(resp.ResultSet)
	default:
		return fmt.Errorf("unknown status %q", resp.Status)
	}
}

func validateFinishedResult(result *statementResult) error {
	if result == nil {
		return fmt.Errorf("finished statement has no result_set")
	}
	if result.Metadata == nil {
		return fmt.Errorf("finished statement result_set has no metadata")
	}
	if result.Format != statementResultFormat {
		return fmt.Errorf("unsupported result format %q", result.Format)
	}
	if result.Metadata.Fields == nil {
		return fmt.Errorf("finished statement result_set metadata has no fields")
	}
	if result.Metadata.NumRows == nil {
		return fmt.Errorf("finished statement result_set metadata has no num_rows")
	}
	for i, field := range result.Metadata.Fields {
		if field == nil {
			return fmt.Errorf("finished statement result_set field %d is null", i)
		}
		if !field.DataType.valid() {
			return fmt.Errorf(
				"finished statement result_set field %d has invalid data_type %q",
				i,
				field.DataType,
			)
		}
	}
	switch result.Delivery {
	case "", statementResultDeliveryInline:
		rows, err := decodeResultRows(result.Rows, *result.Metadata.NumRows, len(result.Metadata.Fields))
		if err != nil {
			return fmt.Errorf("invalid finished statement result rows: %w", err)
		}
		result.Rows = nil
		result.rows = rows
	case statementResultDeliveryChunked:
		if result.Chunks == nil {
			return fmt.Errorf("chunked result has no chunks")
		}
		remaining := *result.Metadata.NumRows
		for i, chunk := range result.Chunks {
			if chunk == nil || chunk.NumRows == nil || chunk.UncompressedBytes == nil {
				return fmt.Errorf("chunk %d requires num_rows and uncompressed_bytes", i)
			}
			if *chunk.NumRows > remaining {
				return fmt.Errorf("chunk %d exceeds remaining result row count", i)
			}
			remaining -= *chunk.NumRows
		}
		if remaining != 0 {
			return fmt.Errorf("chunk row counts fall short of result num_rows by %d", remaining)
		}
	default:
		return fmt.Errorf("unsupported result delivery %q", result.Delivery)
	}

	return nil
}

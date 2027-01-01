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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	// Match net/http's total idle budget for clients targeting one endpoint.
	defaultMaxIdleConnsPerHost = 100
	maxDiagnosticBodyBytes     = 64 * 1024
)

func newDefaultTransport() *http.Transport {
	if transport, ok := http.DefaultTransport.(*http.Transport); ok && transport != nil {
		cloned := transport.Clone()
		if cloned.MaxIdleConnsPerHost == 0 {
			cloned.MaxIdleConnsPerHost = defaultMaxIdleConnsPerHost
		}
		return cloned
	}

	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   defaultMaxIdleConnsPerHost,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
}

func (c *Client) do(req *http.Request) (*http.Response, error) {
	if c.authorization != "" {
		req.Header.Set("Authorization", c.authorization)
	}
	req.Header.Set("X-ScopeDB-Client", clientHeader)
	return c.httpClient.Do(req)
}

func (c *Client) postJSON(ctx context.Context, endpoint *url.URL, body []byte) (*http.Response, error) {
	compressedBody, err := compressRequestBody(body, c.compression)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), &compressedBody)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", string(c.compression))
	return c.do(req)
}

// A zero limit is reserved for successful query results and catalog definitions.
func readResponseBody(body io.Reader, maxBytes int) ([]byte, error) {
	if maxBytes == 0 {
		return io.ReadAll(body)
	}
	data, err := io.ReadAll(io.LimitReader(body, int64(maxBytes)+1))
	if len(data) > maxBytes {
		// A truncated JSON prefix must not establish a write's commit outcome.
		return nil, errors.Join(ErrResponseTooLarge, err)
	}
	return data, err
}

func validHTTPErrorCode(code string, status int) bool {
	if code == "" {
		return false
	}
	var expected int
	switch code {
	case "bad_request":
		expected = 400
	case "unauthorized":
		expected = 401
	case "forbidden":
		expected = 403
	case "not_found":
		expected = 404
	case "method_not_allowed":
		expected = 405
	case "request_timeout":
		expected = 408
	case "conflict":
		expected = 409
	case "precondition_failed":
		expected = 412
	case "payload_too_large":
		expected = 413
	case "too_many_requests":
		expected = 429
	case "internal_server_error":
		expected = 500
	case "service_unavailable":
		expected = 503
	case "statement_timeout", "invalid_request", "timeout", "unavailable", "internal_error":
		return false
	default:
		return true
	}
	return status == expected
}

func (c *Client) redactError(failure *Error) *Error {
	if failure == nil {
		return nil
	}
	key := strings.TrimPrefix(c.authorization, "Bearer ")
	if key != "" {
		failure.Message = strings.ReplaceAll(failure.Message, key, "[redacted]")
		failure.Code = strings.ReplaceAll(failure.Code, key, "[redacted]")
	}
	return failure
}

func decodeResponseError(resp *http.Response, body []byte, kind ErrorKind) (*Error, bool) {
	var envelope map[string]json.RawMessage
	var payload struct {
		Code      string          `json:"code"`
		Message   *string         `json:"message"`
		RequestID string          `json:"request_id"`
		Details   json.RawMessage `json:"details"`
	}
	parsed := json.Unmarshal(body, &envelope) == nil && json.Unmarshal(envelope["error"], &payload) == nil
	var message string
	if parsed && payload.Message != nil {
		message = *payload.Message
	}
	message = cmp.Or(message, string(body), resp.Status, fmt.Sprintf("HTTP %d", resp.StatusCode))
	failure := newResponseError(resp, kind, message, nil)
	if !parsed {
		return failure, false
	}
	failure.Code = payload.Code
	failure.Details = payload.Details
	var requestID string
	rawID, hasID := envelope["request_id"]
	validID := !hasID || json.Unmarshal(rawID, &requestID) == nil
	failure.RequestID = cmp.Or(payload.RequestID, requestID, failure.RequestID)
	valid := validID && payload.Message != nil && resp.StatusCode >= 400 && resp.StatusCode < 600 &&
		validHTTPErrorCode(payload.Code, resp.StatusCode)
	failure.Retryable = valid && failure.IsTransient()
	return failure, valid
}

func responseReadError(resp *http.Response, kind ErrorKind, message string, cause error) *Error {
	failure := newResponseError(resp, kind, message, cause)
	failure.Retryable = !errors.Is(cause, context.Canceled) && !errors.Is(cause, ErrResponseTooLarge)
	return failure
}

func newResponseError(
	resp *http.Response,
	kind ErrorKind,
	message string,
	cause error,
) *Error {
	if errors.Is(cause, ErrResponseTooLarge) {
		message = ErrResponseTooLarge.Error()
	}
	if resp == nil {
		return newError(kind, message, cause)
	}
	return &Error{
		Kind:       kind,
		Message:    message,
		HTTPStatus: resp.StatusCode,
		RequestID:  resp.Header.Get("X-Request-ID"),
		RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()),
		cause:      cause,
	}
}

func parseRetryAfter(value string, now time.Time) time.Duration {
	if value == "" {
		return 0
	}
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil && seconds >= 0 {
		const maxSeconds = int64((1<<63 - 1) / time.Second)
		return time.Duration(min(seconds, maxSeconds)) * time.Second
	}
	if retryAt, err := http.ParseTime(value); err == nil {
		if delay := retryAt.Sub(now); delay > 0 {
			return delay
		}
	}
	return 0
}

func closeResponseBody(body io.ReadCloser) {
	if body != nil {
		_ = body.Close()
	}
}

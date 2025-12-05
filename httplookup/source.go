// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package httplookup // import "github.com/joaoduarte/otel-lookup-http/httplookup"

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/lookupprocessor/lookupsource"
)

const (
	defaultMaxResponseSize = 1 << 20 // 1MB
	defaultMaxIdleConns    = 100
	defaultIdleConnTimeout = 90 * time.Second
)

// bufferPool reduces allocations for response body reading
var bufferPool = sync.Pool{
	New: func() any {
		return bytes.NewBuffer(make([]byte, 0, 4096))
	},
}

// httpSourceState holds the state for the HTTP source.
type httpSourceState struct {
	config *Config
	client *http.Client
	logger *zap.Logger
	lookup lookupsource.LookupFunc

	// Pre-parsed URL template (prefix + suffix around {key})
	urlPrefix string
	urlSuffix string

	// Pre-split response field path
	fieldPath []string

	// Method cached to avoid repeated empty checks
	method string

	// Max response size
	maxResponseSize int64
}

func newHTTPSource(cfg *Config, logger *zap.Logger) (lookupsource.Source, error) {
	// Pre-parse URL template
	urlPrefix, urlSuffix := parseURLTemplate(cfg.URL)

	// Pre-split response field path
	var fieldPath []string
	if cfg.ResponseField != "" {
		fieldPath = strings.Split(cfg.ResponseField, ".")
	}

	// Determine method
	method := cfg.Method
	if method == "" {
		method = "GET"
	}

	// Determine max response size
	maxResponseSize := int64(defaultMaxResponseSize)
	if cfg.MaxResponseSize > 0 {
		maxResponseSize = int64(cfg.MaxResponseSize)
	}

	// Configure HTTP transport for connection pooling
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        defaultMaxIdleConns,
		MaxIdleConnsPerHost: defaultMaxIdleConns, // Same as max for single-host use case
		IdleConnTimeout:     defaultIdleConnTimeout,
		DisableCompression:  false,
		ForceAttemptHTTP2:   true,
	}

	state := &httpSourceState{
		config:          cfg,
		client:          &http.Client{Timeout: cfg.Timeout, Transport: transport},
		logger:          logger,
		urlPrefix:       urlPrefix,
		urlSuffix:       urlSuffix,
		fieldPath:       fieldPath,
		method:          method,
		maxResponseSize: maxResponseSize,
	}

	// Set up the lookup function, optionally wrapped with caching
	state.lookup = state.doLookup
	if cfg.Cache.Enabled {
		cache := lookupsource.NewCache(cfg.Cache)
		state.lookup = lookupsource.WrapWithCache(cache, state.doLookup)
	}

	return lookupsource.NewSource(
		state.lookup,
		func() string { return typeStr },
		state.start,
		state.shutdown,
	), nil
}

// parseURLTemplate splits URL into prefix and suffix around {key} placeholder.
// This avoids strings.ReplaceAll allocation on every lookup.
func parseURLTemplate(url string) (prefix, suffix string) {
	idx := strings.Index(url, "{key}")
	if idx == -1 {
		return url, ""
	}
	return url[:idx], url[idx+5:] // 5 = len("{key}")
}

func (s *httpSourceState) start(ctx context.Context, host component.Host) error {
	return nil
}

func (s *httpSourceState) shutdown(ctx context.Context) error {
	s.client.CloseIdleConnections()
	return nil
}

func (s *httpSourceState) doLookup(ctx context.Context, key string) (any, bool, error) {
	// Build URL efficiently using pre-parsed template
	url := s.urlPrefix + key + s.urlSuffix

	// Create request
	req, err := http.NewRequestWithContext(ctx, s.method, url, nil)
	if err != nil {
		return nil, false, fmt.Errorf("failed to create request: %w", err)
	}

	// Add headers
	for k, v := range s.config.Headers {
		req.Header.Set(k, v)
	}

	// Execute request
	resp, err := s.client.Do(req)
	if err != nil {
		s.logger.Debug("HTTP request failed", zap.String("key", key), zap.Error(err))
		return nil, false, err
	}
	defer resp.Body.Close()

	// Check for 404 - key not found
	if resp.StatusCode == http.StatusNotFound {
		// Drain body to allow connection reuse
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		return nil, false, nil
	}

	// Check for other error status codes
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		// Drain body to allow connection reuse
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		return nil, false, fmt.Errorf("HTTP request returned status %d", resp.StatusCode)
	}

	// If no response field specified, read and return raw body as string
	if len(s.fieldPath) == 0 {
		return s.readBodyAsString(resp.Body)
	}

	// Parse JSON and extract field using streaming decoder
	return s.extractJSONField(resp.Body)
}

// readBodyAsString reads the response body into a string using pooled buffer.
func (s *httpSourceState) readBodyAsString(body io.Reader) (any, bool, error) {
	buf := bufferPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer bufferPool.Put(buf)

	// Limit response size
	limited := io.LimitReader(body, s.maxResponseSize)
	_, err := buf.ReadFrom(limited)
	if err != nil {
		return nil, false, fmt.Errorf("failed to read response body: %w", err)
	}

	// Must copy since buffer is pooled
	return buf.String(), true, nil
}

// extractJSONField parses JSON and extracts the configured field using pre-split path.
func (s *httpSourceState) extractJSONField(body io.Reader) (any, bool, error) {
	// Limit response size
	limited := io.LimitReader(body, s.maxResponseSize)

	// Use streaming decoder
	decoder := json.NewDecoder(limited)

	var data map[string]any
	if err := decoder.Decode(&data); err != nil {
		return nil, false, fmt.Errorf("failed to parse JSON response: %w", err)
	}

	// Navigate using pre-split path
	value, found := getNestedFieldByPath(data, s.fieldPath)
	if !found {
		return nil, false, nil
	}

	return value, true, nil
}

// getNestedFieldByPath extracts a value using pre-split path (avoids allocation).
func getNestedFieldByPath(data map[string]any, path []string) (any, bool) {
	current := any(data)

	for _, part := range path {
		m, ok := current.(map[string]any)
		if !ok {
			return nil, false
		}
		current, ok = m[part]
		if !ok {
			return nil, false
		}
	}

	return current, true
}

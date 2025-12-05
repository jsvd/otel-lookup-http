// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package httplookup // import "github.com/joaoduarte/otel-lookup-http/httplookup"

import (
	"errors"
	"time"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/lookupprocessor/lookupsource"
)

// Config configures the HTTP lookup source.
type Config struct {
	// URL is the URL template for the HTTP request.
	// Use {key} as a placeholder for the lookup key.
	// Example: "http://api.example.com/lookup/{key}"
	URL string `mapstructure:"url"`

	// Method is the HTTP method to use (GET, POST).
	// Default: GET
	Method string `mapstructure:"method"`

	// Headers are additional HTTP headers to include in the request.
	Headers map[string]string `mapstructure:"headers"`

	// Timeout is the request timeout.
	// Default: 5s
	Timeout time.Duration `mapstructure:"timeout"`

	// ResponseField is the JSON field path to extract from the response.
	// Use dot notation for nested fields (e.g., "data.value").
	// If empty, the entire response body is used as the value.
	ResponseField string `mapstructure:"response_field"`

	// MaxResponseSize limits the response body size to prevent OOM.
	// Default: 1MB (1048576 bytes)
	MaxResponseSize int `mapstructure:"max_response_size"`

	// Cache configures response caching.
	Cache lookupsource.CacheConfig `mapstructure:"cache"`
}

// Validate validates the configuration.
func (c *Config) Validate() error {
	if c.URL == "" {
		return errors.New("url is required")
	}
	if c.Method != "" && c.Method != "GET" && c.Method != "POST" {
		return errors.New("method must be GET or POST")
	}
	return nil
}

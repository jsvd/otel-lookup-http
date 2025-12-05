// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package httplookup // import "github.com/joaoduarte/otel-lookup-http/httplookup"

import (
	"context"
	"time"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/lookupprocessor/lookupsource"
)

const typeStr = "http"

func NewFactory() lookupsource.SourceFactory {
	return lookupsource.NewSourceFactory(
		typeStr,
		createDefaultConfig,
		createSource,
	)
}

func createDefaultConfig() lookupsource.SourceConfig {
	return &Config{
		Method:  "GET",
		Timeout: 5 * time.Second,
		Cache: lookupsource.CacheConfig{
			Enabled: false,
			Size:    1000,
			TTL:     5 * time.Minute,
		},
	}
}

func createSource(
	ctx context.Context,
	set lookupsource.CreateSettings,
	cfg lookupsource.SourceConfig,
) (lookupsource.Source, error) {
	httpCfg := cfg.(*Config)
	return newHTTPSource(httpCfg, set.TelemetrySettings.Logger)
}

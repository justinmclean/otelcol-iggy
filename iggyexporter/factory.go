// SPDX-License-Identifier: Apache-2.0

// Package iggyexporter sends logs, metrics and traces to Apache Iggy.
package iggyexporter

import (
	"context"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/justinmclean/otelcol-iggy/internal/iggyclient"
)

var componentType = component.MustNewType("iggy")

// NewFactory makes the factory of the Iggy exporter.
func NewFactory() exporter.Factory {
	return exporter.NewFactory(
		componentType,
		createDefaultConfig,
		exporter.WithLogs(createLogs, component.StabilityLevelDevelopment),
		exporter.WithMetrics(createMetrics, component.StabilityLevelDevelopment),
		exporter.WithTraces(createTraces, component.StabilityLevelDevelopment),
	)
}

func createLogs(ctx context.Context, set exporter.Settings, cfg component.Config) (exporter.Logs, error) {
	c := cfg.(*Config)
	s := newSender(set, c, &c.Logs, func(host component.Host) (func(plog.Logs) ([]byte, error), error) {
		m, err := iggyclient.Codec[plog.Marshaler](&c.Logs, host, &plog.ProtoMarshaler{}, &plog.JSONMarshaler{})
		if err != nil {
			return nil, err
		}
		return m.MarshalLogs, nil
	})
	return exporterhelper.NewLogs(ctx, set, cfg, s.push, options(c, s)...)
}

func createMetrics(ctx context.Context, set exporter.Settings, cfg component.Config) (exporter.Metrics, error) {
	c := cfg.(*Config)
	s := newSender(set, c, &c.Metrics, func(host component.Host) (func(pmetric.Metrics) ([]byte, error), error) {
		m, err := iggyclient.Codec[pmetric.Marshaler](&c.Metrics, host, &pmetric.ProtoMarshaler{}, &pmetric.JSONMarshaler{})
		if err != nil {
			return nil, err
		}
		return m.MarshalMetrics, nil
	})
	return exporterhelper.NewMetrics(ctx, set, cfg, s.push, options(c, s)...)
}

func createTraces(ctx context.Context, set exporter.Settings, cfg component.Config) (exporter.Traces, error) {
	c := cfg.(*Config)
	s := newSender(set, c, &c.Traces, func(host component.Host) (func(ptrace.Traces) ([]byte, error), error) {
		m, err := iggyclient.Codec[ptrace.Marshaler](&c.Traces, host, &ptrace.ProtoMarshaler{}, &ptrace.JSONMarshaler{})
		if err != nil {
			return nil, err
		}
		return m.MarshalTraces, nil
	})
	return exporterhelper.NewTraces(ctx, set, cfg, s.push, options(c, s)...)
}

func options(c *Config, s component.Component) []exporterhelper.Option {
	return []exporterhelper.Option{
		exporterhelper.WithStart(s.Start),
		exporterhelper.WithShutdown(s.Shutdown),
		exporterhelper.WithTimeout(c.TimeoutSettings),
		exporterhelper.WithQueue(c.QueueSettings),
		exporterhelper.WithRetry(c.RetrySettings),
	}
}

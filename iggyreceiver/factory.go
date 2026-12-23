// SPDX-License-Identifier: Apache-2.0

// Package iggyreceiver reads logs, metrics and traces from Apache Iggy.
package iggyreceiver

import (
	"context"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/receiver/receiverhelper"

	"github.com/justinmclean/otelcol-iggy/internal/iggyclient"
)

var componentType = component.MustNewType("iggy")

// NewFactory makes the factory of the Iggy receiver.
func NewFactory() receiver.Factory {
	return receiver.NewFactory(
		componentType,
		createDefaultConfig,
		receiver.WithLogs(createLogs, component.StabilityLevelDevelopment),
		receiver.WithMetrics(createMetrics, component.StabilityLevelDevelopment),
		receiver.WithTraces(createTraces, component.StabilityLevelDevelopment),
	)
}

func newObsReport(set receiver.Settings) (*receiverhelper.ObsReport, error) {
	return receiverhelper.NewObsReport(receiverhelper.ObsReportSettings{
		ReceiverID: set.ID, Transport: "tcp", ReceiverCreateSettings: set,
	})
}

func createLogs(_ context.Context, set receiver.Settings, cfg component.Config, next consumer.Logs) (receiver.Logs, error) {
	c := cfg.(*Config)
	obs, err := newObsReport(set)
	if err != nil {
		return nil, err
	}
	return newReader(set, c, &c.Logs, signal[plog.Logs]{
		resolve: func(host component.Host) (func([]byte) (plog.Logs, error), error) {
			u, err := iggyclient.Codec[plog.Unmarshaler](&c.Logs, host, &plog.ProtoUnmarshaler{}, &plog.JSONUnmarshaler{})
			if err != nil {
				return nil, err
			}
			return u.UnmarshalLogs, nil
		},
		consume: next.ConsumeLogs,
		count:   plog.Logs.LogRecordCount,
		start:   obs.StartLogsOp,
		end:     obs.EndLogsOp,
	}), nil
}

func createMetrics(_ context.Context, set receiver.Settings, cfg component.Config, next consumer.Metrics) (receiver.Metrics, error) {
	c := cfg.(*Config)
	obs, err := newObsReport(set)
	if err != nil {
		return nil, err
	}
	return newReader(set, c, &c.Metrics, signal[pmetric.Metrics]{
		resolve: func(host component.Host) (func([]byte) (pmetric.Metrics, error), error) {
			u, err := iggyclient.Codec[pmetric.Unmarshaler](&c.Metrics, host, &pmetric.ProtoUnmarshaler{}, &pmetric.JSONUnmarshaler{})
			if err != nil {
				return nil, err
			}
			return u.UnmarshalMetrics, nil
		},
		consume: next.ConsumeMetrics,
		count:   pmetric.Metrics.DataPointCount,
		start:   obs.StartMetricsOp,
		end:     obs.EndMetricsOp,
	}), nil
}

func createTraces(_ context.Context, set receiver.Settings, cfg component.Config, next consumer.Traces) (receiver.Traces, error) {
	c := cfg.(*Config)
	obs, err := newObsReport(set)
	if err != nil {
		return nil, err
	}
	return newReader(set, c, &c.Traces, signal[ptrace.Traces]{
		resolve: func(host component.Host) (func([]byte) (ptrace.Traces, error), error) {
			u, err := iggyclient.Codec[ptrace.Unmarshaler](&c.Traces, host, &ptrace.ProtoUnmarshaler{}, &ptrace.JSONUnmarshaler{})
			if err != nil {
				return nil, err
			}
			return u.UnmarshalTraces, nil
		},
		consume: next.ConsumeTraces,
		count:   ptrace.Traces.SpanCount,
		start:   obs.StartTracesOp,
		end:     obs.EndTracesOp,
	}), nil
}

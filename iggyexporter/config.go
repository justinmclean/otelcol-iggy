// SPDX-License-Identifier: Apache-2.0

package iggyexporter

import (
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/config/configretry"
	"go.opentelemetry.io/collector/exporter/exporterhelper"

	"github.com/justinmclean/otelcol-iggy/internal/iggyclient"
)

// Config is the configuration of the Iggy exporter.
type Config struct {
	iggyclient.Config `mapstructure:",squash"`

	TimeoutSettings exporterhelper.TimeoutConfig                             `mapstructure:",squash"`
	QueueSettings   configoptional.Optional[exporterhelper.QueueBatchConfig] `mapstructure:"sending_queue"`
	RetrySettings   configretry.BackOffConfig                                `mapstructure:"retry_on_failure"`
}

func createDefaultConfig() component.Config {
	return &Config{
		Config:          iggyclient.NewDefaultConfig(),
		TimeoutSettings: exporterhelper.NewDefaultTimeoutConfig(),
		QueueSettings:   configoptional.Some(exporterhelper.NewDefaultQueueConfig()),
		RetrySettings:   configretry.NewDefaultBackOffConfig(),
	}
}

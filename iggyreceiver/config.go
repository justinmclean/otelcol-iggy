// SPDX-License-Identifier: Apache-2.0

package iggyreceiver

import (
	"errors"

	"go.opentelemetry.io/collector/component"

	"github.com/justinmclean/otelcol-iggy/internal/iggyclient"
)

// Config is the configuration of the Iggy receiver.
type Config struct {
	iggyclient.Config `mapstructure:",squash"`

	// ConsumerGroup stores the position. Collectors with the same group share
	// the partitions of a topic.
	ConsumerGroup string `mapstructure:"consumer_group"`
}

func createDefaultConfig() component.Config {
	return &Config{Config: iggyclient.NewDefaultConfig(), ConsumerGroup: "otel-collector"}
}

func (c *Config) Validate() error {
	var err error
	if c.ConsumerGroup == "" {
		err = errors.New("consumer_group must not be empty")
	}
	// This method hides the one of the embedded config.
	return errors.Join(c.Config.Validate(), err)
}

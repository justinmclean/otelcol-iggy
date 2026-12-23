// SPDX-License-Identifier: Apache-2.0

package iggyreceiver

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/receiver/receivertest"
)

func TestConfig(t *testing.T) {
	require.NoError(t, componenttest.CheckConfigStruct(createDefaultConfig()))
	auth := map[string]any{"token": "t"}
	tests := map[string]struct {
		values map[string]any
		err    string
	}{
		"defaults":  {values: map[string]any{"auth": auth}},
		"no auth":   {values: map[string]any{}, err: "username and password or token is required"},
		"no group":  {values: map[string]any{"auth": auth, "consumer_group": ""}, err: "consumer_group must not be empty"},
		"no stream": {values: map[string]any{"auth": auth, "stream": ""}, err: "stream must not be empty"},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			cfg := createDefaultConfig()
			require.NoError(t, confmap.NewFromStringMap(test.values).Unmarshal(cfg))
			err := confmap.Validate(cfg)
			if test.err == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, test.err)
		})
	}
}

func TestUnknownEncodingExtensionFailsStart(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Logs.EncodingExtension = "missing"
	r, err := NewFactory().CreateLogs(context.Background(), receivertest.NewNopSettings(componentType), cfg, consumertest.NewNop())
	require.NoError(t, err)
	require.ErrorContains(t, r.Start(context.Background(), componenttest.NewNopHost()), "not found")
	require.NoError(t, r.Shutdown(context.Background()))
}

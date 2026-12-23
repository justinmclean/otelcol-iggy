// SPDX-License-Identifier: Apache-2.0

package iggyexporter

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/confmap"
)

func load(t *testing.T, values map[string]any) (*Config, error) {
	t.Helper()
	cfg := createDefaultConfig().(*Config)
	require.NoError(t, confmap.NewFromStringMap(values).Unmarshal(cfg))
	return cfg, confmap.Validate(cfg)
}

func user() map[string]any { return map[string]any{"username": "iggy", "password": "secret"} }

func TestDefaultConfig(t *testing.T) {
	require.NoError(t, componenttest.CheckConfigStruct(createDefaultConfig()))
}

func TestConfig(t *testing.T) {
	tests := map[string]struct {
		values map[string]any
		err    string
	}{
		"user":            {values: map[string]any{"auth": user()}},
		"token":           {values: map[string]any{"auth": map[string]any{"token": "t"}}},
		"no auth":         {values: map[string]any{}, err: "username and password or token is required"},
		"both auth":       {values: map[string]any{"auth": map[string]any{"username": "a", "password": "b", "token": "c"}}, err: "not both"},
		"no password":     {values: map[string]any{"auth": map[string]any{"username": "a"}}, err: "set together"},
		"no port":         {values: map[string]any{"auth": user(), "endpoint": "localhost"}, err: "host:port"},
		"no stream":       {values: map[string]any{"auth": user(), "stream": ""}, err: "stream must not be empty"},
		"no partitions":   {values: map[string]any{"auth": user(), "partitions": 0}, err: "at least 1"},
		"no topic":        {values: map[string]any{"auth": user(), "logs": map[string]any{"topic": ""}}, err: "topic must not be empty"},
		"bad encoding":    {values: map[string]any{"auth": user(), "logs": map[string]any{"encoding": "xml"}}, err: "unsupported encoding"},
		"two encodings":   {values: map[string]any{"auth": user(), "logs": map[string]any{"encoding": "otlp_json", "encoding_extension": "x"}}, err: "not both"},
		"batch and retry": {values: map[string]any{"auth": user(), "timeout": "3s", "sending_queue": map[string]any{"enabled": false}, "retry_on_failure": map[string]any{"enabled": false}}},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := load(t, test.values)
			if test.err == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, test.err)
		})
	}
}

// A section that is present but empty must turn TLS on. Reading it as "no TLS"
// would send the password in the clear.
func TestEmptyTLSSectionTurnsTLSOn(t *testing.T) {
	cfg, err := load(t, map[string]any{"auth": user()})
	require.NoError(t, err)
	require.False(t, cfg.TLS.HasValue())
	for name, section := range map[string]any{"map": map[string]any{}, "null": nil} {
		t.Run(name, func(t *testing.T) {
			cfg, err := load(t, map[string]any{"auth": user(), "tls": section})
			require.NoError(t, err)
			require.True(t, cfg.TLS.HasValue())
		})
	}
}

func TestSecretsAreNotPrinted(t *testing.T) {
	cfg, err := load(t, map[string]any{"auth": user()})
	require.NoError(t, err)
	conf := confmap.New()
	require.NoError(t, conf.Marshal(cfg))
	require.NotContains(t, conf.ToStringMap()["auth"], "secret")
}

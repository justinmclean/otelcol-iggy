// SPDX-License-Identifier: Apache-2.0

// Package iggyclient holds the configuration and connection code that the Iggy
// exporter and receiver share.
package iggyclient

import (
	"errors"
	"fmt"
	"net"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/config/configoptional"
)

const (
	EncodingOTLPProto = "otlp_proto"
	EncodingOTLPJSON  = "otlp_json"
)

// Config is the connection and the topics of an Iggy component.
type Config struct {
	// Endpoint is the host:port of the server's TCP listener.
	Endpoint string `mapstructure:"endpoint"`
	// Auth is the user or the personal access token to sign in with.
	Auth AuthConfig `mapstructure:"auth"`
	// TLS turns on TLS when the section is present, even when it is empty.
	TLS configoptional.Optional[TLSConfig] `mapstructure:"tls"`

	// Stream is the Iggy stream that holds the topics.
	Stream string `mapstructure:"stream"`
	// CreateTopics creates the stream and the topics when they are missing.
	CreateTopics bool `mapstructure:"create_topics"`
	// Partitions is the partition count of a topic that the component creates.
	Partitions uint32 `mapstructure:"partitions"`

	Logs    SignalConfig `mapstructure:"logs"`
	Metrics SignalConfig `mapstructure:"metrics"`
	Traces  SignalConfig `mapstructure:"traces"`
}

// AuthConfig needs either a username and password or a token.
type AuthConfig struct {
	Username string              `mapstructure:"username"`
	Password configopaque.String `mapstructure:"password"`
	Token    configopaque.String `mapstructure:"token"`
}

// TLSConfig names its fields as the Collector's configtls does. It is a smaller
// set, because the Iggy SDK has no client certificates.
type TLSConfig struct {
	CAFile             string `mapstructure:"ca_file"`
	ServerNameOverride string `mapstructure:"server_name_override"`
	InsecureSkipVerify bool   `mapstructure:"insecure_skip_verify"`
}

// SignalConfig is the topic and the encoding of one signal.
type SignalConfig struct {
	Topic string `mapstructure:"topic"`
	// Encoding is otlp_proto, the default, or otlp_json.
	Encoding string `mapstructure:"encoding"`
	// EncodingExtension is the ID of an encoding extension, instead of Encoding.
	EncodingExtension string `mapstructure:"encoding_extension"`
}

// NewDefaultConfig returns defaults that make the exporter and receiver meet on
// the same topics.
func NewDefaultConfig() Config {
	return Config{
		Endpoint:     "localhost:8090",
		TLS:          configoptional.Default(TLSConfig{}),
		Stream:       "otel",
		CreateTopics: true,
		Partitions:   1,
		Logs:         SignalConfig{Topic: "otel_logs"},
		Metrics:      SignalConfig{Topic: "otel_metrics"},
		Traces:       SignalConfig{Topic: "otel_traces"},
	}
}

func (c *Config) Validate() error {
	var errs []error
	if _, _, err := net.SplitHostPort(c.Endpoint); err != nil {
		errs = append(errs, fmt.Errorf("endpoint must be host:port: %w", err))
	}
	if c.Stream == "" {
		errs = append(errs, errors.New("stream must not be empty"))
	}
	if c.CreateTopics && c.Partitions == 0 {
		errs = append(errs, errors.New("partitions must be at least 1"))
	}
	return errors.Join(errs...)
}

func (c *AuthConfig) Validate() error {
	user := c.Username != "" || c.Password != ""
	switch {
	case user && c.Token != "":
		return errors.New("set either username and password or token, not both")
	case !user && c.Token == "":
		return errors.New("username and password or token is required")
	case user && (c.Username == "" || c.Password == ""):
		return errors.New("username and password must be set together")
	}
	return nil
}

func (c *SignalConfig) Validate() error {
	var errs []error
	if c.Topic == "" {
		errs = append(errs, errors.New("topic must not be empty"))
	}
	if c.Encoding != "" && c.EncodingExtension != "" {
		errs = append(errs, errors.New("set either encoding or encoding_extension, not both"))
	}
	switch c.Encoding {
	case "", EncodingOTLPProto, EncodingOTLPJSON:
	default:
		errs = append(errs, fmt.Errorf("unsupported encoding %q", c.Encoding))
	}
	if c.EncodingExtension != "" {
		var id component.ID
		if err := id.UnmarshalText([]byte(c.EncodingExtension)); err != nil {
			errs = append(errs, fmt.Errorf("invalid encoding_extension: %w", err))
		}
	}
	return errors.Join(errs...)
}

// Format names the encoding in the Collector's own telemetry.
func (c *SignalConfig) Format() string {
	switch {
	case c.EncodingExtension != "":
		return c.EncodingExtension
	case c.Encoding != "":
		return c.Encoding
	default:
		return EncodingOTLPProto
	}
}

// Codec picks the marshaler or unmarshaler of a signal: proto, json, or the
// configured encoding extension when it implements T.
func Codec[T any](c *SignalConfig, host component.Host, proto, json T) (T, error) {
	var none T
	if c.EncodingExtension != "" {
		var id component.ID
		if err := id.UnmarshalText([]byte(c.EncodingExtension)); err != nil {
			return none, fmt.Errorf("invalid encoding_extension: %w", err)
		}
		extension, ok := host.GetExtensions()[id]
		if !ok {
			return none, fmt.Errorf("encoding extension %q not found", c.EncodingExtension)
		}
		codec, ok := extension.(T)
		if !ok {
			return none, fmt.Errorf("extension %q does not support this signal", c.EncodingExtension)
		}
		return codec, nil
	}
	if c.Encoding == EncodingOTLPJSON {
		return json, nil
	}
	return proto, nil
}

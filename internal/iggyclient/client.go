// SPDX-License-Identifier: Apache-2.0

package iggyclient

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/apache/iggy/foreign/go/client"
	"github.com/apache/iggy/foreign/go/client/tcp"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"go.uber.org/zap"
	"go.uber.org/zap/exp/zapslog"
)

// settleTimeout bounds finding the outcome of an operation after its own
// context ended.
const settleTimeout = 5 * time.Second

// Connect connects and signs in. The SDK reconnects a client that connected once.
func Connect(ctx context.Context, cfg *Config, logger *zap.Logger) (iggcon.Client, error) {
	options := []tcp.Option{tcp.WithServerAddress(cfg.Endpoint)}
	if cfg.TLS.HasValue() {
		tls := cfg.TLS.Get()
		tlsOptions := []tcp.TLSOption{tcp.WithTLSValidateCertificate(!tls.InsecureSkipVerify)}
		if tls.CAFile != "" {
			tlsOptions = append(tlsOptions, tcp.WithTLSCAFile(tls.CAFile))
		}
		if tls.ServerNameOverride != "" {
			tlsOptions = append(tlsOptions, tcp.WithTLSDomain(tls.ServerNameOverride))
		}
		options = append(options, tcp.WithTLS(tlsOptions...))
	}
	cli, err := client.NewIggyClient(
		client.WithTcp(options...),
		client.WithLogger(slog.New(zapslog.NewHandler(logger.Core()))),
	)
	if err != nil {
		return nil, fmt.Errorf("cannot create the Iggy client: %w", err)
	}
	if err := cli.Connect(ctx); err != nil {
		_ = cli.Close()
		return nil, fmt.Errorf("cannot connect to Iggy at %s: %w", cfg.Endpoint, err)
	}
	if cfg.Auth.Token != "" {
		_, err = cli.LoginWithPersonalAccessToken(ctx, string(cfg.Auth.Token))
	} else {
		_, err = cli.LoginUser(ctx, cfg.Auth.Username, string(cfg.Auth.Password))
	}
	if err != nil {
		_ = cli.Close()
		return nil, fmt.Errorf("cannot sign in to Iggy at %s: %w", cfg.Endpoint, err)
	}
	return cli, nil
}

// EnsureTopic returns the identifiers of a topic. It looks the topic up first,
// so a user who may not create topics can use one that exists.
func EnsureTopic(ctx context.Context, cli iggcon.Client, cfg *Config, topic string) (streamID, topicID iggcon.Identifier, err error) {
	fail := func(format string, args ...any) (iggcon.Identifier, iggcon.Identifier, error) {
		return iggcon.Identifier{}, iggcon.Identifier{}, fmt.Errorf(format, args...)
	}
	if streamID, err = iggcon.NewIdentifier(cfg.Stream); err != nil {
		return fail("invalid stream name %q: %w", cfg.Stream, err)
	}
	if topicID, err = iggcon.NewIdentifier(topic); err != nil {
		return fail("invalid topic name %q: %w", topic, err)
	}
	_, err = cli.GetTopic(ctx, streamID, topicID)
	if err == nil {
		return streamID, topicID, nil
	}
	if !IsNotFound(err) || !cfg.CreateTopics {
		return fail("cannot read the topic %q of stream %q: %w", topic, cfg.Stream, err)
	}
	_, err = cli.CreateStream(ctx, cfg.Stream, nil)
	if err = Settle(cli, err); err != nil && !errors.Is(err, ierror.ErrStreamNameAlreadyExists) {
		return fail("cannot create the stream %q: %w", cfg.Stream, err)
	}
	partitions := cfg.Partitions
	_, err = cli.CreateTopic(ctx, streamID, topic, &iggcon.TopicOptions{PartitionsCount: &partitions})
	if err = Settle(cli, err); err != nil && !errors.Is(err, ierror.ErrTopicNameAlreadyExists) {
		return fail("cannot create the topic %q: %w", topic, err)
	}
	return streamID, topicID, nil
}

// EnsureGroup creates the consumer group when it is missing.
func EnsureGroup(ctx context.Context, cli iggcon.Client, streamID, topicID iggcon.Identifier, group string) (iggcon.Identifier, error) {
	groupID, err := iggcon.NewIdentifier(group)
	if err != nil {
		return iggcon.Identifier{}, fmt.Errorf("invalid consumer group name %q: %w", group, err)
	}
	if _, err = cli.GetConsumerGroup(ctx, streamID, topicID, groupID); err == nil {
		return groupID, nil
	} else if !IsNotFound(err) {
		return iggcon.Identifier{}, fmt.Errorf("cannot read the consumer group %q: %w", group, err)
	}
	_, err = cli.CreateConsumerGroup(ctx, streamID, topicID, group)
	if err = Settle(cli, err); err != nil && !errors.Is(err, ierror.ErrConsumerGroupNameAlreadyExists) {
		return iggcon.Identifier{}, fmt.Errorf("cannot create the consumer group %q: %w", group, err)
	}
	return groupID, nil
}

// IsNotFound reports whether the stream, the topic or the group is missing.
func IsNotFound(err error) bool {
	for _, missing := range []error{
		ierror.ErrStreamIdNotFound, ierror.ErrStreamNameNotFound,
		ierror.ErrTopicIdNotFound, ierror.ErrTopicNameNotFound,
		ierror.ErrConsumerGroupIdNotFound, ierror.ErrConsumerGroupNameNotFound,
	} {
		if errors.Is(err, missing) {
			return true
		}
	}
	return false
}

// Settle finds the outcome of an operation whose reply was lost. The SDK blocks
// later operations of the same kind until the outcome is known. When it stays
// unknown, Settle gives the operation up and returns the error, so a retry can
// write the same data twice but never loses it.
func Settle(cli iggcon.Client, err error) error {
	var uncertain ierror.OperationUncertain
	if !errors.As(err, &uncertain) {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), settleTimeout)
	defer cancel()
	resolved := cli.ResolveOperation(ctx, uncertain.OperationID)
	if resolved != nil {
		_ = cli.AbandonOperation(context.Background(), uncertain.OperationID)
	}
	return resolved
}

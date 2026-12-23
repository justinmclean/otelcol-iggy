// SPDX-License-Identifier: Apache-2.0

package iggyexporter

import (
	"context"
	"fmt"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter"

	"github.com/justinmclean/otelcol-iggy/internal/iggyclient"
)

// sender writes the batches of one signal to its topic, one Iggy message for
// each batch.
type sender[T any] struct {
	set     exporter.Settings
	cfg     *Config
	signal  *iggyclient.SignalConfig
	resolve func(component.Host) (func(T) ([]byte, error), error)
	marshal func(T) ([]byte, error)

	// lock guards target. It is a channel so that waiting for it ends with the
	// context of a push.
	lock   chan struct{}
	client iggcon.Client
	target *target
}

type target struct {
	client        iggcon.Client
	stream, topic iggcon.Identifier
}

func newSender[T any](
	set exporter.Settings,
	cfg *Config,
	signal *iggyclient.SignalConfig,
	resolve func(component.Host) (func(T) ([]byte, error), error),
) *sender[T] {
	return &sender[T]{set: set, cfg: cfg, signal: signal, resolve: resolve, lock: make(chan struct{}, 1)}
}

// Start does not connect. The first push does, so a Collector starts while Iggy
// is down and the sending queue holds its data.
func (s *sender[T]) Start(_ context.Context, host component.Host) error {
	marshal, err := s.resolve(host)
	s.marshal = marshal
	return err
}

func (s *sender[T]) Shutdown(ctx context.Context) error {
	select {
	case s.lock <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-s.lock }()
	if s.client == nil {
		return nil
	}
	err := s.client.Close()
	s.client, s.target = nil, nil
	return err
}

func (s *sender[T]) push(ctx context.Context, data T) error {
	payload, err := s.marshal(data)
	if err != nil {
		return consumererror.NewPermanent(fmt.Errorf("cannot encode: %w", err))
	}
	message, err := iggcon.NewIggyMessage(payload)
	if err != nil {
		return consumererror.NewPermanent(fmt.Errorf("cannot make an Iggy message of %d bytes: %w", len(payload), err))
	}
	to, err := s.connect(ctx)
	if err != nil {
		return err
	}
	_, err = to.client.SendMessages(ctx, to.stream, to.topic, iggcon.None(), []iggcon.IggyMessage{message})
	if err = iggyclient.Settle(to.client, err); err != nil {
		if iggyclient.IsNotFound(err) {
			s.forget(to)
		}
		return fmt.Errorf("cannot send to topic %q: %w", s.signal.Topic, err)
	}
	return nil
}

// connect returns the target of the pushes, and makes it when there is none.
func (s *sender[T]) connect(ctx context.Context) (*target, error) {
	select {
	case s.lock <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-s.lock }()
	if s.target != nil {
		return s.target, nil
	}
	if s.client == nil {
		cli, err := iggyclient.Connect(ctx, &s.cfg.Config, s.set.Logger)
		if err != nil {
			return nil, err
		}
		s.client = cli
	}
	stream, topic, err := iggyclient.EnsureTopic(ctx, s.client, &s.cfg.Config, s.signal.Topic)
	if err != nil {
		return nil, err
	}
	s.target = &target{client: s.client, stream: stream, topic: topic}
	return s.target, nil
}

// forget makes the next push look the topic up again, after it was deleted.
func (s *sender[T]) forget(old *target) {
	s.lock <- struct{}{}
	if s.target == old {
		s.target = nil
	}
	<-s.lock
}

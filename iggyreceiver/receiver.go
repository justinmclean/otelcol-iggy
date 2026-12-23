// SPDX-License-Identifier: Apache-2.0

package iggyreceiver

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/apache/iggy/foreign/go/client/reader"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/zap"

	"github.com/justinmclean/otelcol-iggy/internal/iggyclient"
)

const (
	pollWait       = time.Second
	commitInterval = time.Second
	setupTimeout   = 30 * time.Second
	closeTimeout   = 5 * time.Second
	minBackoff     = 500 * time.Millisecond
	maxBackoff     = 30 * time.Second
)

// signal is what differs between logs, metrics and traces.
type signal[T any] struct {
	resolve func(component.Host) (func([]byte) (T, error), error)
	consume func(context.Context, T) error
	count   func(T) int
	start   func(context.Context) context.Context
	end     func(ctx context.Context, format string, count int, err error)
}

// topicReader hands the messages of one topic to a pipeline, as a member of the
// consumer group. A message counts as read only once the pipeline accepted it.
type topicReader[T any] struct {
	set       receiver.Settings
	logger    *zap.Logger
	cfg       *Config
	topic     *iggyclient.SignalConfig
	signal    signal[T]
	unmarshal func([]byte) (T, error)

	// run ends the reading. consume ends the call into the pipeline, which
	// Shutdown lets finish for as long as it may.
	run           context.Context
	stop          context.CancelFunc
	consume       context.Context
	cancelConsume context.CancelFunc
	done          chan struct{}
}

func newReader[T any](set receiver.Settings, cfg *Config, topic *iggyclient.SignalConfig, s signal[T]) *topicReader[T] {
	return &topicReader[T]{
		set: set, cfg: cfg, topic: topic, signal: s,
		logger: set.Logger.With(zap.String("stream", cfg.Stream), zap.String("topic", topic.Topic)),
	}
}

// Start does not wait for the connection, so a Collector starts while Iggy is down.
func (r *topicReader[T]) Start(_ context.Context, host component.Host) error {
	unmarshal, err := r.signal.resolve(host)
	if err != nil {
		return err
	}
	r.unmarshal = unmarshal
	r.run, r.stop = context.WithCancel(context.Background())              //nolint:gosec // Shutdown calls stop.
	r.consume, r.cancelConsume = context.WithCancel(context.Background()) //nolint:gosec // Shutdown calls cancelConsume.
	r.done = make(chan struct{})
	go func() {
		defer close(r.done)
		r.loop()
	}()
	return nil
}

func (r *topicReader[T]) Shutdown(ctx context.Context) error {
	if r.done == nil {
		return nil
	}
	r.stop()
	defer r.cancelConsume()
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// loop reads until Shutdown, and connects again after a failure.
func (r *topicReader[T]) loop() {
	wait := minBackoff
	for {
		connected, err := r.read()
		if r.run.Err() != nil {
			return
		}
		if connected {
			wait = minBackoff
		}
		r.logger.Error("Cannot read from Iggy, trying again", zap.Error(err), zap.Duration("in", wait))
		if !r.sleep(wait) {
			return
		}
		wait = min(2*wait, maxBackoff)
	}
}

// read runs one connection. connected tells whether it got as far as reading.
func (r *topicReader[T]) read() (connected bool, err error) {
	setup, cancel := context.WithTimeout(r.run, setupTimeout)
	defer cancel()
	cli, err := iggyclient.Connect(setup, &r.cfg.Config, r.set.Logger)
	if err != nil {
		return false, err
	}
	defer func() { _ = cli.Close() }()
	stream, topic, err := iggyclient.EnsureTopic(setup, cli, &r.cfg.Config, r.topic.Topic)
	if err != nil {
		return false, err
	}
	group, err := iggyclient.EnsureGroup(setup, cli, stream, topic, r.cfg.ConsumerGroup)
	if err != nil {
		return false, err
	}
	options := iggcon.WaitPollOptions(pollWait)
	options.Commit = iggcon.AutoCommitPolicy(iggcon.AutoCommit{Interval: commitInterval, After: iggcon.CommitAfterMarked})
	consumer, err := reader.NewIggyConsumer(setup, cli, stream, topic, iggcon.NewGroupConsumer(group), reader.WithPollOptions(options))
	if err != nil {
		return false, fmt.Errorf("cannot join the consumer group %q: %w", r.cfg.ConsumerGroup, err)
	}
	defer func() {
		// This stores the position of the last message the pipeline accepted.
		ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
		defer cancel()
		if closeErr := consumer.Shutdown(ctx); closeErr != nil {
			r.logger.Warn("Cannot store the last position, some data may be read again", zap.Error(closeErr))
		}
	}()
	r.logger.Info("Reading from Iggy", zap.String("consumer_group", r.cfg.ConsumerGroup))

	for {
		message, err := consumer.Next(r.run)
		if err != nil {
			if r.run.Err() != nil {
				return true, nil
			}
			if err = r.readFailed(consumer, err); err != nil {
				return true, err
			}
			continue
		}
		if !r.deliver(message) {
			return true, nil
		}
		if err := consumer.Mark(message.Checkpoint); err != nil {
			// The partition moved to another member while the pipeline had the message.
			r.logger.Debug("Position not stored", zap.Uint32("partition", message.PartitionID), zap.Error(err))
		}
	}
}

// readFailed returns nil when the reader goes on by itself, or an error that
// needs a new connection.
func (r *topicReader[T]) readFailed(consumer *reader.IggyConsumer, err error) error {
	var readError *reader.ReadError
	if !errors.As(err, &readError) {
		return err
	}
	if readError.PartitionID == nil {
		r.logger.Warn("Read failed, the client tries again", zap.Error(err))
		return nil
	}
	if readError.Skip == nil {
		return err
	}
	r.logger.Error("Iggy message does not decode, dropping it", zap.Error(err))
	return consumer.Seek(r.run, *readError.PartitionID, *readError.Skip)
}

// deliver hands a message to the pipeline until it takes it or refuses it for
// good. It returns false when Shutdown came first, which leaves the message in
// Iggy for the next reader.
func (r *topicReader[T]) deliver(message reader.ReceivedMessage) bool {
	fields := []zap.Field{zap.Uint32("partition", message.PartitionID), zap.Uint64("offset", message.Checkpoint.Offset())}
	for wait := minBackoff; ; wait = min(2*wait, maxBackoff) {
		ctx := r.signal.start(r.consume)
		// The pipeline may change what it is given, so each attempt decodes again.
		data, err := r.unmarshal(message.Message.Payload)
		if err != nil {
			r.signal.end(ctx, r.topic.Format(), 0, err)
			r.logger.Error("Cannot decode the message, dropping it", append(fields, zap.Error(err))...)
			return true
		}
		count := r.signal.count(data)
		err = r.signal.consume(ctx, data)
		r.signal.end(ctx, r.topic.Format(), count, err)
		if err == nil {
			return true
		}
		if consumererror.IsPermanent(err) {
			r.logger.Error("The pipeline refused the message for good, dropping it", append(fields, zap.Error(err))...)
			return true
		}
		if r.run.Err() != nil {
			return false
		}
		r.logger.Warn("The pipeline refused the message, trying again", append(fields, zap.Error(err), zap.Duration("in", wait))...)
		if !r.sleep(wait) {
			return false
		}
	}
}

func (r *topicReader[T]) sleep(wait time.Duration) bool {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-r.run.Done():
		return false
	}
}

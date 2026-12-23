// SPDX-License-Identifier: Apache-2.0

// Package e2e tests the exporter and the receiver against the Iggy servers of
// docker-compose.yml. The tests are skipped unless IGGY_E2E is set.
package e2e

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exportertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/testdata"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/receiver/receivertest"
	"go.uber.org/zap/zaptest"

	"github.com/justinmclean/otelcol-iggy/iggyexporter"
	"github.com/justinmclean/otelcol-iggy/iggyreceiver"
	"github.com/justinmclean/otelcol-iggy/internal/iggyclient"
)

const (
	plain   = "localhost:18190"
	withTLS = "localhost:18191"
	soon    = 30 * time.Second
	tick    = 20 * time.Millisecond
)

func configs(t *testing.T, change func(*iggyclient.Config)) (*iggyexporter.Config, *iggyreceiver.Config) {
	t.Helper()
	if os.Getenv("IGGY_E2E") == "" {
		t.Skip("set IGGY_E2E=1 and start the servers of docker-compose.yml")
	}
	e := iggyexporter.NewFactory().CreateDefaultConfig().(*iggyexporter.Config)
	r := iggyreceiver.NewFactory().CreateDefaultConfig().(*iggyreceiver.Config)
	for _, c := range []*iggyclient.Config{&e.Config, &r.Config} {
		c.Endpoint = plain
		c.Auth = iggyclient.AuthConfig{Username: "iggy", Password: "iggy"}
		c.Stream = fmt.Sprintf("e2e-%d", time.Now().UnixNano())
		if change != nil {
			change(c)
		}
	}
	r.Stream = e.Stream
	return e, r
}

func start(t *testing.T, c component.Component) (stop func()) {
	t.Helper()
	require.NoError(t, c.Start(context.Background(), componenttest.NewNopHost()))
	var once sync.Once
	stop = func() {
		once.Do(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			require.NoError(t, c.Shutdown(ctx))
		})
	}
	t.Cleanup(stop)
	return stop
}

func exporterSettings(t *testing.T) exporter.Settings {
	set := exportertest.NewNopSettings(component.MustNewType("iggy"))
	set.Logger = zaptest.NewLogger(t)
	return set
}

func receiverSettings(t *testing.T) receiver.Settings {
	set := receivertest.NewNopSettings(component.MustNewType("iggy"))
	set.Logger = zaptest.NewLogger(t)
	return set
}

func logsExporter(t *testing.T, cfg *iggyexporter.Config) (exporter.Logs, func()) {
	e, err := iggyexporter.NewFactory().CreateLogs(context.Background(), exporterSettings(t), cfg)
	require.NoError(t, err)
	return e, start(t, e)
}

func logsReceiver(t *testing.T, cfg *iggyreceiver.Config, next consumer.Logs) func() {
	r, err := iggyreceiver.NewFactory().CreateLogs(context.Background(), receiverSettings(t), cfg, next)
	require.NoError(t, err)
	return start(t, r)
}

func numbered(n int) plog.Logs {
	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetInt(int64(n))
	return ld
}

// inbox counts how often each number arrived. refuse can turn a batch away.
type inbox struct {
	mu     sync.Mutex
	seen   map[int]int
	calls  int
	refuse func(n, call int) error
}

func (*inbox) Capabilities() consumer.Capabilities { return consumer.Capabilities{} }

func (i *inbox) ConsumeLogs(_ context.Context, ld plog.Logs) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	n := int(ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().Int())
	i.calls++
	if i.refuse != nil {
		if err := i.refuse(n, i.calls); err != nil {
			return err
		}
	}
	if i.seen == nil {
		i.seen = map[int]int{}
	}
	i.seen[n]++
	return nil
}

func (i *inbox) counts() (distinct, total int) {
	i.mu.Lock()
	defer i.mu.Unlock()
	for _, n := range i.seen {
		total += n
	}
	return len(i.seen), total
}

func (i *inbox) has(want int) func() bool {
	return func() bool { distinct, _ := i.counts(); return distinct == want }
}

func roundTrip(t *testing.T, e *iggyexporter.Config, r *iggyreceiver.Config) {
	ctx := context.Background()
	logs, metrics, traces := testdata.GenerateLogs(7), testdata.GenerateMetrics(5), testdata.GenerateTraces(3)

	logsOut, _ := logsExporter(t, e)
	metricsOut, err := iggyexporter.NewFactory().CreateMetrics(ctx, exporterSettings(t), e)
	require.NoError(t, err)
	start(t, metricsOut)
	tracesOut, err := iggyexporter.NewFactory().CreateTraces(ctx, exporterSettings(t), e)
	require.NoError(t, err)
	start(t, tracesOut)

	var logsIn consumertest.LogsSink
	var metricsIn consumertest.MetricsSink
	var tracesIn consumertest.TracesSink
	logsReceiver(t, r, &logsIn)
	metricsRecv, err := iggyreceiver.NewFactory().CreateMetrics(ctx, receiverSettings(t), r, &metricsIn)
	require.NoError(t, err)
	start(t, metricsRecv)
	tracesRecv, err := iggyreceiver.NewFactory().CreateTraces(ctx, receiverSettings(t), r, &tracesIn)
	require.NoError(t, err)
	start(t, tracesRecv)

	require.NoError(t, logsOut.ConsumeLogs(ctx, logs))
	require.NoError(t, metricsOut.ConsumeMetrics(ctx, metrics))
	require.NoError(t, tracesOut.ConsumeTraces(ctx, traces))
	require.Eventually(t, func() bool {
		return len(logsIn.AllLogs()) == 1 && len(metricsIn.AllMetrics()) == 1 && len(tracesIn.AllTraces()) == 1
	}, soon, tick)
	require.Equal(t, testdata.GenerateLogs(7), logsIn.AllLogs()[0])
	require.Equal(t, testdata.GenerateMetrics(5), metricsIn.AllMetrics()[0])
	require.Equal(t, testdata.GenerateTraces(3), tracesIn.AllTraces()[0])
}

func TestRoundTrip(t *testing.T) {
	for _, encoding := range []string{"", "otlp_json"} {
		t.Run("encoding "+encoding, func(t *testing.T) {
			e, r := configs(t, func(c *iggyclient.Config) {
				c.Logs.Encoding, c.Metrics.Encoding, c.Traces.Encoding = encoding, encoding, encoding
			})
			roundTrip(t, e, r)
		})
	}
}

func TestTLS(t *testing.T) {
	e, r := configs(t, func(c *iggyclient.Config) {
		c.Endpoint = withTLS
		c.TLS = configoptional.Some(iggyclient.TLSConfig{InsecureSkipVerify: true})
	})
	roundTrip(t, e, r)
}

// The certificate of the test server is self-signed, so a client that checks
// certificates must refuse it.
func TestTLSRefusesAnUnknownCertificate(t *testing.T) {
	e, _ := configs(t, func(c *iggyclient.Config) {
		c.Endpoint = withTLS
		c.TLS = configoptional.Some(iggyclient.TLSConfig{})
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := iggyclient.Connect(ctx, &e.Config, zaptest.NewLogger(t))
	require.Error(t, err)
	t.Log(err)
}

func TestToken(t *testing.T) {
	e, r := configs(t, nil)
	ctx := context.Background()
	admin, err := iggyclient.Connect(ctx, &e.Config, zaptest.NewLogger(t))
	require.NoError(t, err)
	defer func() { _ = admin.Close() }()
	name := fmt.Sprintf("t%d", time.Now().UnixNano())
	token, err := admin.CreatePersonalAccessToken(ctx, name, 0)
	require.NoError(t, err)
	defer func() { _ = admin.DeletePersonalAccessToken(ctx, name) }()
	auth := iggyclient.AuthConfig{Token: configopaque.String(token.Token)}
	e.Auth, r.Auth = auth, auth
	roundTrip(t, e, r)
}

func TestRefusedBatchIsDeliveredAgain(t *testing.T) {
	e, r := configs(t, nil)
	out, _ := logsExporter(t, e)
	in := &inbox{refuse: func(_, call int) error {
		if call <= 2 {
			return errors.New("busy")
		}
		return nil
	}}
	logsReceiver(t, r, in)
	require.NoError(t, out.ConsumeLogs(context.Background(), numbered(1)))
	require.Eventually(t, in.has(1), soon, tick)
	_, total := in.counts()
	require.Equal(t, 1, total)
}

func TestBadBatchesDoNotBlockTheTopic(t *testing.T) {
	e, r := configs(t, nil)
	ctx := context.Background()
	out, _ := logsExporter(t, e)
	in := &inbox{refuse: func(n, _ int) error {
		if n == 1 {
			return consumererror.NewPermanent(errors.New("never"))
		}
		return nil
	}}
	logsReceiver(t, r, in)

	cli, err := iggyclient.Connect(ctx, &e.Config, zaptest.NewLogger(t))
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()
	stream, topic, err := iggyclient.EnsureTopic(ctx, cli, &e.Config, e.Logs.Topic)
	require.NoError(t, err)
	junk, err := iggcon.NewIggyMessage([]byte("not telemetry"))
	require.NoError(t, err)
	_, err = cli.SendMessages(ctx, stream, topic, iggcon.None(), []iggcon.IggyMessage{junk})
	require.NoError(t, err)

	require.NoError(t, out.ConsumeLogs(ctx, numbered(1)))
	require.NoError(t, out.ConsumeLogs(ctx, numbered(2)))
	require.Eventually(t, in.has(1), soon, tick)
	require.Equal(t, 1, in.seen[2])
}

// A receiver that stops while the pipeline refuses a batch must leave that
// batch for the next receiver, and must not hand over again what was accepted.
func TestRestartedReceiverGoesOn(t *testing.T) {
	e, r := configs(t, nil)
	ctx := context.Background()
	out, stopOut := logsExporter(t, e)
	for n := range 10 {
		require.NoError(t, out.ConsumeLogs(ctx, numbered(n)))
	}
	stopOut() // drains the queue

	first := &inbox{refuse: func(_, call int) error {
		if call > 4 {
			return errors.New("busy")
		}
		return nil
	}}
	stopFirst := logsReceiver(t, r, first)
	require.Eventually(t, func() bool { first.mu.Lock(); defer first.mu.Unlock(); return first.calls >= 5 }, soon, tick)
	stopFirst()

	second := &inbox{}
	logsReceiver(t, r, second)
	require.Eventually(t, second.has(6), soon, tick)
	time.Sleep(time.Second)
	_, total := second.counts()
	require.Equal(t, 6, total)
	for n := range first.seen {
		require.Zero(t, second.seen[n], "batch %d came twice", n)
	}
}

func TestTwoReceiversShareTheTopic(t *testing.T) {
	const batches = 200
	e, r := configs(t, func(c *iggyclient.Config) { c.Partitions = 4 })
	ctx := context.Background()
	out, _ := logsExporter(t, e)
	a, b := &inbox{}, &inbox{}
	logsReceiver(t, r, a)
	logsReceiver(t, r, b)
	time.Sleep(3 * time.Second)
	for n := range batches {
		require.NoError(t, out.ConsumeLogs(ctx, numbered(n)))
	}
	sum := func() int { _, x := a.counts(); _, y := b.counts(); return x + y }
	require.Eventually(t, func() bool { return sum() >= batches }, soon, tick)
	x, _ := a.counts()
	y, _ := b.counts()
	t.Logf("a %d, b %d", x, y)
	require.Equal(t, batches, sum())
	require.NotZero(t, x)
	require.NotZero(t, y)
}

func TestExporterMakesADeletedTopicAgain(t *testing.T) {
	e, _ := configs(t, nil)
	ctx := context.Background()
	out, _ := logsExporter(t, e)
	cli, err := iggyclient.Connect(ctx, &e.Config, zaptest.NewLogger(t))
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()
	stream, _ := iggcon.NewIdentifier(e.Stream)
	topic, _ := iggcon.NewIdentifier(e.Logs.Topic)
	stored := func() bool {
		details, err := cli.GetTopic(ctx, stream, topic)
		return err == nil && details.MessagesCount == 1
	}
	require.NoError(t, out.ConsumeLogs(ctx, numbered(1)))
	require.Eventually(t, stored, soon, tick)
	require.NoError(t, cli.DeleteTopic(ctx, stream, topic))
	require.NoError(t, out.ConsumeLogs(ctx, numbered(2)))
	require.Eventually(t, stored, soon, tick)
}

// This test stops the plain server, so it runs by itself: IGGY_E2E=restart.
func TestServerRestart(t *testing.T) {
	if os.Getenv("IGGY_E2E") != "restart" {
		t.Skip("set IGGY_E2E=restart")
	}
	docker := func(args ...string) {
		output, err := exec.Command("docker", args...).CombinedOutput() //nolint:gosec // The arguments are constants of this test.
		require.NoError(t, err, string(output))
	}
	const batches = 300
	e, r := configs(t, nil)
	in := &inbox{}

	// Both start while the server is down.
	docker("stop", "otelcol-iggy")
	out, _ := logsExporter(t, e)
	logsReceiver(t, r, in)
	for n := range 100 {
		require.NoError(t, out.ConsumeLogs(context.Background(), numbered(n)))
	}
	docker("start", "otelcol-iggy")
	require.Eventually(t, in.has(100), 90*time.Second, tick)

	// The server goes away between two batches of a connected exporter, and the
	// last 100 batches are sent while it is down.
	for n := 100; n < batches; n++ {
		if n == 200 {
			docker("stop", "otelcol-iggy")
			distinct, _ := in.counts()
			t.Logf("%d of %d batches had arrived when the server stopped", distinct, n)
		}
		require.NoError(t, out.ConsumeLogs(context.Background(), numbered(n)))
	}
	time.Sleep(3 * time.Second)
	require.False(t, in.has(batches)(), "everything arrived while the server was down")
	docker("start", "otelcol-iggy")
	require.Eventually(t, in.has(batches), 90*time.Second, tick)
	time.Sleep(2 * time.Second)
	distinct, total := in.counts()
	t.Logf("%d batches sent, %d arrived, %d of them twice", batches, distinct, total-distinct)
}

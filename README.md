# Apache Iggy exporter and receiver for the OpenTelemetry Collector

The exporter writes logs, metrics and traces to [Apache Iggy](https://iggy.apache.org) topics. The receiver reads them back into a Collector pipeline. With default settings the two use the same stream, topics and encoding.

Both are in development. They are built on the Iggy Go SDK 0.10.0 and Collector 0.167.0, and tested against Iggy server 0.10.0.

## Use

Add both to a [Collector Builder](https://opentelemetry.io/docs/collector/custom-collector/) manifest. [builder-config.yaml](builder-config.yaml) builds a Collector from this folder, and [example-config.yaml](example-config.yaml) sends OTLP through Iggy.

```yaml
exporters:
  iggy:
    endpoint: localhost:8090
    auth:
      username: ${env:IGGY_USERNAME}
      password: ${env:IGGY_PASSWORD}

receivers:
  iggy:
    endpoint: localhost:8090
    auth:
      username: ${env:IGGY_USERNAME}
      password: ${env:IGGY_PASSWORD}
```

## Settings of both

| Setting | Default | Description |
| --- | --- | --- |
| `endpoint` | `localhost:8090` | Address of the server's TCP listener. |
| `auth.username`, `auth.password` | | User to sign in with. |
| `auth.token` | | Personal access token, instead of a user. |
| `tls` | off | TLS is on when this section is present, even when it is empty. |
| `tls.ca_file` | system CAs | CA certificate that signed the server's certificate. |
| `tls.server_name_override` | from `endpoint` | Name to check the server's certificate against. |
| `tls.insecure_skip_verify` | `false` | Accepts any server certificate. |
| `stream` | `otel` | Stream that holds the topics. |
| `create_topics` | `true` | Creates the stream and topics when they are missing. |
| `partitions` | `1` | Partition count of a topic that the component creates. |
| `logs.topic`, `metrics.topic`, `traces.topic` | `otel_logs`, `otel_metrics`, `otel_traces` | Topic of each signal. |
| `<signal>.encoding` | `otlp_proto` | `otlp_proto` or `otlp_json`. |
| `<signal>.encoding_extension` | | ID of an encoding extension, instead of `encoding`. |

## Exporter

The exporter also takes the Collector's standard `timeout`, `sending_queue` and `retry_on_failure` settings. Each batch becomes one Iggy message, and Iggy spreads the messages over the partitions.

The Collector starts even when Iggy is down. Batches wait in the sending queue, which is in memory unless `sending_queue.storage` names a storage extension. A batch whose reply was lost can be written twice.

## Receiver

| Setting | Default | Description |
| --- | --- | --- |
| `consumer_group` | `otel-collector` | Group that stores the position. Collectors with the same group share the partitions of a topic. |

A new group starts at the first message of the topic. The position moves on only after the pipeline accepts a batch, and is stored once a second and at shutdown. After a crash, the batches of the last second can arrive again.

When the pipeline refuses a batch, the receiver tries it again until it is accepted. A batch that does not decode, or that the pipeline refuses permanently, is logged and dropped.

## Tests

```bash
go test ./...
docker compose up -d
IGGY_E2E=1 go test -race ./internal/e2e
IGGY_E2E=restart go test -race -run TestServerRestart ./internal/e2e
```

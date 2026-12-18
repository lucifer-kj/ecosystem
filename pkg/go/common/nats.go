package common

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type NATSClient struct {
	Conn *nats.Conn
	JS   jetstream.JetStream
}

// ConnectNATS connects to NATS using NATS_URL and NATS_TOKEN from env and initializes JetStream.
func ConnectNATS(ctx context.Context, serviceName string) (*NATSClient, error) {
	url := os.Getenv("NATS_URL")
	if url == "" {
		url = nats.DefaultURL
	}
	token := os.Getenv("NATS_TOKEN")

	opts := []nats.Option{
		nats.Name(serviceName),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(2 * time.Second),
	}
	if token != "" {
		opts = append(opts, nats.Token(token))
	}

	nc, err := nats.Connect(url, opts...)
	if err != nil {
		return nil, fmt.Errorf("nats connect: %w", err)
	}

	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("jetstream init: %w", err)
	}

	return &NATSClient{Conn: nc, JS: js}, nil
}

// BootstrapStreams idempotently creates the core Streams (JOBS, EVENTS, DLQ)
// and KV buckets (idempotency, approvals).
func (c *NATSClient) BootstrapStreams(ctx context.Context) error {
	streams := []jetstream.StreamConfig{
		{
			Name:       "JOBS",
			Subjects:   []string{"jobs.dispatch.*", "jobs.forger.*"},
			Retention:  jetstream.WorkQueuePolicy,
			Storage:    jetstream.FileStorage,
			MaxBytes:   256 * 1024 * 1024,
			Duplicates: 30 * time.Second,
		},
		{
			Name:      "EVENTS",
			Subjects:  []string{"events.>"},
			Retention: jetstream.LimitsPolicy,
			Storage:   jetstream.FileStorage,
			MaxAge:    7 * 24 * time.Hour,
			MaxBytes:  256 * 1024 * 1024,
		},
		{
			Name:      "DLQ",
			Subjects:  []string{"dlq.>"},
			Retention: jetstream.LimitsPolicy,
			Storage:   jetstream.FileStorage,
			MaxAge:    30 * 24 * time.Hour,
			MaxBytes:  128 * 1024 * 1024,
		},
	}

	for _, cfg := range streams {
		if _, err := c.JS.CreateOrUpdateStream(ctx, cfg); err != nil {
			return fmt.Errorf("bootstrap stream %s: %w", cfg.Name, err)
		}
	}

	kvs := []jetstream.KeyValueConfig{
		{
			Bucket:  "idempotency",
			TTL:     24 * time.Hour,
			Storage: jetstream.FileStorage,
		},
		{
			Bucket:  "approvals",
			TTL:     15 * time.Minute,
			Storage: jetstream.FileStorage,
		},
		{
			Bucket:  "results",
			TTL:     1 * time.Hour,
			Storage: jetstream.FileStorage,
		},
	}

	for _, kvCfg := range kvs {
		if _, err := c.JS.CreateOrUpdateKeyValue(ctx, kvCfg); err != nil {
			return fmt.Errorf("bootstrap kv %s: %w", kvCfg.Bucket, err)
		}
	}

	return nil
}

func (c *NATSClient) Close() {
	if c.Conn != nil {
		c.Conn.Close()
	}
}

// ProtoMarshaler is implemented by Protobuf-generated messages with Marshal().
type ProtoMarshaler interface {
	Marshal() ([]byte, error)
}

// ProtoUnmarshaler is implemented by Protobuf-generated messages with Unmarshal().
type ProtoUnmarshaler interface {
	Unmarshal([]byte) error
}

// PublishProto marshals a Protobuf message to binary and publishes it to JetStream.
func (c *NATSClient) PublishProto(ctx context.Context, subject string, msg ProtoMarshaler) error {
	data, err := msg.Marshal()
	if err != nil {
		return fmt.Errorf("marshal proto %s: %w", subject, err)
	}
	if _, err := c.JS.Publish(ctx, subject, data); err != nil {
		return fmt.Errorf("publish proto %s: %w", subject, err)
	}
	return nil
}

// UnmarshalProto decodes a binary Protobuf payload into msg.
func UnmarshalProto(data []byte, msg ProtoUnmarshaler) error {
	if err := msg.Unmarshal(data); err != nil {
		return fmt.Errorf("unmarshal proto: %w", err)
	}
	return nil
}

// RequestEphemeral uses Core NATS (no JetStream persistence) for fast ephemeral request-reply.
func (c *NATSClient) RequestEphemeral(ctx context.Context, subject string, data []byte, timeout time.Duration) ([]byte, error) {
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	msg, err := c.Conn.RequestWithContext(rctx, subject, data)
	if err != nil {
		return nil, err
	}
	return msg.Data, nil
}

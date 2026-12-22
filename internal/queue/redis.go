package queue

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	StreamName = "relay:jobs"
	GroupName  = "relay-workers"
)

type Message struct {
	ID            string
	JobID         string
	CorrelationID string
}

type Client struct {
	rdb    *redis.Client
	stream string
	group  string
}

// TLSConfig configures verified TLS for Redis connections. When enabled, the
// system trust store is used unless CAFile is set, and certificate
// verification is always performed (there is no insecure skip-verify mode).
type TLSConfig struct {
	Enabled    bool
	CAFile     string
	CertFile   string
	KeyFile    string
	ServerName string
}

// ClientOptions configures a Redis transport client.
type ClientOptions struct {
	Addr     string
	Username string
	Password string
	DB       int
	TLS      TLSConfig
}

// NewClient builds a Redis client, loading TLS material when configured.
// Passwords are placed only in the Redis AUTH handshake, never in errors.
func NewClient(opts ClientOptions) (*Client, error) {
	redisOpts := &redis.Options{
		Addr:     opts.Addr,
		Username: opts.Username,
		Password: opts.Password,
		DB:       opts.DB,
	}
	tlsConfig, err := buildTLSConfig(opts.TLS, opts.Addr)
	if err != nil {
		return nil, err
	}
	redisOpts.TLSConfig = tlsConfig
	return newClient(redis.NewClient(redisOpts), StreamName, GroupName), nil
}

func buildTLSConfig(cfg TLSConfig, addr string) (*tls.Config, error) {
	if !cfg.Enabled {
		return nil, nil
	}
	serverName := cfg.ServerName
	if serverName == "" {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, errors.New("redis TLS requires a valid server name or host:port address")
		}
		serverName = host
	}
	tlsConfig := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: serverName,
	}
	if cfg.CAFile != "" {
		caPEM, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read REDIS_TLS_CA_FILE: %w", err)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(caPEM) {
			return nil, errors.New("REDIS_TLS_CA_FILE does not contain a valid PEM certificate")
		}
		tlsConfig.RootCAs = roots
	}
	if (cfg.CertFile == "") != (cfg.KeyFile == "") {
		return nil, errors.New("REDIS_TLS_CERT_FILE and REDIS_TLS_KEY_FILE must be set together")
	}
	if cfg.CertFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("load Redis client certificate/key: %w", err)
		}
		tlsConfig.Certificates = []tls.Certificate{cert}
	}
	return tlsConfig, nil
}

func newClient(rdb *redis.Client, stream, group string) *Client {
	return &Client{rdb: rdb, stream: stream, group: group}
}

func (c *Client) Close() error {
	return c.rdb.Close()
}

func (c *Client) Ping(ctx context.Context) error {
	return c.rdb.Ping(ctx).Err()
}

func (c *Client) PublishJob(ctx context.Context, jobID, correlationID string) error {
	values := map[string]any{"job_id": jobID}
	if correlationID != "" {
		values["correlation_id"] = correlationID
	}
	err := c.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: c.stream,
		Values: values,
	}).Err()
	if err != nil {
		return fmt.Errorf("xadd job %s: %w", jobID, err)
	}
	return nil
}

func (c *Client) EnsureGroup(ctx context.Context) error {
	err := c.rdb.XGroupCreateMkStream(ctx, c.stream, c.group, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return fmt.Errorf("create consumer group: %w", err)
	}
	return nil
}

func (c *Client) Read(ctx context.Context, consumer string, count int64, block time.Duration) ([]Message, error) {
	streams, err := c.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    c.group,
		Consumer: consumer,
		Streams:  []string{c.stream, ">"},
		Count:    count,
		Block:    block,
	}).Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("xreadgroup: %w", err)
	}

	var messages []Message
	for _, stream := range streams {
		for _, msg := range stream.Messages {
			messages = append(messages, parseMessage(msg))
		}
	}
	return messages, nil
}

// ClaimStale transfers ownership of pending messages idle for longer than minIdle
// to consumer. It follows XAUTOCLAIM cursors so fresh entries at the front of
// the pending list cannot starve older stale messages.
func (c *Client) ClaimStale(ctx context.Context, consumer string, minIdle time.Duration, count int64) ([]Message, error) {
	if count <= 0 {
		count = 100
	}
	start := "0-0"
	var messages []Message
	for {
		msgs, next, err := c.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream:   c.stream,
			Group:    c.group,
			Consumer: consumer,
			MinIdle:  minIdle,
			Start:    start,
			Count:    count,
		}).Result()
		if err != nil {
			return nil, fmt.Errorf("xautoclaim: %w", err)
		}
		for _, msg := range msgs {
			messages = append(messages, parseMessage(msg))
		}
		if next == "0-0" || next == "" {
			break
		}
		start = next
	}
	return messages, nil
}

func (c *Client) Ack(ctx context.Context, messageID string) error {
	if err := c.rdb.XAck(ctx, c.stream, c.group, messageID).Err(); err != nil {
		return fmt.Errorf("xack %s: %w", messageID, err)
	}
	return nil
}

func (c *Client) SetHeartbeat(ctx context.Context, workerID string, payload []byte, ttl time.Duration) error {
	if err := c.rdb.Set(ctx, heartbeatKey(workerID), payload, ttl).Err(); err != nil {
		return fmt.Errorf("set worker heartbeat: %w", err)
	}
	return nil
}

func (c *Client) ClearHeartbeat(ctx context.Context, workerID string) error {
	if err := c.rdb.Del(ctx, heartbeatKey(workerID)).Err(); err != nil {
		return fmt.Errorf("clear worker heartbeat: %w", err)
	}
	return nil
}

func heartbeatKey(workerID string) string {
	return "relay:workers:" + workerID
}

func parseMessage(msg redis.XMessage) Message {
	jobID, _ := msg.Values["job_id"].(string)
	correlationID, _ := msg.Values["correlation_id"].(string)
	return Message{ID: msg.ID, JobID: jobID, CorrelationID: correlationID}
}

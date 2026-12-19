package audit

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkgredis "github.com/turnkeystaffing/go-redis"
)

// prefixOnlyRedis is a RedisClient without an unprefixed view (go-redis Unprefixable), like
// a service's own wrapper or fake.
type prefixOnlyRedis struct{ pkgredis.RedisClient }

func bufferLogger(buf *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewTextHandler(io.MultiWriter(os.Stdout, buf), nil))
}

// AIN-347 AC-21: a client without an unprefixed view still works (its keys keep its prefix,
// as before), and the writer and the consumer say so at startup, naming the prefix.
func TestSharedKeys_ClientWithoutViewWarns(t *testing.T) {
	client := prefixOnlyRedis{pkgredis.NewMockRedisClient()} // prefix get-native-auth:

	var writerLog bytes.Buffer
	cfg := withTestService(DefaultRedisQueueWriterConfig())
	w, err := NewRedisQueueWriter(cfg, client, bufferLogger(&writerLog))
	require.NoError(t, err)
	require.NoError(t, w.WriteBatch(context.Background(), []FinalAuditEvent{createTestFinalEvent()}))
	assert.Contains(t, writerLog.String(), "no unprefixed view")
	assert.Contains(t, writerLog.String(), "get-native-auth:")

	var consumerLog bytes.Buffer
	NewRedisQueueConsumer(RedisQueueConsumerConfig{QueueKey: DefaultFallbackQueueKey, BRPOPTimeout: time.Millisecond},
		client, &mockAuditLogger{}, bufferLogger(&consumerLog))
	assert.Contains(t, consumerLog.String(), "no unprefixed view")
}

// A client with an unprefixed view (go-redis's own clients) gets no warning.
func TestSharedKeys_ClientWithViewDoesNotWarn(t *testing.T) {
	var logs bytes.Buffer
	_, err := NewRedisQueueWriter(withTestService(DefaultRedisQueueWriterConfig()), pkgredis.NewMockRedisClient(), bufferLogger(&logs))
	require.NoError(t, err)
	NewRedisQueueConsumer(RedisQueueConsumerConfig{QueueKey: DefaultFallbackQueueKey, BRPOPTimeout: time.Millisecond},
		pkgredis.NewMockRedisClient(), &mockAuditLogger{}, bufferLogger(&logs))
	assert.NotContains(t, logs.String(), "no unprefixed view")
}

package audit

import (
	"fmt"
	"log/slog"

	"github.com/turnkeystaffing/go-authclient"
	pkgredis "github.com/turnkeystaffing/go-redis"
)

// ProducerRouterConfig configures the NewProducerRouter factory for producer-side audit wiring.
// When RedisClient or RedisQueue.Client is provided: three-tier chain HTTPWriter →
// RedisQueueWriter → FileWriter. When neither is: two-tier chain HTTPWriter → FileWriter
// (Redis skipped entirely). The queue uses RedisQueue.Client when set, else RedisClient;
// either way its key is stored as configured, without the client's prefix (AIN-347 AC-21).
//
// Give the queue's client a ReadTimeout of at most 3 s (0 is go-redis's default, 3 s), or turn on
// its ContextTimeoutEnabled. Otherwise, with a full event buffer and a Redis that doesn't answer,
// Log waits for the whole ReadTimeout before it writes the event to the file (AIN-356 AC-10). Don't
// use go-redis's negative values: -1 waits forever without ContextTimeoutEnabled, -2 also with it.
// The factory of a lazy client needs a time limit of its own.
type ProducerRouterConfig struct {
	HTTP          HTTPWriterConfig         // HTTPWriter configuration (BaseURL, ServiceName, etc.)
	TokenProvider authclient.TokenProvider // OAuth token provider for HTTPWriter authentication
	RedisClient   pkgredis.RedisClient     // Redis client for the router's metrics and, without RedisQueue.Client, for RedisQueueWriter (nil = no metrics in Redis)
	RedisQueue    RedisQueueWriterConfig   // RedisQueueWriter configuration (optional, defaults applied; ServiceName defaults to HTTP.ServiceName and must match it; Client is a dedicated queue client)
	FileDir       string                   // FileWriter output directory (required)
	FileReplay    FileReplayConfig         // FileReplayer configuration (optional, defaults from FileDir)
	RouterConfig  *AuditConfig             // Pipeline config override (optional, defaults applied)
}

// ProducerRouter holds the components created by NewProducerRouter.
// Callers manage lifecycle independently: Start the router and replayer, Shutdown in reverse order.
type ProducerRouter struct {
	Router   *AuditRouter
	Replayer *FileReplayer
}

// NewProducerRouter creates an AuditRouter configured with DispatchChain strategy.
// When RedisClient or RedisQueue.Client is provided: HTTPWriter → RedisQueueWriter →
// FileWriter (three-tier); the queue uses RedisQueue.Client when set, else RedisClient.
// When neither is: HTTPWriter → FileWriter (two-tier, Redis skipped).
// A FileReplayer is wired to the HTTPWriter for automatic recovery replay.
//
// Panics on nil dependencies (fail-fast pattern). Returns error for configuration issues.
func NewProducerRouter(cfg ProducerRouterConfig, log *slog.Logger) (*ProducerRouter, error) {
	if log == nil {
		panic("NewProducerRouter: log cannot be nil")
	}
	if cfg.TokenProvider == nil {
		panic("NewProducerRouter: TokenProvider cannot be nil")
	}
	if cfg.FileDir == "" {
		return nil, fmt.Errorf("producer router: FileDir is required")
	}

	// --- HTTPWriter (tier 1: primary) ---
	httpWriter, err := NewHTTPWriter(cfg.HTTP, cfg.TokenProvider, log)
	if err != nil {
		return nil, fmt.Errorf("producer router: http writer: %w", err)
	}

	// --- FileWriter (last-resort tier) ---
	fileWriter, err := NewFileWriter(cfg.FileDir, "daily", 100*1024*1024, log) // 100MB rotation
	if err != nil {
		return nil, fmt.Errorf("producer router: file writer: %w", err)
	}

	// --- AuditRouter with DispatchChain ---
	routerCfg := cfg.RouterConfig
	if routerCfg == nil {
		routerCfg = DefaultConfig()
	}
	routerCfg.DispatchStrategy = DispatchChain

	redisClient := cfg.RedisClient
	if redisClient == nil {
		redisClient = pkgredis.NewNoopClient()
	}
	router := NewAuditRouter(routerCfg, log, redisClient)

	// Registration order = fallback priority
	router.RegisterWriter(httpWriter, true)

	// --- RedisQueueWriter (tier 2: fallback) — only when Redis is available ---
	// The Redis writer stamps the same service name the HTTPWriter sends, so an event
	// is stored under one service whichever path delivers it. An explicit name is checked
	// against the rule and then against HTTP.ServiceName also without Redis, so a wrong
	// one shows before Redis is turned on; HTTP.ServiceName itself was already checked by
	// NewHTTPWriter above.
	switch cfg.RedisQueue.ServiceName {
	case "":
		cfg.RedisQueue.ServiceName = cfg.HTTP.ServiceName
	case cfg.HTTP.ServiceName:
	default:
		if err := ValidateServiceName(cfg.RedisQueue.ServiceName); err != nil {
			return nil, fmt.Errorf("producer router: RedisQueue.ServiceName: %w", err)
		}
		return nil, fmt.Errorf("producer router: RedisQueue.ServiceName differs from HTTP.ServiceName")
	}
	queueClient := cfg.RedisQueue.Client
	if queueClient == nil {
		queueClient = cfg.RedisClient
	}
	if queueClient != nil {
		cfg.RedisQueue.Validate()
		redisWriter, redisErr := NewRedisQueueWriter(cfg.RedisQueue, queueClient, log)
		if redisErr != nil {
			return nil, fmt.Errorf("producer router: redis queue writer: %w", redisErr)
		}
		router.RegisterWriter(redisWriter, false)
	}

	router.RegisterWriter(fileWriter, false)

	// --- FileReplayer wired to HTTPWriter ---
	replayCfg := cfg.FileReplay
	if replayCfg.Directory == "" {
		replayCfg = DefaultFileReplayConfig(cfg.FileDir)
	}
	replayer, err := NewFileReplayer(replayCfg, httpWriter, log)
	if err != nil {
		return nil, fmt.Errorf("producer router: file replayer: %w", err)
	}
	// The replayer claims files through the file writer, so it never removes the file the
	// writer still writes to (AIN-347 AC-26).
	replayer.writer = fileWriter

	return &ProducerRouter{
		Router:   router,
		Replayer: replayer,
	}, nil
}

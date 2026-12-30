package audit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/turnkeystaffing/go-authclient"
	"github.com/turnkeystaffing/go-opentelemetry"
)

// HTTPWriterConfig configures the HTTPWriter for delivering audit events to the audit service.
// Per P3 (hardening): this config is writer-specific, separate from AuditConfig (pipeline config).
type HTTPWriterConfig struct {
	BaseURL        string        // Audit service base URL (required, e.g. "https://audit.example.com")
	ServiceName    string        // Producer service name for wire format (required, e.g. "auth-service")
	Timeout        time.Duration // HTTP request timeout (default: 10s)
	MaxRetries     int           // Max retry attempts for transient failures (default: 3)
	RetryBaseDelay time.Duration // Base delay for exponential backoff (default: 100ms)
}

// DefaultHTTPWriterConfig returns an HTTPWriterConfig with sensible defaults.
// BaseURL and ServiceName must be set by the caller.
func DefaultHTTPWriterConfig() HTTPWriterConfig {
	return HTTPWriterConfig{
		Timeout:        10 * time.Second,
		MaxRetries:     3,
		RetryBaseDelay: 100 * time.Millisecond,
	}
}

// Validate checks the HTTPWriterConfig for errors.
func (c *HTTPWriterConfig) Validate() error {
	if c.BaseURL == "" {
		return fmt.Errorf("http writer: base URL is required")
	}

	parsed, err := url.Parse(c.BaseURL)
	if err != nil {
		return fmt.Errorf("http writer: invalid base URL: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return fmt.Errorf("http writer: base URL scheme must be http or https, got %q", parsed.Scheme)
	}
	if parsed.Host == "" {
		return fmt.Errorf("http writer: base URL must include a host")
	}

	// The audit service rejects each event whose service breaks this rule, while still
	// answering 202, so a bad name would lose every event: it is refused here instead.
	if err := ValidateServiceName(c.ServiceName); err != nil {
		return fmt.Errorf("http writer: %w", err)
	}

	if c.Timeout <= 0 {
		c.Timeout = 10 * time.Second
	}
	if c.MaxRetries < 0 {
		c.MaxRetries = 0
	}
	if c.RetryBaseDelay < 0 {
		c.RetryBaseDelay = 0
	}

	return nil
}

// httpBatchRequest is the wire format for the audit service batch endpoint.
// Matches internal/audit/gateway/dto/ingestion.go:IngestionRequest.
type httpBatchRequest struct {
	Events []httpEventDTO `json:"events"`
}

// httpEventDTO is the wire format for a single audit event.
// Matches internal/audit/gateway/dto/ingestion.go:EventDTO.
type httpEventDTO struct {
	EventID       string                 `json:"event_id"`
	Service       string                 `json:"service"`
	Action        string                 `json:"action"`
	Actor         string                 `json:"actor"`
	Resource      httpResourceDTO        `json:"resource"`
	Outcome       string                 `json:"outcome"`
	Timestamp     string                 `json:"timestamp"`
	Metadata      map[string]interface{} `json:"metadata,omitempty"`
	FailureReason string                 `json:"failure_reason,omitempty"`
	IPAddress     string                 `json:"ip_address,omitempty"`
	UserAgent     string                 `json:"user_agent,omitempty"`
}

// httpResourceDTO is the wire format for a resource reference.
// Matches internal/audit/gateway/dto/ingestion.go:ResourceDTO.
type httpResourceDTO struct {
	Type string `json:"type"`
	ID   string `json:"id,omitempty"`
}

// httpIngestionResponse is the wire format for the batch endpoint response.
// Matches internal/audit/gateway/dto/ingestion.go:IngestionResponse.
type httpIngestionResponse struct {
	Accepted int                  `json:"accepted"`
	Rejected int                  `json:"rejected"`
	EventIDs []string             `json:"event_ids"`
	Errors   []httpIngestionError `json:"errors"`
}

// httpIngestionError describes a per-event rejection from the audit service.
// Matches internal/audit/gateway/dto/ingestion.go:IngestionError.
type httpIngestionError struct {
	Index     *int   `json:"index"`
	EventID   string `json:"event_id,omitempty"`
	Reason    string `json:"reason"`
	Retryable bool   `json:"retryable"`
}

// finalEventToDTO converts a FinalAuditEvent to the audit service wire format.
func finalEventToDTO(event FinalAuditEvent, serviceName string) httpEventDTO {
	dto := httpEventDTO{
		EventID:       event.ID.String(),
		Service:       serviceName,
		Action:        event.Action,
		Outcome:       event.Outcome,
		Timestamp:     event.Timestamp.Format(time.RFC3339Nano),
		FailureReason: event.FailureReason,
		UserAgent:     event.UserAgent,
		Resource: httpResourceDTO{
			Type: event.ResourceType,
		},
	}

	// The end user's IP and user agent, as seen by the producing service.
	// The audit service keeps these instead of the producer's own connection.
	if event.IPAddress != nil {
		dto.IPAddress = *event.IPAddress
	}

	if event.UserID != nil {
		dto.Actor = event.UserID.String()
	}

	if event.ResourceID != nil {
		dto.Resource.ID = event.ResourceID.String()
	}

	// Defensive copy of metadata map
	if len(event.ContextData) > 0 {
		dto.Metadata = make(map[string]interface{}, len(event.ContextData))
		for k, v := range event.ContextData {
			dto.Metadata[k] = v
		}
	}

	return dto
}

// healthPath is the audit service's liveness probe (GET, 200 when up). It was renamed from
// /health/liveness in get-native-platform fd52485 (2026-03-13); checking the old path made
// every health check fail, so the FileReplayer never replayed buffered files (AIN-347 AC-28).
const healthPath = "/health/live"

// HTTPWriter implements AuditWriter for delivering audit events to the audit service via HTTP.
// This is the primary delivery channel on the producer side. WriteBatch returns errors on failure
// so the AuditRouter can apply its dispatch strategy (chain fallback or fan-out).
type HTTPWriter struct {
	client         *http.Client
	batchURL       string // pre-computed: baseURL + "/api/v1/events/batch"
	healthURL      string // pre-computed: baseURL + healthPath
	serviceName    string
	tokenProvider  authclient.TokenProvider
	maxRetries     int
	retryBaseDelay time.Duration
	log            *slog.Logger

	// Health check caching (same pattern as FileWriter)
	mu            sync.Mutex
	lastHealthAt  time.Time
	lastHealthErr error
}

const (
	maxRetryBackoff = 5 * time.Second
	maxRetryAfter   = 5 * time.Second // cap server-provided Retry-After — must not stall the worker
)

// NewHTTPWriter creates a new HTTP-based audit writer.
func NewHTTPWriter(cfg HTTPWriterConfig, tokenProvider authclient.TokenProvider, log *slog.Logger) (*HTTPWriter, error) {
	if log == nil {
		panic("audit: logger is required")
	}
	if tokenProvider == nil {
		panic("audit: token provider is required")
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	baseURL := strings.TrimRight(cfg.BaseURL, "/")

	if strings.HasPrefix(baseURL, "http://") {
		log.Warn("http writer: BaseURL uses plaintext HTTP — Bearer token will be transmitted without TLS",
			"base_url", baseURL)
	}

	baseClient := &http.Client{
		Timeout: cfg.Timeout,
		Transport: &http.Transport{
			MaxIdleConnsPerHost: 10,
		},
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse // reject redirects to prevent SSRF/token leak
		},
	}
	client := opentelemetry.NewInstrumentedHTTPClient(baseClient)

	return &HTTPWriter{
		client:         client,
		batchURL:       baseURL + "/api/v1/events/batch",
		healthURL:      baseURL + healthPath,
		serviceName:    cfg.ServiceName,
		tokenProvider:  tokenProvider,
		maxRetries:     cfg.MaxRetries,
		retryBaseDelay: cfg.RetryBaseDelay,
		log:            log,
	}, nil
}

// WriteBatch sends a batch of audit events to the audit service via HTTP POST.
// Returns nil on successful delivery (202), error on failure.
func (w *HTTPWriter) WriteBatch(ctx context.Context, events []FinalAuditEvent) error {
	if len(events) == 0 {
		return nil
	}

	body, err := w.encodeBatch(events)
	if err != nil {
		return err
	}

	// Retry loop — token fetched per attempt so background refresh is picked up between retries
	// (Story 2-1 deferred finding: re-fetch token on each retry attempt)
	var lastErr error
	for attempt := 0; attempt <= w.maxRetries; attempt++ {
		if attempt > 0 {
			delay := w.retryDelay(lastErr, attempt-1)
			w.log.Warn("http writer: retrying after transient failure",
				"attempt", attempt+1,
				"max_attempts", w.maxRetries+1,
				"retry_delay", delay.String(),
				"events", len(events))

			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return fmt.Errorf("http writer: context canceled during retry: %w", ctx.Err())
			case <-timer.C:
			}
		}

		// Get bearer token per attempt (picks up refreshed tokens between retries)
		token, err := w.tokenProvider.Token(ctx)
		if err != nil {
			return fmt.Errorf("http writer: token error: %w", err)
		}

		_, lastErr = w.doRequest(ctx, body, token, len(events))
		if lastErr == nil {
			return nil
		}

		// Check if error is retryable
		if !isRetryable(lastErr) {
			w.invalidateHealthCache()
			return lastErr
		}
	}

	w.invalidateHealthCache()
	w.log.Error("http writer: delivery failed after retries",
		"attempts", w.maxRetries+1,
		"events", len(events))
	return lastErr
}

// writeBatchOnce sends a batch with one request, for the FileReplayer, which does its own pacing
// and retries. It returns the indexes of the events the audit service refused in a 202. Live events
// go through WriteBatch.
func (w *HTTPWriter) writeBatchOnce(ctx context.Context, events []FinalAuditEvent) (refused []int, err error) {
	body, err := w.encodeBatch(events)
	if err != nil {
		return nil, err
	}
	token, err := w.tokenProvider.Token(ctx)
	if err != nil {
		return nil, fmt.Errorf("http writer: token error: %w", err)
	}
	resp, err := w.doRequest(ctx, body, token, len(events))
	if err != nil {
		w.invalidateHealthCache()
		return nil, err
	}
	return refusedIndexes(resp, events), nil
}

// refusedIndexes says which events a 202 refused: by index when it fits the event ID, else by ID. When the answer doesn't
// name them all, every event counts as refused: the caller keeps those, and one kept too many does no
// harm.
func refusedIndexes(resp httpIngestionResponse, events []FinalAuditEvent) []int {
	if resp.Rejected <= 0 && len(resp.Errors) == 0 {
		return nil
	}
	named := make(map[int]bool, len(resp.Errors))
	for _, e := range resp.Errors {
		if e.Index != nil && *e.Index >= 0 && *e.Index < len(events) &&
			(e.EventID == "" || events[*e.Index].ID.String() == e.EventID) {
			named[*e.Index] = true
			continue
		}
		for i, event := range events { // every one, as an ID can be there twice
			if e.EventID != "" && event.ID.String() == e.EventID {
				named[i] = true
			}
		}
	}
	if len(named) < max(resp.Rejected, len(resp.Errors)) {
		named = make(map[int]bool, len(events))
		for i := range events {
			named[i] = true
		}
	}
	return slices.Sorted(maps.Keys(named))
}

// encodeBatch builds the request body for the batch endpoint.
func (w *HTTPWriter) encodeBatch(events []FinalAuditEvent) ([]byte, error) {
	dtos := make([]httpEventDTO, len(events))
	for i, event := range events {
		dtos[i] = finalEventToDTO(event, w.serviceName)
	}
	body, err := json.Marshal(httpBatchRequest{Events: dtos})
	if err != nil {
		return nil, fmt.Errorf("http writer: marshal error: %w", err)
	}
	return body, nil
}

// doRequest executes a single HTTP POST to the batch endpoint. It returns the answer of a 202, which
// stores the batch except for the events it names as refused.
func (w *HTTPWriter) doRequest(ctx context.Context, body []byte, token string, eventCount int) (answer httpIngestionResponse, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.batchURL, bytes.NewReader(body))
	if err != nil {
		return answer, fmt.Errorf("http writer: request creation error: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)

	resp, err := w.client.Do(req)
	if err != nil {
		return answer, &retryableError{err: fmt.Errorf("http writer: network error: %w", err)}
	}
	defer resp.Body.Close()

	// Read response body (limit to 1MB to prevent abuse)
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))

	if resp.StatusCode == http.StatusAccepted {
		// Parse response to check for rejections
		var ingestionResp httpIngestionResponse
		if err := json.Unmarshal(respBody, &ingestionResp); err != nil {
			w.log.Warn("http writer: the audit service's 202 can't be read, counting the batch as stored",
				"error", err,
				"total_sent", eventCount)
			ingestionResp = httpIngestionResponse{}
		} else if ingestionResp.Rejected > 0 {
			attrs := []any{
				"accepted", ingestionResp.Accepted,
				"rejected", ingestionResp.Rejected,
				"total_sent", eventCount,
			}
			for i, e := range ingestionResp.Errors {
				prefix := fmt.Sprintf("errors.%d.", i)
				attrs = append(attrs, prefix+"reason", e.Reason)
				if e.EventID != "" {
					attrs = append(attrs, prefix+"event_id", e.EventID)
				}
				attrs = append(attrs, prefix+"retryable", e.Retryable)
			}
			w.log.Warn("http writer: audit service rejected some events", attrs...)
		}
		return ingestionResp, nil
	}

	// Non-2xx responses
	statusErr := &statusError{code: resp.StatusCode}

	switch {
	case resp.StatusCode == http.StatusTooManyRequests:
		// 429 — extract Retry-After if present
		if retryAfter := resp.Header.Get("Retry-After"); retryAfter != "" {
			if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds > 0 {
				return answer, &retryableError{err: statusErr, retryAfter: time.Duration(seconds) * time.Second}
			}
		}
		return answer, &retryableError{err: statusErr}
	case resp.StatusCode >= 500:
		return answer, &retryableError{err: statusErr}
	default:
		// 4xx (except 429) — not retryable
		return answer, statusErr
	}
}

// retryDelay computes the delay before the next retry attempt.
// Uses server-provided Retry-After if available (capped at maxRetryAfter),
// otherwise falls back to exponential backoff with jitter.
func (w *HTTPWriter) retryDelay(lastErr error, attempt int) time.Duration {
	// Honor server-provided Retry-After (e.g., from 429)
	var re *retryableError
	if errors.As(lastErr, &re) && re.retryAfter > 0 {
		delay := re.retryAfter
		if delay > maxRetryAfter {
			delay = maxRetryAfter
		}
		return delay
	}
	return w.backoffDelay(attempt)
}

// backoffDelay computes exponential backoff: baseDelay * 2^attempt, capped at maxRetryBackoff.
func (w *HTTPWriter) backoffDelay(attempt int) time.Duration {
	return calcBackoff(w.retryBaseDelay, maxRetryBackoff, attempt)
}

// Shutdown closes idle HTTP connections.
func (w *HTTPWriter) Shutdown(_ context.Context) error {
	w.client.CloseIdleConnections()
	w.log.Info("HTTPWriter shutdown complete")
	return nil
}

// Health checks audit service availability via the liveness probe.
// Results are cached for 30 seconds to avoid excessive probing.
// Cache is invalidated when the request for a batch fails, after WriteBatch's retries.
// The mutex is NOT held during the HTTP call to avoid blocking WriteBatch.
func (w *HTTPWriter) Health(ctx context.Context) error {
	const healthCacheTTL = 30 * time.Second

	// Check cache under lock
	w.mu.Lock()
	if !w.lastHealthAt.IsZero() && time.Since(w.lastHealthAt) < healthCacheTTL {
		err := w.lastHealthErr
		w.mu.Unlock()
		return err
	}
	w.mu.Unlock()

	// Perform HTTP call WITHOUT holding the lock
	healthCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(healthCtx, http.MethodGet, w.healthURL, nil)
	if err != nil {
		healthErr := fmt.Errorf("http writer health: request creation error: %w", err)
		w.updateHealthCache(healthErr)
		return healthErr
	}

	resp, err := w.client.Do(req)
	if err != nil {
		healthErr := fmt.Errorf("http writer health: %w", err)
		w.updateHealthCache(healthErr)
		return healthErr
	}
	defer resp.Body.Close()
	// Drain body (bounded) to enable connection reuse
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))

	if resp.StatusCode != http.StatusOK {
		healthErr := fmt.Errorf("http writer health: audit service returned status %d", resp.StatusCode)
		w.updateHealthCache(healthErr)
		return healthErr
	}

	w.updateHealthCache(nil)
	return nil
}

// updateHealthCache stores the health check result under the mutex.
func (w *HTTPWriter) updateHealthCache(err error) {
	w.mu.Lock()
	w.lastHealthAt = time.Now()
	w.lastHealthErr = err
	w.mu.Unlock()
}

// invalidateHealthCache forces the next Health() call to perform a real check.
func (w *HTTPWriter) invalidateHealthCache() {
	w.mu.Lock()
	w.lastHealthAt = time.Time{}
	w.mu.Unlock()
}

// Name returns the unique identifier for this writer.
func (w *HTTPWriter) Name() string {
	return "http"
}

// statusError is any answer from the batch endpoint other than 202, with its status code.
type statusError struct {
	code int
}

func (e *statusError) Error() string {
	return fmt.Sprintf("http writer: delivery failed with status %d", e.code)
}

// retryableError wraps an error that indicates a transient failure eligible for retry.
type retryableError struct {
	err        error
	retryAfter time.Duration // non-zero if server provided Retry-After
}

func (e *retryableError) Error() string { return e.err.Error() }
func (e *retryableError) Unwrap() error { return e.err }

// isRetryable checks if an error should be retried.
func isRetryable(err error) bool {
	var re *retryableError
	return errors.As(err, &re)
}

var _ AuditWriter = (*HTTPWriter)(nil)

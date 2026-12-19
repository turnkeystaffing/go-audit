package audit

import (
	"log/slog"

	pkgredis "github.com/turnkeystaffing/go-redis"
)

// sharedKeysClient returns the client the fallback queue and dead-letter list are read and
// written through: c's unprefixed view (go-redis Unprefixable), so those keys are stored
// exactly as configured (audit:fallback:queue, audit:fallback:deadletter) whatever prefix
// the service's client adds to its own keys, and every producer meets the audit service's
// consumer on them (AIN-347 AC-21).
//
// A client without a view is used as it is: its keys keep its prefix (the behaviour before
// go-redis v0.3.0), and a warning names the prefix. A wrapper that embeds a go-redis client
// inherits its Unprefixed method, which bypasses the wrapper for these keys; such a wrapper
// should implement Unprefixed itself to keep its behaviour.
func sharedKeysClient(c pkgredis.RedisClient, log *slog.Logger, component, key string) pkgredis.RedisClient {
	view, ok := pkgredis.AsUnprefixed(c)
	if !ok {
		if prefix := c.GetPrefix(); prefix != "" {
			log.Warn(component+": redis client has no unprefixed view; the shared key gets the client's prefix",
				"key", key, "prefix", prefix)
		}
	}
	return view
}

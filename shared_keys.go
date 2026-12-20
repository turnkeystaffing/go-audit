package audit

import (
	"errors"

	pkgredis "github.com/turnkeystaffing/go-redis"
)

// errNoUnprefixedView refuses a Redis client that can't reach the shared fallback keys.
var errNoUnprefixedView = errors.New("redis client offers no unprefixed view (go-redis Unprefixable): the shared fallback keys would get its prefix")

// sharedKeysClient returns the client the fallback queue and dead-letter list are read and
// written through: c's unprefixed view (go-redis Unprefixable, v0.3.0+), so those keys are
// stored exactly as configured (audit:fallback:queue, audit:fallback:deadletter) whatever
// prefix the service's client adds to its own keys, and every producer meets the audit
// service's consumer on them (AIN-347 AC-21).
//
// A client without a view is refused (errNoUnprefixedView): its keys would get its prefix,
// where no other service reads them, and the events would be lost when the TTL expires.
// go-redis's own clients (PrefixedClient, LazyFallbackClient, the noop client and the mock)
// all have a view. A wrapper that embeds one inherits its Unprefixed method, which then
// bypasses the wrapper for these keys; such a wrapper implements Unprefixed itself to keep
// its behaviour (returning itself when it adds no prefix).
func sharedKeysClient(c pkgredis.RedisClient) (pkgredis.RedisClient, error) {
	view, ok := pkgredis.AsUnprefixed(c)
	if !ok {
		return nil, errNoUnprefixedView
	}
	return view, nil
}

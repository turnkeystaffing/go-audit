package audit

import (
	"fmt"

	pkgredis "github.com/turnkeystaffing/go-redis"
)

// errNoUnprefixedView refuses a Redis client that can't reach the shared fallback keys. It
// wraps go-redis's ErrNoUnprefixedView, the error a lazy client's failing view returns, so
// errors.Is matches the startup refusal and the runtime failure alike.
var errNoUnprefixedView = fmt.Errorf("%w: implement Unprefixed (a client without a prefix returns itself)", pkgredis.ErrNoUnprefixedView)

// sharedKeysClient returns the client the fallback queue and dead-letter list are read and
// written through: c's unprefixed view (go-redis Unprefixable, v0.3.0+), so those keys are
// stored exactly as configured (audit:fallback:queue, audit:fallback:deadletter) whatever
// prefix the service's client adds to its own keys, and every producer meets the audit
// service's consumer on them (AIN-347 AC-21).
//
// A client without a view is refused (errNoUnprefixedView): its keys could get its prefix,
// where no other service reads them, and the events would be lost when the TTL expires. The
// check never calls the client (not even GetPrefix), so a client without a prefix is refused
// too, and a lazy client is not connected at startup. go-redis's own clients
// (PrefixedClient, LazyFallbackClient, the noop client and the mock) all have a view; a lazy
// client reports one before it connects, and if the client it connects to has none, its view
// fails closed (go-redis v0.3.1+): every command returns an error, so the producer goes on
// to its next tier and the consumer backs off. A wrapper that embeds one of these clients
// inherits its Unprefixed method, which then bypasses the wrapper for these keys; such a
// wrapper implements Unprefixed itself to keep its behaviour (returning itself when it adds
// no prefix).
func sharedKeysClient(c pkgredis.RedisClient) (pkgredis.RedisClient, error) {
	view, ok := pkgredis.AsUnprefixed(c)
	if !ok {
		return nil, errNoUnprefixedView
	}
	return view, nil
}

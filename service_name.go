package audit

import (
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// MaxServiceNameLength is the longest service name, in characters (runes), that the
// audit service stores (its service column is varchar(100)).
const MaxServiceNameLength = 100

// ReservedServiceName is the service of the audit service's own events. No producer
// may use it: an event claiming it would pass as one of the audit service's own.
const ReservedServiceName = "audit-service"

// Errors returned by ValidateServiceName, one per rule. The audit service maps each to
// its own rejection reason with errors.Is.
var (
	ErrServiceNameRequired     = errors.New("service name is required")
	ErrServiceNameTooLong      = fmt.Errorf("service name must be at most %d characters", MaxServiceNameLength)
	ErrServiceNameControlChars = errors.New("service name must not contain control characters")
	ErrServiceNameReserved     = fmt.Errorf("service name %q is reserved for the audit service", ReservedServiceName)
)

// ValidateServiceName is the one rule for an event's service, shared by every producer
// path (HTTPWriter, RedisQueueWriter, and FileReplayer through the HTTPWriter), the
// RedisQueueConsumer and the audit service's ingestion: not empty or whitespace-only,
// at most MaxServiceNameLength runes, no control character (unicode.IsControl), and not
// ReservedServiceName (matched exactly). The value is checked as is, never trimmed.
func ValidateServiceName(name string) error {
	if strings.TrimSpace(name) == "" {
		return ErrServiceNameRequired
	}
	if utf8.RuneCountInString(name) > MaxServiceNameLength {
		return ErrServiceNameTooLong
	}
	if strings.ContainsFunc(name, unicode.IsControl) {
		return ErrServiceNameControlChars
	}
	if name == ReservedServiceName {
		return ErrServiceNameReserved
	}
	return nil
}

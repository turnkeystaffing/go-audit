package audit

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"
)

// MaxServiceNameLength is the longest service name, in characters, that the audit
// service stores (its service column is varchar(100)).
const MaxServiceNameLength = 100

// ReservedServiceName is the service of the audit service's own events. No producer
// may use it: an event claiming it would pass as one of the audit service's own.
// Other spellings (Audit-Service, "audit-service ") are already refused by
// serviceNamePattern.
const ReservedServiceName = "audit-service"

// serviceNamePattern is the character rule: lowercase letters a–z, digits, '.', '_'
// and '-', starting and ending with a letter or digit. It leaves no room for spaces,
// control or invisible characters, or look-alike letters.
var serviceNamePattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9._-]*[a-z0-9])?$`)

// Errors returned by ValidateServiceName, one per rule. The audit service maps each to
// its own rejection reason with errors.Is.
var (
	ErrServiceNameRequired     = errors.New("service name is required")
	ErrServiceNameTooLong      = fmt.Errorf("service name must be at most %d characters", MaxServiceNameLength)
	ErrServiceNameInvalidChars = errors.New("service name must contain only lowercase letters, digits, '.', '_' and '-', and start and end with a letter or digit")
	ErrServiceNameReserved     = fmt.Errorf("service name %q is reserved for the audit service", ReservedServiceName)
)

// ValidateServiceName is the one rule for an event's service, shared by every producer
// path (HTTPWriter, RedisQueueWriter, and FileReplayer through the HTTPWriter), the
// RedisQueueConsumer and the audit service's ingestion, checked in this order: not
// empty or whitespace-only, at most MaxServiceNameLength characters, matching
// serviceNamePattern, and not ReservedServiceName.
func ValidateServiceName(name string) error {
	if strings.TrimSpace(name) == "" {
		return ErrServiceNameRequired
	}
	if utf8.RuneCountInString(name) > MaxServiceNameLength {
		return ErrServiceNameTooLong
	}
	if !serviceNamePattern.MatchString(name) {
		return ErrServiceNameInvalidChars
	}
	if name == ReservedServiceName {
		return ErrServiceNameReserved
	}
	return nil
}

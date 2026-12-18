package audit

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rejectedServiceNames are the names the audit service rejects at ingestion; every
// producer path and the consumer refuse them with the same rule (AC-18).
var rejectedServiceNames = []struct {
	name    string
	service string
	err     error
}{
	{"empty", "", ErrServiceNameRequired},
	{"whitespace only", " \t ", ErrServiceNameRequired},
	{"over 100 characters", strings.Repeat("a", 101), ErrServiceNameTooLong},
	{"upper case", "Email-Service", ErrServiceNameInvalidChars},
	{"space inside", "email service", ErrServiceNameInvalidChars},
	{"padded", " email-service ", ErrServiceNameInvalidChars},
	{"starts with a dash", "-email", ErrServiceNameInvalidChars},
	{"ends with a dot", "email.", ErrServiceNameInvalidChars},
	{"non-ASCII letter", "émail-service", ErrServiceNameInvalidChars},
	{"newline", "email\nservice", ErrServiceNameInvalidChars},
	{"NUL", "email\x00service", ErrServiceNameInvalidChars},
	{"DEL", "email\x7fservice", ErrServiceNameInvalidChars},
	{"C1 control", "email\u0085service", ErrServiceNameInvalidChars},
	{"zero-width space", "email\u200bservice", ErrServiceNameInvalidChars},
	{"byte order mark", "\ufeffemail-service", ErrServiceNameInvalidChars},
	{"reserved, other case", "Audit-Service", ErrServiceNameInvalidChars},
	{"reserved, trailing space", "audit-service ", ErrServiceNameInvalidChars},
	{"reserved", "audit-service", ErrServiceNameReserved},
}

func TestValidateServiceName_Rejects(t *testing.T) {
	for _, tc := range rejectedServiceNames {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorIs(t, ValidateServiceName(tc.service), tc.err)
		})
	}
}

func TestValidateServiceName_Accepts(t *testing.T) {
	for _, service := range []string{
		"email-service",
		"a",                      // one character
		strings.Repeat("a", 100), // the limit
		"my.service_1",
		"9svc",
		"audit-service-2", // only the reserved name itself
	} {
		assert.NoError(t, ValidateServiceName(service), "%q", service)
	}
}

func TestServiceNameRule_Values(t *testing.T) {
	assert.Equal(t, 100, MaxServiceNameLength, "the audit service's service column is varchar(100)")
	assert.Equal(t, "audit-service", ReservedServiceName, "the audit service's own events use this name")
}

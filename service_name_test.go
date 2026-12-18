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
	{"over 100 characters", strings.Repeat("é", 101), ErrServiceNameTooLong},
	{"newline", "email\nservice", ErrServiceNameControlChars},
	{"NUL", "email\x00service", ErrServiceNameControlChars},
	{"DEL", "email\x7fservice", ErrServiceNameControlChars},
	{"C1 control", "email\u0085service", ErrServiceNameControlChars},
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
		strings.Repeat("é", 100), // the limit counts characters, not bytes
		" email-service ",        // checked as is, never trimmed
		"Audit-Service",          // the reserved name is matched exactly, as the audit service does
		"audit-service-2",
	} {
		assert.NoError(t, ValidateServiceName(service), "%q", service)
	}
}

func TestServiceNameRule_Values(t *testing.T) {
	assert.Equal(t, 100, MaxServiceNameLength, "the audit service's service column is varchar(100)")
	assert.Equal(t, "audit-service", ReservedServiceName, "the audit service's own events use this name")
}

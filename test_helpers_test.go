package audit

// strPtr returns a pointer to the given string. Test helper.
func strPtr(s string) *string {
	return &s
}

// testServiceName is the producer service name used by tests that build a RedisQueueWriter.
const testServiceName = "test-service"

// withTestService returns cfg with ServiceName set to testServiceName. Test helper.
func withTestService(cfg RedisQueueWriterConfig) RedisQueueWriterConfig {
	cfg.ServiceName = testServiceName
	return cfg
}

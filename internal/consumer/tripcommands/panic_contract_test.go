package tripcommands

//go:generate go run go.uber.org/mock/mockgen -destination=panic_mocks_test.go -package=tripcommands go.opentelemetry.io/otel/propagation TextMapPropagator

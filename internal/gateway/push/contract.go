package push

// Mock the generated PushServiceClient to verify outgoing proto messages and
// deadlines independently of the local bufconn integration tests.
//go:generate go run go.uber.org/mock/mockgen -destination=mocks_test.go -package=push github.com/UnusualNick/template/internal/generated/push/v1 PushServiceClient

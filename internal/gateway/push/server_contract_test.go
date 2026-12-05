package push

//go:generate go run go.uber.org/mock/mockgen -destination=server_mocks_test.go -package=push github.com/UnusualNick/template/internal/generated/push/v1 PushServiceServer

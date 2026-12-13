package postgres_test

import "github.com/UnusualNick/template/internal/usecase/trip/createcommand"

//go:generate go run go.uber.org/mock/mockgen -destination=processed_commands_mocks_test.go -package=postgres_test -mock_names=CommandStore=MockCommandStore github.com/UnusualNick/template/internal/usecase/trip/createcommand CommandStore

var _ createcommand.CommandStore = (*MockCommandStore)(nil)

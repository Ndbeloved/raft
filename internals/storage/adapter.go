package storage

import (
	"context"

	"github.com/ndbeloved/internals/log"
)

type LoadStateResponse struct {
	CurrentTerm uint64
	VotedFor    string
}

type LoadLogsResponse[T any] []log.LogEntry[T]

type Storage[T any] interface {
	SaveState(ctx context.Context, term uint64, votedForId string) error
	LoadState(ctx context.Context) LoadStateResponse
	LoadLogs(ctx context.Context) LoadLogsResponse[T]
	LoadLastLog(ctx context.Context) (log.LogEntry[T], error)
}

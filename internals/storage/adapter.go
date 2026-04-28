package storage

import (
	"context"

	"github.com/ndbeloved/internals/log"
)

type LoadStateResponse struct {
	CurrentTerm uint64
	VotedFor    string
}

type LoadLogsResponse []log.LogEntry

type Storage interface {
	SaveState(ctx context.Context, term uint64, votedForId string) error
	LoadState(ctx context.Context) (LoadStateResponse, error)
	LoadLogs(ctx context.Context, start uint64) (LoadLogsResponse, error)
	LoadLastLog(ctx context.Context) (log.LogEntry, error)
}

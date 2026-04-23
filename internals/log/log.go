package log

type LogEntry[T any] struct {
	Index   uint64
	Term    uint64
	Command T
}

type LogStore[T any] interface {
	GetLastIndex() uint64
	GetLastTerm() uint64
	GetEntry(index uint64) LogEntry[T]
	Append(entries []LogEntry[T])
	DeleteFrom(index uint64)
}

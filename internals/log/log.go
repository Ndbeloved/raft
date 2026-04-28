package log

type LogEntry struct {
	Index   uint64
	Term    uint64
	Command []byte
}

type LogStore interface {
	GetLastIndex() uint64
	GetLastTerm() uint64
	GetEntry(index uint64) LogEntry
	Append(entries []LogEntry)
	DeleteFrom(index uint64)
}

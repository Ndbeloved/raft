package sqlitestore

import "github.com/ndbeloved/internals/log"

type SQLiteLogStore struct {
	entries []log.LogEntry
}

func NewLogStore() *SQLiteLogStore {
	return &SQLiteLogStore{
		entries: make([]log.LogEntry, 0),
	}
}

func (s *SQLiteLogStore) GetLastIndex() uint64 {
	return 0
}
func (s *SQLiteLogStore) GetLastTerm() uint64 {
	return 0
}
func (s *SQLiteLogStore) GetEntry(index uint64) log.LogEntry {
	return log.LogEntry{}
}
func (s *SQLiteLogStore) Append(entries []log.LogEntry) {

}

func (s *SQLiteLogStore) DeleteFrom(index uint64) {}

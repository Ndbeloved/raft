package storage

import (
	"context"
	"database/sql"
	"fmt"

	_ "github.com/mattn/go-sqlite3"
	"github.com/ndbeloved/internals/log"
)

type SQLstorage[T any] struct {
	db *sql.DB
}

func NewStorage[T any](path string) (*SQLstorage[T], error) {
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		return nil, err
	}
	s := &SQLstorage[T]{db: db}
	if err := s.init(context.Background()); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *SQLstorage[T]) init(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()

	queries := []string{
		`
        CREATE TABLE IF NOT EXISTS meta (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			current_term INTEGER NOT NULL,
			voted_for TEXT
		);
        `,
		`
        CREATE TABLE IF NOT EXISTS log (
            idx INTEGER PRIMARY KEY,
            term INTEGER NOT NULL,
            command BLOB NOT NULL
        );
        `,
	}

	for _, q := range queries {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("creating table: %w", err)
		}
	}

	if _, err = tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO meta (id, current_term, voted_for)
		VALUES (1, 0, NULL)
	`); err != nil {
		return fmt.Errorf("seed meta: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit init: %w", err)
	}

	return nil
}

func (s *SQLstorage[T]) SaveState(ctx context.Context, term uint64, votedForId string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	query := `
		INSERT OR REPLACE 
		INTO meta (id, current_term, voted_for) 
		VALUES (1, ?, ?);
	`
	if _, err := tx.ExecContext(ctx, query, term, votedForId); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *SQLstorage[T]) LoadState(ctx context.Context) (LoadStateResponse, error) {
	var term uint64
	var votedFor sql.NullString
	var res LoadStateResponse

	query := `
		SELECT current_term, voted_for FROM meta
		WHERE id = 1;
	`
	if err := s.db.QueryRowContext(ctx, query).Scan(&term, &votedFor); err != nil {
		if err == sql.ErrNoRows {
			return LoadStateResponse{CurrentTerm: 0}, nil
		}
		return LoadStateResponse{}, err
	}
	if votedFor.Valid {
		res.VotedFor = votedFor.String
	}
	res.CurrentTerm = term
	return res, nil
}

func (s *SQLstorage[T]) LoadLogs(ctx context.Context, start uint64) (LoadLogsResponse[T], error) {
	query := `
		SELECT idx, term, command FROM log
		WHERE idx >= ? ORDER BY idx ASC
	`
	rows, err := s.db.QueryContext(ctx, query, start)
	if err != nil {
		return nil, fmt.Errorf("reading logs: %w", err)
	}
	defer rows.Close()
	var logs LoadLogsResponse[T]
	for rows.Next() {
		var e log.LogEntry[T]
		if err := rows.Scan(&e.Index, &e.Term, &e.Command); err != nil {
			return nil, err
		}
		logs = append(logs, e)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return logs, nil
}

func (s *SQLstorage[T]) LoadLastLog(ctx context.Context) (log.LogEntry[T], error) {
	var id uint64
	var term uint64
	var command T

	query := `
		SELECT idx, term, command FROM log
		ORDER BY idx DESC LIMIT 1
	`
	if err := s.db.QueryRowContext(ctx, query).Scan(&id, &term, &command); err != nil {
		if err == sql.ErrNoRows {
			return log.LogEntry[T]{}, nil
		}
		return log.LogEntry[T]{}, err
	}
	return log.LogEntry[T]{Index: id, Term: term, Command: command}, nil
}

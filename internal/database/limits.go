package database

import (
	"context"
	"database/sql"
	stderrors "errors"

	"github.com/SyncYomi/SyncYomi/internal/domain"
	"github.com/SyncYomi/SyncYomi/pkg/errors"
)

type rowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func (db *DB) createKeyLimitTable() error {
	_, err := db.handler.Exec(`CREATE TABLE IF NOT EXISTS key_limit (user_api_key TEXT PRIMARY KEY, history_limit INTEGER, quota_bytes BIGINT)`)
	if err != nil {
		return errors.Wrap(err, "error creating key_limit table")
	}
	return nil
}

func keyLimits(ctx context.Context, q rowQuerier, apiKey string) (domain.KeyLimits, error) {
	var limits domain.KeyLimits
	err := q.QueryRowContext(ctx, `SELECT history_limit, quota_bytes FROM key_limit WHERE user_api_key = $1`, apiKey).
		Scan(&limits.HistoryLimit, &limits.QuotaBytes)
	if err != nil && !stderrors.Is(err, sql.ErrNoRows) {
		return limits, errors.Wrap(err, "error reading key limits")
	}
	return limits, nil
}

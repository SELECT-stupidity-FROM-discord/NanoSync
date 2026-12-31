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

func liveBytes(ctx context.Context, q rowQuerier, apiKey string) (int64, error) {
	var total int64
	err := q.QueryRowContext(ctx, `
		SELECT COALESCE((SELECT SUM(LENGTH(payload)) FROM sync_item WHERE user_api_key = $1), 0)
		     + COALESCE((SELECT LENGTH(data) + COALESCE(LENGTH(raw_data), 0) FROM sync_data WHERE user_api_key = $1), 0)`, apiKey).Scan(&total)
	if err != nil {
		return 0, errors.Wrap(err, "error measuring storage")
	}
	return total, nil
}

func trimHistory(ctx context.Context, tx *sql.Tx, apiKey string, quota int64) error {
	used, err := liveBytes(ctx, tx, apiKey)
	if err != nil {
		return err
	}

	rows, err := tx.QueryContext(ctx, `SELECT id, size FROM sync_data_history WHERE user_api_key = $1 ORDER BY id DESC`, apiKey)
	if err != nil {
		return errors.Wrap(err, "error listing sync history")
	}
	defer rows.Close()

	var cutoff int64
	for cutoff == 0 && rows.Next() {
		var id, size int64
		if err := rows.Scan(&id, &size); err != nil {
			return errors.Wrap(err, "error scanning row")
		}
		if used += size; used > quota {
			cutoff = id
		}
	}
	if err := rows.Err(); err != nil {
		return errors.Wrap(err, "error listing sync history")
	}
	if err := rows.Close(); err != nil {
		return errors.Wrap(err, "error listing sync history")
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM sync_data_history WHERE user_api_key = $1 AND id <= $2`, apiKey, cutoff); err != nil {
		return errors.Wrap(err, "error trimming sync history")
	}
	return nil
}

func (t *syncStoreTx) QuotaGuard(ctx context.Context) (func(context.Context) error, error) {
	allow := func(context.Context) error { return nil }
	limits, err := keyLimits(ctx, t.tx, t.apiKey)
	if err != nil || limits.QuotaBytes == nil {
		return allow, err
	}
	before, err := liveBytes(ctx, t.tx, t.apiKey)
	if err != nil {
		return allow, err
	}

	return func(ctx context.Context) error {
		after, err := liveBytes(ctx, t.tx, t.apiKey)
		if err != nil {
			return err
		}
		if after > *limits.QuotaBytes && after > before {
			return domain.ErrQuotaExceeded
		}
		return nil
	}, nil
}

func (r *APIRepo) GetLimits(ctx context.Context, key string) (domain.KeyLimits, error) {
	limits, err := keyLimits(ctx, r.db.handler, key)
	if err != nil {
		return limits, err
	}
	live, err := liveBytes(ctx, r.db.handler, key)
	if err != nil {
		return limits, err
	}
	err = r.db.handler.QueryRowContext(ctx, `SELECT COALESCE(SUM(size), 0) FROM sync_data_history WHERE user_api_key = $1`, key).Scan(&limits.UsedBytes)
	if err != nil {
		return limits, errors.Wrap(err, "error measuring sync history")
	}
	limits.UsedBytes += live
	return limits, nil
}

func (r *APIRepo) SetLimits(ctx context.Context, key string, limits domain.KeyLimits) error {
	_, err := r.db.handler.ExecContext(ctx, `
		INSERT INTO key_limit (user_api_key, history_limit, quota_bytes) VALUES ($1, $2, $3)
		ON CONFLICT (user_api_key) DO UPDATE SET history_limit = EXCLUDED.history_limit, quota_bytes = EXCLUDED.quota_bytes`,
		key, limits.HistoryLimit, limits.QuotaBytes)
	if err != nil {
		return errors.Wrap(err, "error saving key limits")
	}
	return nil
}

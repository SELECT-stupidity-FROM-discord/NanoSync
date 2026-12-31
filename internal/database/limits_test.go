package database

import (
	"context"
	"errors"
	"testing"

	"github.com/SyncYomi/SyncYomi/internal/domain"
	"github.com/SyncYomi/SyncYomi/internal/logger"
	"github.com/rs/zerolog"
)

func TestHistoryLimitPerKey(t *testing.T) {
	db := newTestDB(t)
	insertTestAPIKey(t, db, "a")
	insertTestAPIKey(t, db, "b")
	if _, err := db.handler.Exec(`INSERT INTO key_limit (user_api_key, history_limit) VALUES ('a', 1)`); err != nil {
		t.Fatal(err)
	}
	repo := SyncRepo{log: zerolog.Nop(), db: db, historyLimit: 3}

	for _, key := range []string{"a", "b"} {
		for range 5 {
			if _, err := repo.SetSyncData(context.Background(), key, []byte("data")); err != nil {
				t.Fatal(err)
			}
		}
	}

	if a, b := countRows(t, db, "sync_data_history", "a"), countRows(t, db, "sync_data_history", "b"); a != 1 || b != 3 {
		t.Errorf("history = %d and %d, want 1 and 3", a, b)
	}
}

func TestQuota(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(t)
	insertTestAPIKey(t, db, "a")
	if _, err := db.handler.Exec(`INSERT INTO key_limit (user_api_key, quota_bytes) VALUES ('a', 25)`); err != nil {
		t.Fatal(err)
	}
	store := NewSyncStore(logger.Mock(), db, 10)
	upload := func(size int) error {
		return store.Tx(ctx, "a", func(tx domain.SyncStoreTx) error {
			check, err := tx.QuotaGuard(ctx)
			if err != nil {
				return err
			}
			if err := tx.SetRawBlob(ctx, make([]byte, size), "etag", 0, true); err != nil {
				return err
			}
			return check(ctx)
		})
	}

	for range 4 {
		if err := upload(5); err != nil {
			t.Fatal(err)
		}
	}
	if n := countRows(t, db, "sync_data_history", "a"); n != 4 {
		t.Errorf("history = %d, want 4", n)
	}
	if err := upload(10); err != nil {
		t.Fatal(err)
	}
	if n := countRows(t, db, "sync_data_history", "a"); n != 2 {
		t.Errorf("history after trim = %d, want 2", n)
	}
	if err := upload(30); !errors.Is(err, domain.ErrQuotaExceeded) {
		t.Errorf("over quota upload = %v, want ErrQuotaExceeded", err)
	}
}

func TestSetAndGetLimits(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(t)
	insertTestAPIKey(t, db, "a")
	repo := NewAPIRepo(logger.Mock(), db)
	limit, quota := 4, int64(100)

	for range 2 {
		if err := repo.SetLimits(ctx, "a", domain.KeyLimits{HistoryLimit: &limit, QuotaBytes: &quota}); err != nil {
			t.Fatal(err)
		}
	}
	got, err := repo.GetLimits(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if got.HistoryLimit == nil || *got.HistoryLimit != 4 || got.QuotaBytes == nil || *got.QuotaBytes != 100 || got.UsedBytes != 0 {
		t.Errorf("limits = %+v", got)
	}
}

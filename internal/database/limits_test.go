package database

import (
	"context"
	"testing"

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

package budget

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestTrackers(t *testing.T) {
	mr := miniredis.RunT(t)
	ctx := context.Background()
	for name, tr := range map[string]Tracker{
		"memory": NewMemory(),
		"redis":  NewRedis(redis.NewClient(&redis.Options{Addr: mr.Addr()})),
	} {
		t.Run(name, func(t *testing.T) {
			tr.Add(ctx, "a", 1.25)
			tr.Add(ctx, "a", 0.75)
			tr.Add(ctx, "b", 9)
			if got, _ := tr.Spent(ctx, "a"); got != 2 {
				t.Fatalf("spent %v, want 2", got)
			}
			if got, _ := tr.Spent(ctx, "zzz"); got != 0 {
				t.Fatalf("unknown tenant spent %v", got)
			}
		})
	}
}

func TestMonthRollover(t *testing.T) {
	now := time.Date(2026, 11, 30, 23, 0, 0, 0, time.UTC)
	m := NewMemory()
	m.now = func() time.Time { return now }
	m.Add(context.Background(), "a", 5)
	now = now.Add(2 * time.Hour) // December
	if got, _ := m.Spent(context.Background(), "a"); got != 0 {
		t.Fatalf("budget did not reset at month boundary: %v", got)
	}
}

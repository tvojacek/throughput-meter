package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// AttemptTimeout bounds one attempt of Retry: a hung call (paused DB host, blackholed
// path) fails and is retried with backoff instead of blocking the caller for good.
const AttemptTimeout = 10 * time.Second

// Retry calls f until it returns nil or a Permanent error, or ctx is done. Each call gets
// a context bounded by AttemptTimeout. Backoff doubles from min to max (defaults 100ms, 5s).
func Retry(ctx context.Context, minWait, maxWait time.Duration, f func(ctx context.Context) error) error {
	if minWait <= 0 {
		minWait = 100 * time.Millisecond
	}
	if maxWait < minWait {
		maxWait = max(5*time.Second, minWait)
	}
	wait := minWait
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		actx, cancel := context.WithTimeout(ctx, AttemptTimeout)
		err := f(actx)
		cancel()
		if err == nil || Permanent(err) {
			return err
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return errors.Join(err, ctx.Err())
		case <-t.C:
		}
		wait = min(2*wait, maxWait)
	}
}

// Permanent reports errors that a retry cannot fix: the statement itself is wrong
// (integrity constraint, syntax, privileges). Connection errors are not permanent.
func Permanent(err error) bool {
	var pg *pgconn.PgError
	if !errors.As(err, &pg) || len(pg.Code) < 2 {
		return false
	}
	switch pg.Code[:2] {
	case "22", "23", "42": // data exception, integrity constraint, syntax/access rule
		return true
	}
	return false
}

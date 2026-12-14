package store

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestPermanent(t *testing.T) {
	for err, want := range map[error]bool{
		errors.New("x"):                false,
		&pgconn.PgError{Code: "08006"}: false, // connection failure
		&pgconn.PgError{Code: "57P01"}: false, // admin shutdown
		&pgconn.PgError{Code: "23505"}: true,
		&pgconn.PgError{Code: "42501"}: true, // insufficient privilege
		context.Canceled:               false,
	} {
		if got := Permanent(err); got != want {
			t.Errorf("Permanent(%v) = %v", err, got)
		}
	}
}

func TestRetryStopsOnContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	calls := 0
	err := Retry(ctx, time.Millisecond, 5*time.Millisecond, func(context.Context) error { calls++; return errors.New("down") })
	if !errors.Is(err, context.DeadlineExceeded) || calls < 2 {
		t.Fatalf("err %v after %d calls", err, calls)
	}
}

// inet has no zone: a link-local peer address is stored without it.
func TestNullAddrDropsZone(t *testing.T) {
	a := netip.MustParseAddr("fe80::1%eth0")
	if got := nullAddr(a); got != "fe80::1" {
		t.Fatalf("got %v, want fe80::1", got)
	}
}

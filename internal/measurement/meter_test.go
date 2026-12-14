package measurement

import (
	"testing"
	"time"
)

func TestMeter(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	at := func(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }

	type chunk struct {
		ms    int
		bytes int
	}
	tests := []struct {
		name   string
		warmup time.Duration
		chunks []chunk
		want   Throughput
	}{
		{
			name:   "no warmup counts everything from start",
			chunks: []chunk{{100, 10}, {200, 10}, {1000, 10}},
			want:   Throughput{Bytes: 30, Elapsed: time.Second},
		},
		{
			name:   "warmup excludes bytes up to and including first chunk after warmup",
			warmup: 500 * time.Millisecond,
			chunks: []chunk{{100, 10}, {400, 10}, {600, 10}, {800, 10}, {1600, 10}},
			// mark at 600ms with 30 bytes, then 20 bytes until 1600ms
			want: Throughput{Bytes: 20, Elapsed: time.Second, WarmupBytes: 30, WarmupElapsed: 600 * time.Millisecond},
		},
		{
			name:   "transfer ended before warmup",
			warmup: time.Second,
			chunks: []chunk{{100, 10}, {900, 10}},
			// everything is warm-up
			want: Throughput{WarmupBytes: 20, WarmupElapsed: 900 * time.Millisecond},
		},
		{
			name:   "only the mark chunk after warmup",
			warmup: 500 * time.Millisecond,
			chunks: []chunk{{100, 10}, {600, 10}},
			want:   Throughput{WarmupBytes: 20, WarmupElapsed: 600 * time.Millisecond},
		},
		{
			name: "no data",
			want: Throughput{},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := newMeter(tc.warmup)
			m.begin(t0)
			for _, c := range tc.chunks {
				m.add(c.bytes, at(c.ms))
			}
			if got := m.result(); got != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

// The receiver-start path (Target upload) never counts the first chunk as measured:
// it arrived before the clock started.
func TestMeterBeginWithFirst(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	m := newMeter(0)
	m.beginWithFirst(64, t0)
	m.add(10, t0.Add(500*time.Millisecond))
	m.add(10, t0.Add(time.Second))
	want := Throughput{Bytes: 20, Elapsed: time.Second, WarmupBytes: 64}
	if got := m.result(); got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

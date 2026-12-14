package measurement

import (
	"bytes"
	"compress/gzip"
	"testing"
)

func TestNewRandomBuffer(t *testing.T) {
	tests := []struct {
		name    string
		size    int
		wantErr bool
	}{
		{"default 1MB", DefaultRandomBufferSize, false},
		{"small", 1024, false},
		{"one byte", 1, false},
		{"zero", 0, true},
		{"negative", -1, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p, err := NewRandomBuffer(tc.size)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for size %d", tc.size)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(p) != tc.size {
				t.Fatalf("len = %d, want %d", len(p), tc.size)
			}
		})
	}
}

func TestNewRandomBufferIsRandom(t *testing.T) {
	a, err := NewRandomBuffer(DefaultRandomBufferSize)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(a, make([]byte, len(a))) {
		t.Fatal("payload is all zeros")
	}
}

// Repeated payload (as streamed by download) must not be compressible by gzip (32 kB window).
func TestPayloadNotCompressible(t *testing.T) {
	p, err := NewRandomBuffer(DefaultRandomBufferSize)
	if err != nil {
		t.Fatal(err)
	}
	var stream bytes.Buffer
	for i := 0; i < 4; i++ {
		stream.Write(p)
	}
	var out bytes.Buffer
	zw := gzip.NewWriter(&out)
	if _, err := zw.Write(stream.Bytes()); err != nil {
		t.Fatal(err)
	}
	zw.Close()
	ratio := float64(out.Len()) / float64(stream.Len())
	if ratio < 0.99 {
		t.Fatalf("gzip ratio %.3f, payload is compressible", ratio)
	}
}

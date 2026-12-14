package measurement

import (
	"crypto/rand"
	"errors"
)

// DefaultRandomBufferSize is the default size of the shared random buffer (1 MiB).
// It is not the amount transferred: the buffer is repeated for the whole test duration.
// 1 MiB is far above gzip's 32 kB window, so repeating the buffer is not compressible.
const DefaultRandomBufferSize = 1 << 20

// NewRandomBuffer returns a buffer of the given size filled with random data.
// It is created once at startup and shared (read-only) by all tests, which send it
// repeatedly. crypto/rand is used because it is simple and 1 MiB once at startup costs ~ms.
func NewRandomBuffer(size int) ([]byte, error) {
	if size <= 0 {
		return nil, errors.New("random buffer size must be positive")
	}
	b := make([]byte, size)
	if _, err := rand.Read(b); err != nil {
		return nil, err
	}
	return b, nil
}

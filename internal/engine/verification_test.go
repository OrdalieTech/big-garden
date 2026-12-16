package engine

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
)

func TestWarmChecksumPacing(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "image")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := f.Truncate((2 << 20) + pageSize); err != nil {
		t.Fatal(err)
	}
	plain, err := fileImage(f, 7)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	paced, err := scanImage(t.Context(), f, 7, 32)
	if err != nil || paced != plain || time.Since(start) < 2*(time.Second/32) {
		t.Fatalf("paced %v, plain %v, elapsed %v, error %v", paced, plain, time.Since(start), err)
	}
	if _, err = f.WriteAt([]byte{1}, 2<<20); err != nil {
		t.Fatal(err)
	}
	changed, err := scanImage(t.Context(), f, 7, 256)
	if err != nil || changed.Checksum == plain.Checksum {
		t.Fatalf("late corruption missed: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if _, err = scanImage(ctx, f, 7, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("pacing did not stop on shutdown: %v", err)
	}
}

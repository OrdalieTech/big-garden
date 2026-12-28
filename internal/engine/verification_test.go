package engine

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"testing/synctest"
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
	canceled, stop := context.WithCancel(t.Context())
	stop()
	if _, err := scanImage(canceled, f, 7, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("unpaced verification ignored cancellation: %v", err)
	}
	plain, err := fileImage(f, 7)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	paced, err := scanImage(t.Context(), f, 7, &ChecksumPace{Interval: time.Second / 32})
	if err != nil || paced != plain || time.Since(start) < 2*(time.Second/32) {
		t.Fatalf("paced %v, plain %v, elapsed %v, error %v", paced, plain, time.Since(start), err)
	}
	if _, err = f.WriteAt([]byte{1}, 2<<20); err != nil {
		t.Fatal(err)
	}
	changed, err := scanImage(t.Context(), f, 7, &ChecksumPace{Interval: time.Second / 256})
	if err != nil || changed.Checksum == plain.Checksum {
		t.Fatalf("late corruption missed: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if _, err = scanImage(ctx, f, 7, &ChecksumPace{Interval: time.Second / 1}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("pacing did not stop on shutdown: %v", err)
	}
}

func TestVerificationQueueCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &ChecksumPace{Interval: time.Second}
		start := time.Now()
		if err := p.wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		next := make(chan error, 1)
		go func() { next <- p.wait(t.Context()) }()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		if err := p.wait(ctx); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != time.Millisecond {
			t.Fatalf("queued cancellation returned %v at %v", err, time.Since(start))
		}
		if err := <-next; err != nil || time.Since(start) != time.Second {
			t.Fatalf("earlier scan returned %v at %v", err, time.Since(start))
		}
		if err := p.wait(t.Context()); err != nil || time.Since(start) != 2*time.Second {
			t.Fatalf("next scan returned %v at %v", err, time.Since(start))
		}
	})
}

func TestSharedVerificationBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pace := &ChecksumPace{Interval: time.Second / 64}
		a := checksumReader{ctx: t.Context(), src: strings.NewReader("ab"), pace: pace}
		b := checksumReader{ctx: t.Context(), src: strings.NewReader("xy"), pace: pace}
		var buf [1]byte
		start := time.Now()
		for i, r := range []*checksumReader{&a, &b, &a, &b} {
			if _, err := r.Read(buf[:]); err != nil {
				t.Fatal(err)
			}
			if d := time.Since(start); d != time.Duration(i)*pace.Interval {
				t.Fatalf("shared scan read %d at %v", i, d)
			}
		}
	})
}

func BenchmarkWarmFileImage(b *testing.B) {
	f, err := os.CreateTemp(b.TempDir(), "image")
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	const size = 8 << 20
	if _, err := f.Write(make([]byte, size)); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(size)
	for b.Loop() {
		if _, err := fileImage(f, 7); err != nil {
			b.Fatal(err)
		}
	}
}

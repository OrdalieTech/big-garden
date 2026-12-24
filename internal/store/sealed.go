package store

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"strings"
	"sync"
	"time"
)

// Sealed encrypts the bodies of entity objects and blobs (keys holding
// "/objects/" or "/blobs/") under key, a 32-byte secret, and passes every
// other key through (heads, births, the namespace: DECISIONS D36). A sealed
// body is a header (magic, a random salt, the plaintext length) then the
// plaintext in Segment-byte segments, each sealed with AES-256-GCM under a
// key derived from key and the salt, its index as nonce and the header as
// additional data: a segment cannot move, the length cannot change, and an
// object can be copied as is. A range is read by fetching the segments that
// hold it. Integrity of what an object should contain stays the caller's
// (SHA-256 of refs and chunks); sealing adds confidentiality and refuses
// bytes that were not produced under key.
func Sealed(st Store, key []byte) (Store, error) {
	if len(key) != 32 {
		return nil, errors.New("store: a sealing key has 32 bytes")
	}
	return &sealed{Store: st, key: bytes.Clone(key), heads: map[string][]byte{}}, nil
}

// ErrSealBroken reports sealed bytes that fail authentication: corruption
// or forgery, never a transient fault.
var ErrSealBroken = errors.New("store: a sealed segment fails authentication")

// Segment is the plaintext size of a sealed segment, the blob chunk size.
const Segment = 1 << 20

const sealHeader = 4 + 16 + 8 // "BGS1", salt, plaintext length

type sealed struct {
	Store
	key   []byte
	mu    sync.Mutex
	heads map[string][]byte // headers of objects read, for ranges (bounded)
}

// Unwrap returns the underlying Store (e.g. for S3 physical Stats).
func (s *sealed) Unwrap() Store { return s.Store }

// Skew forwards storage clock-skew sampling from the underlying Store (D22).
func (s *sealed) Skew() time.Duration {
	if sk, ok := s.Store.(interface{ Skew() time.Duration }); ok {
		return sk.Skew()
	}
	return 0
}

func sealable(key string) bool {
	return strings.Contains(key, "/objects/") || strings.Contains(key, "/blobs/")
}

// SealedSize is the stored size of n bytes of plaintext.
func SealedSize(n int64) int64 { return sealHeader + n + 16*max(1, (n+Segment-1)/Segment) }

func parseHeader(hdr []byte) (int64, error) {
	if len(hdr) < sealHeader || string(hdr[:4]) != "BGS1" {
		return 0, errors.New("store: not a sealed object")
	}
	size := binary.BigEndian.Uint64(hdr[20:sealHeader])
	if size > math.MaxInt64/2 {
		return 0, errors.New("store: invalid sealed length")
	}
	return int64(size), nil
}

func (s *sealed) aead(hdr []byte) (cipher.AEAD, error) {
	k, err := hkdf.Key(sha256.New, s.key, hdr[4:20], "big-garden sealed object v1", 32)
	if err != nil {
		return nil, err
	}
	b, _ := aes.NewCipher(k)
	return cipher.NewGCM(b)
}

// sealer is a ReaderAt over the sealed form of n plaintext bytes of body,
// safe for concurrent use (parallel parts); it keeps the segments it sealed
// last, as callers read a segment in many small reads.
type sealer struct {
	body io.ReaderAt
	n    int64
	hdr  []byte
	gcm  cipher.AEAD
	mu   sync.Mutex
	segs map[int64][]byte
}

func (s *sealed) seal(body io.ReaderAt, n int64) (*sealer, error) {
	hdr := make([]byte, sealHeader)
	copy(hdr, "BGS1")
	rand.Read(hdr[4:20])
	binary.BigEndian.PutUint64(hdr[20:], uint64(n))
	gcm, err := s.aead(hdr)
	return &sealer{body: body, n: n, hdr: hdr, gcm: gcm, segs: map[int64][]byte{}}, err
}

func (z *sealer) segment(i int64) ([]byte, error) {
	z.mu.Lock()
	if seg, ok := z.segs[i]; ok {
		z.mu.Unlock()
		return seg, nil
	}
	z.mu.Unlock()
	plain := make([]byte, min(Segment, z.n-i*Segment))
	if len(plain) > 0 {
		if k, err := z.body.ReadAt(plain, i*Segment); k != len(plain) || (err != nil && err != io.EOF) {
			if err == nil || err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return nil, err
		}
	}
	seg := z.gcm.Seal(nil, nonce(i), plain, z.hdr)
	z.mu.Lock()
	if prev, ok := z.segs[i]; ok {
		z.mu.Unlock()
		return prev, nil
	}
	if len(z.segs) >= 8 {
		clear(z.segs)
	}
	z.segs[i] = seg
	z.mu.Unlock()
	return seg, nil
}

func nonce(i int64) []byte {
	b := make([]byte, 12)
	binary.BigEndian.PutUint64(b[4:], uint64(i))
	return b
}

func (z *sealer) ReadAt(p []byte, off int64) (int, error) {
	k := 0
	for k < len(p) && off < SealedSize(z.n) {
		var seg []byte
		pos := off
		if off < sealHeader {
			seg = z.hdr
		} else {
			i := (off - sealHeader) / (Segment + 16)
			var err error
			if seg, err = z.segment(i); err != nil {
				return k, err
			}
			pos = off - sealHeader - i*(Segment+16)
		}
		m := copy(p[k:], seg[pos:])
		k, off = k+m, off+int64(m)
	}
	if k < len(p) {
		return k, io.EOF
	}
	return k, nil
}

func (s *sealed) PutImmutable(ctx context.Context, key string, body []byte) error {
	if !sealable(key) {
		return s.Store.PutImmutable(ctx, key, body)
	}
	z, err := s.seal(bytes.NewReader(body), int64(len(body)))
	if err != nil {
		return err
	}
	b := make([]byte, SealedSize(z.n))
	z.ReadAt(b, 0)
	return s.Store.PutImmutable(ctx, key, b)
}

func (s *sealed) PutFile(ctx context.Context, key string, body io.ReaderAt, size int64, sum [32]byte) error {
	if !sealable(key) {
		return s.Store.PutFile(ctx, key, body, size, sum)
	}
	z, err := s.seal(body, size)
	if err != nil {
		return err
	}
	n := SealedSize(size)
	var outSum [32]byte
	// S3 multipart (> PartBytes) hashes each part individually and ignores the
	// whole-object digest, so skip a redundant full encryption pass there. With
	// GCSXML it checks that digest itself.
	if s3, isS3 := s.Store.(*S3); !isS3 || s3.GCSXML || n <= PartBytes {
		h := sha256.New() // the stored bytes' SHA-256, which the store may check
		if _, err := io.Copy(h, io.NewSectionReader(z, 0, n)); err != nil {
			return &Error{Outcome: Failed, Op: "put", Key: key, Err: err}
		}
		outSum = [32]byte(h.Sum(nil))
	}
	return s.Store.PutFile(ctx, key, z, n, outSum)
}

func (s *sealed) Get(ctx context.Context, key, ifNoneMatch string, max int64) (Object, error) {
	if !sealable(key) {
		return s.Store.Get(ctx, key, ifNoneMatch, max)
	}
	o, err := s.Store.Get(ctx, key, ifNoneMatch, SealedSize(max))
	if err != nil {
		return o, err
	}
	size, herr := parseHeader(o.Body)
	if herr != nil || size > max || int64(len(o.Body)) != SealedSize(size) {
		return Object{}, &Error{Outcome: Failed, Op: "get", Key: key, Err: ErrSealBroken}
	}
	r, done, err := s.open(o.Body, 0, size, bytes.NewReader(o.Body[sealHeader:]), nil, true)
	if err == nil {
		o.Body, err = io.ReadAll(r)
		r.Close()
		<-done
	}
	if err != nil {
		return Object{}, &Error{Outcome: Failed, Op: "get", Key: key, Err: err}
	}
	return o, nil
}

func (s *sealed) Open(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	if !sealable(key) {
		return s.Store.Open(ctx, key, off, n)
	}
	if off < 0 {
		return nil, &Error{Outcome: Failed, Op: "get", Key: key, Err: errors.New("store: negative offset")}
	}
	s.mu.Lock()
	hdr := s.heads[key]
	s.mu.Unlock()
	if hdr == nil {
		r, err := s.Store.Open(ctx, key, 0, sealHeader)
		if err != nil {
			return nil, err
		}
		hdr = make([]byte, sealHeader)
		_, err = io.ReadFull(r, hdr)
		r.Close()
		if err != nil {
			return nil, &Error{Outcome: Unknown, Op: "get", Key: key, Err: err}
		}
		if _, herr := parseHeader(hdr); herr != nil {
			return nil, &Error{Outcome: Failed, Op: "get", Key: key, Err: ErrSealBroken}
		}
		s.mu.Lock()
		if len(s.heads) >= 4096 {
			clear(s.heads)
		}
		s.heads[key] = hdr
		s.mu.Unlock()
	}
	size, herr := parseHeader(hdr)
	if herr != nil {
		return nil, &Error{Outcome: Failed, Op: "get", Key: key, Err: ErrSealBroken}
	}
	if size == 0 {
		// Authenticate the empty segment's 16-byte GCM tag even for 0-byte objects.
		actx, cancel := context.WithCancel(ctx)
		body, err := s.Store.Open(actx, key, sealHeader, 17)
		if err != nil {
			cancel()
			return nil, err
		}
		r, done, err := s.open(hdr, 0, 0, body, body, true)
		if err != nil {
			cancel()
			body.Close()
			return nil, &Error{Outcome: Failed, Op: "get", Key: key, Err: err}
		}
		return &opened{PipeReader: r, cancel: cancel, done: done}, nil
	}
	if off >= size || n <= 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	n = min(n, size-off)
	first, last := off/Segment, (off+n-1)/Segment
	from := sealHeader + first*(Segment+16)
	atEnd := (last+1)*Segment >= size
	want := SealedSize(min(size, (last+1)*Segment)) - from
	if atEnd {
		want++ // detect trailing bytes past SealedSize(size)
	}
	actx, cancel := context.WithCancel(ctx)
	body, err := s.Store.Open(actx, key, from, want)
	if err != nil {
		cancel()
		return nil, err
	}
	r, done, err := s.open(hdr, off, n, body, body, atEnd)
	if err != nil {
		cancel()
		body.Close()
		return nil, &Error{Outcome: Failed, Op: "get", Key: key, Err: err}
	}
	return &opened{PipeReader: r, cancel: cancel, done: done}, nil
}

type opened struct {
	*io.PipeReader
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
}

func (o *opened) Close() error {
	var err error
	o.once.Do(func() {
		o.cancel()
		err = o.PipeReader.Close() // unblocks the decrypting goroutine
		<-o.done                   // sole owner closes body before closing done
	})
	return err
}

// open returns a reader of at most n plaintext bytes from off, decrypting
// the segments body yields from the one holding off. If closer is non-nil,
// the decrypting goroutine owns closing it before closing done.
func (s *sealed) open(hdr []byte, off, n int64, body io.Reader, closer io.Closer, checkEOF bool) (*io.PipeReader, chan struct{}, error) {
	size, err := parseHeader(hdr)
	if err != nil {
		return nil, nil, ErrSealBroken
	}
	hdr = hdr[:sealHeader]
	gcm, err := s.aead(hdr)
	if err != nil {
		return nil, nil, err
	}
	if off < 0 || off > size {
		return nil, nil, errors.New("store: a sealed object shorter than the range")
	}
	seg, src := off/Segment, body
	pr, pw := io.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if closer != nil {
			defer closer.Close()
		}
		if size == 0 {
			var tag [16]byte
			if _, err := io.ReadFull(src, tag[:]); err != nil {
				pw.CloseWithError(ErrSealBroken)
				return
			}
			if _, err := gcm.Open(nil, nonce(0), tag[:], hdr); err != nil {
				pw.CloseWithError(ErrSealBroken)
				return
			}
			if checkEOF {
				var extra [1]byte
				if k, _ := src.Read(extra[:]); k > 0 {
					pw.CloseWithError(ErrSealBroken)
					return
				}
			}
			pw.Close()
			return
		}
		skip, left := off-seg*Segment, min(n, size-off)
		buf := make([]byte, min(Segment, size-seg*Segment)+16) // the first segment read is the largest
		for i := seg; left > 0; i++ {
			c := buf[:min(Segment, size-i*Segment)+16]
			if _, err := io.ReadFull(src, c); err != nil {
				pw.CloseWithError(err)
				return
			}
			plain, err := gcm.Open(c[:0], nonce(i), c, hdr)
			if err != nil {
				pw.CloseWithError(ErrSealBroken)
				return
			}
			plain = plain[skip:min(int64(len(plain)), skip+left)]
			nextLeft := left - int64(len(plain))
			if checkEOF && nextLeft == 0 {
				var extra [1]byte
				if k, _ := src.Read(extra[:]); k > 0 {
					pw.CloseWithError(ErrSealBroken)
					return
				}
			}
			if _, err := pw.Write(plain); err != nil {
				return
			}
			skip, left = 0, nextLeft
		}
		pw.Close()
	}()
	return pr, done, nil
}

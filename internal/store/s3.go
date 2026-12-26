package store

import (
	"bytes"
	"cmp"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// Retry budget of the idempotent calls (Get, PutImmutable, List, Delete).
// PutCAS never retries (D3).
const (
	maxAttempts = 4
	backoffBase = 50 * time.Millisecond
	backoffCap  = 2 * time.Second
	maxListKeys = 1000
)

// Indexes of Counts arrays, in Stats.Storage order.
const (
	opGet = iota
	opPut // PutImmutable and PutCAS
	opList
	opDelete
)

// Counts are physical request counters: one per SDK attempt, which is one
// HTTP request because every call is forced to a single SDK attempt.
// Failures are attempts that ended Unknown or Failed.
type Counts struct {
	Attempts, Failures, Uploaded, Downloaded [4]uint64 // GET, PUT (incl. CAS), LIST, DELETE
	CASAttempts, CASConflicts, AmbiguousPuts uint64
}

// S3 is the Store over a caller-supplied SDK client. The caller's client keeps
// its own transport, credentials and endpoint; S3 overrides only retries, and
// with GCSXML the checksum and signing options of each call.
type S3 struct {
	// GCSXML speaks the Google Cloud Storage XML API's dialect (D44): no
	// x-amz-checksum headers, Accept-Encoding left unsigned, and conditional
	// PUTs on x-goog-generation. Set it before the first call.
	GCSXML  bool
	client  *s3.Client
	bucket  string
	prefix  string        // "" or ending in "/"
	attempt time.Duration // deadline of each physical attempt, body read included
	n       [4]struct{ attempts, failures, up, down atomic.Uint64 }
	cas     [3]atomic.Uint64 // attempts, conflicts, ambiguous PUTs
	skew    atomic.Int64     // nanoseconds, see Skew
}

// NewS3 returns a Store on bucket under prefix (joined with "/"; "" for the
// bucket root). Every physical attempt is bounded by attemptTimeout.
func NewS3(client *s3.Client, bucket, prefix string, attemptTimeout time.Duration) *S3 {
	if prefix != "" {
		prefix += "/"
	}
	return &S3{client: client, bucket: bucket, prefix: prefix, attempt: attemptTimeout}
}

// Counts returns a copy of the physical request counters.
func (s *S3) Counts() Counts {
	var c Counts
	for i := range s.n {
		c.Attempts[i], c.Failures[i] = s.n[i].attempts.Load(), s.n[i].failures.Load()
		c.Uploaded[i], c.Downloaded[i] = s.n[i].up.Load(), s.n[i].down.Load()
	}
	c.CASAttempts, c.CASConflicts, c.AmbiguousPuts = s.cas[0].Load(), s.cas[1].Load(), s.cas[2].Load()
	return c
}

// once forces exactly one SDK attempt whatever the client's retry settings:
// an applied write whose reply is lost must not come back as a 412 (§8.1).
// It also samples the store's clock from the Date header of every reply.
func (s *S3) once(o *s3.Options) {
	o.Retryer, o.RetryMaxAttempts = aws.NopRetryer{}, 0
	o.APIOptions = append(o.APIOptions, func(st *middleware.Stack) error {
		return st.Deserialize.Add(middleware.DeserializeMiddlewareFunc("garden-date", func(ctx context.Context, in middleware.DeserializeInput,
			next middleware.DeserializeHandler) (middleware.DeserializeOutput, middleware.Metadata, error) {
			out, md, err := next.HandleDeserialize(ctx, in)
			if r, ok := out.RawResponse.(*smithyhttp.Response); ok {
				if t, perr := http.ParseTime(r.Header.Get("Date")); perr == nil {
					s.skew.Store(int64(time.Since(t)))
				}
			}
			return out, md, err
		}), middleware.Before)
	})
	if s.GCSXML {
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
		o.APIOptions = append(o.APIOptions, unsignAcceptEncoding)
	}
}

// unsignAcceptEncoding keeps Accept-Encoding, which the server rewrites in
// transit, out of the signature: removed before signing, set again after.
func unsignAcceptEncoding(st *middleware.Stack) error {
	header := func(id string, set func(http.Header)) middleware.FinalizeMiddleware {
		return middleware.FinalizeMiddlewareFunc(id, func(ctx context.Context, in middleware.FinalizeInput,
			next middleware.FinalizeHandler) (middleware.FinalizeOutput, middleware.Metadata, error) {
			if r, ok := in.Request.(*smithyhttp.Request); ok {
				set(r.Header)
			}
			return next.HandleFinalize(ctx, in)
		})
	}
	return errors.Join(
		st.Finalize.Insert(header("garden-unsign", func(h http.Header) { h.Del("Accept-Encoding") }), "Signing", middleware.Before),
		st.Finalize.Insert(header("garden-identity", func(h http.Header) { h.Set("Accept-Encoding", "identity") }), "Signing", middleware.After))
}

// ifGeneration makes a PUT conditional on the object's generation ("0": absent).
func ifGeneration(gen string) func(*s3.Options) {
	return func(o *s3.Options) {
		o.APIOptions = append(o.APIOptions, smithyhttp.SetHeaderValue("x-goog-if-generation-match", gen))
	}
}

// validGen reports whether g is the generation of an existing object: a
// decimal number, where 0 would mean "absent".
func validGen(g string) bool {
	return g != "" && g[0] != '0' && strings.Trim(g, "0123456789") == ""
}

// token is the opaque ETag of a reply: with GCSXML "<generation> <etag>", as
// a PUT is conditional on the first and a GET on the second. It is "" if the
// reply lacks a valid part.
func (s *S3) token(etag *string, h http.Header) string {
	if gen := h.Get("x-goog-generation"); s.GCSXML && validGen(gen) && aws.ToString(etag) != "" {
		return gen + " " + *etag
	} else if s.GCSXML {
		return ""
	}
	return aws.ToString(etag)
}

// replyHeader is the HTTP header of a successful reply.
func replyHeader(md middleware.Metadata) http.Header {
	if r, ok := awsmiddleware.GetRawResponse(md).(*smithyhttp.Response); ok {
		return r.Header
	}
	return nil
}

// Skew is the local clock minus the store's, from the latest reply with a
// Date header (second resolution; 0 before any).
func (s *S3) Skew() time.Duration { return time.Duration(s.skew.Load()) }

func (s *S3) Get(ctx context.Context, key, ifNoneMatch string, max int64) (Object, error) {
	var obj Object
	err := retry(ctx, func() (err error) { obj, err = s.get(ctx, key, ifNoneMatch, max); return err })
	return obj, err
}

func (s *S3) get(ctx context.Context, key, ifNoneMatch string, max int64) (Object, error) {
	ctx, cancel := context.WithTimeout(ctx, s.attempt)
	defer cancel()
	in := &s3.GetObjectInput{Bucket: &s.bucket, Key: aws.String(s.prefix + key), ChecksumMode: types.ChecksumModeEnabled}
	if s.GCSXML {
		in.ChecksumMode = ""
		_, ifNoneMatch, _ = strings.Cut(ifNoneMatch, " ")
	}
	if ifNoneMatch != "" {
		in.IfNoneMatch = &ifNoneMatch
	}
	out, err := s.client.GetObject(ctx, in, s.once)
	if err != nil {
		return Object{}, s.done(opGet, 0, 0, classify("get", key, err))
	}
	defer out.Body.Close()
	hdr := replyHeader(out.ResultMetadata)
	etag := s.token(out.ETag, hdr)
	if out.ContentLength == nil || etag == "" {
		return Object{}, s.done(opGet, 0, 0, failed("get", key, Failed, "response without Content-Length, ETag or generation"))
	}
	if *out.ContentLength > max {
		return Object{}, s.done(opGet, 0, 0, failed("get", key, Failed, fmt.Sprintf("object of %d bytes exceeds %d", *out.ContentLength, max)))
	}
	body, err := io.ReadAll(io.LimitReader(out.Body, max+1))
	switch {
	case err != nil: // truncated body, checksum mismatch, deadline
		return Object{}, s.done(opGet, 0, int64(len(body)), &Error{Outcome: Unknown, Op: "get", Key: key, Err: err})
	case int64(len(body)) != *out.ContentLength:
		return Object{}, s.done(opGet, 0, int64(len(body)), failed("get", key, Unknown, "body length differs from Content-Length"))
	case s.GCSXML && !crc32cMatches(hdr, body):
		return Object{}, s.done(opGet, 0, int64(len(body)), failed("get", key, Unknown, "body differs from x-goog-hash"))
	}
	return Object{Body: body, ETag: etag}, s.done(opGet, 0, int64(len(body)), nil)
}

// crc32cMatches checks body against the reply's x-goog-hash, if it has a
// crc32c: heads carry no digest of their own.
func crc32cMatches(h http.Header, body []byte) bool {
	for _, v := range strings.Split(strings.Join(h.Values("x-goog-hash"), ","), ",") {
		if sum, ok := strings.CutPrefix(strings.TrimSpace(v), "crc32c="); ok {
			crc := crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli))
			return sum == base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint32(nil, crc))
		}
	}
	return true
}

func (s *S3) PutImmutable(ctx context.Context, key string, body []byte) error {
	return retry(ctx, func() error { _, err := s.put(ctx, "put", key, body, ""); return err })
}

func (s *S3) PutCAS(ctx context.Context, key string, body []byte, ifMatch string) (string, error) {
	s.cas[0].Add(1)
	etag, err := s.put(ctx, "cas", key, body, ifMatch)
	if OutcomeOf(err) == PreconditionFailed {
		s.cas[1].Add(1)
	}
	return etag, err
}

// put makes one physical conditional PUT: If-Match ifMatch, or
// If-None-Match: * when ifMatch is "" (with GCSXML, on the generation).
func (s *S3) put(ctx context.Context, op, key string, body []byte, ifMatch string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, s.attempt)
	defer cancel()
	// The CRC lets the server reject a body altered in transit and lets Get
	// verify the stored bytes end to end.
	in := &s3.PutObjectInput{Bucket: &s.bucket, Key: aws.String(s.prefix + key), ChecksumAlgorithm: types.ChecksumAlgorithmCrc32,
		Body: bytes.NewReader(body), ContentLength: aws.Int64(int64(len(body)))}
	opts := []func(*s3.Options){s.once}
	switch gen, _, ok := strings.Cut(ifMatch, " "); {
	case s.GCSXML && ifMatch != "" && (!ok || !validGen(gen)): // never sent: it could not be conditional on that object
		return "", failed(op, key, Failed, "token without a generation")
	case s.GCSXML:
		sum := md5.Sum(body)
		in.ChecksumAlgorithm, in.ContentMD5 = "", b64(sum[:])
		opts = append(opts, ifGeneration(cmp.Or(gen, "0")))
	case ifMatch == "":
		in.IfNoneMatch = aws.String("*")
	default:
		in.IfMatch = &ifMatch
	}
	out, err := s.client.PutObject(ctx, in, opts...)
	etag := ""
	if err == nil {
		etag = s.token(out.ETag, replyHeader(out.ResultMetadata))
	}
	if err == nil && op == "cas" && etag == "" {
		// Applied, but the next CAS needs the token: let resolve read it.
		err = failed(op, key, Unknown, "success without ETag or generation")
	} else if err != nil {
		err = classify(op, key, err)
	}
	if OutcomeOf(err) == Unknown {
		s.cas[2].Add(1)
	}
	if err != nil {
		return "", s.done(opPut, int64(len(body)), 0, err)
	}
	return etag, s.done(opPut, int64(len(body)), 0, nil)
}

func (s *S3) List(ctx context.Context, prefix, after string, limit int) ([]Entry, bool, error) {
	if limit < 1 || limit > maxListKeys {
		return nil, false, failed("list", prefix, Failed, "limit outside 1..1000")
	}
	var page []Entry
	var more bool
	err := retry(ctx, func() (err error) { page, more, err = s.list(ctx, prefix, after, limit); return err })
	return page, more, err
}

func (s *S3) list(ctx context.Context, prefix, after string, limit int) ([]Entry, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, s.attempt)
	defer cancel()
	in := &s3.ListObjectsV2Input{Bucket: &s.bucket, Prefix: aws.String(s.prefix + prefix), MaxKeys: aws.Int32(int32(limit))}
	if after != "" {
		in.StartAfter = aws.String(s.prefix + after)
	}
	out, err := s.client.ListObjectsV2(ctx, in, s.once)
	if err != nil {
		return nil, false, s.done(opList, 0, 0, classify("list", prefix, err))
	}
	page := make([]Entry, 0, len(out.Contents))
	last := after
	for _, o := range out.Contents {
		k := aws.ToString(o.Key)
		if len(page) == limit || !strings.HasPrefix(k, s.prefix+prefix) || k[len(s.prefix):] <= last || o.Size == nil {
			return nil, false, s.done(opList, 0, 0, failed("list", prefix, Failed, "malformed listing"))
		}
		last = k[len(s.prefix):]
		page = append(page, Entry{Key: last, Size: *o.Size})
	}
	return page, aws.ToBool(out.IsTruncated), s.done(opList, 0, 0, nil)
}

func (s *S3) Delete(ctx context.Context, key string) error {
	return retry(ctx, func() error {
		ctx, cancel := context.WithTimeout(ctx, s.attempt)
		defer cancel()
		_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &s.bucket, Key: aws.String(s.prefix + key)}, s.once)
		if err = classify("delete", key, err); OutcomeOf(err) == NotFound {
			err = nil
		}
		return s.done(opDelete, 0, 0, err)
	})
}

// done counts one physical attempt and returns err.
func (s *S3) done(op int, up, down int64, err error) error {
	n := &s.n[op]
	n.attempts.Add(1)
	n.up.Add(uint64(up))
	n.down.Add(uint64(down))
	if o := OutcomeOf(err); o == Unknown || o == Failed {
		n.failures.Add(1)
	}
	return err
}

// retry runs f until it returns anything but Unknown, at most maxAttempts
// times, sleeping a full-jitter backoff in between and never past ctx.
func retry(ctx context.Context, f func() error) error {
	for i := 0; ; i++ {
		err := f()
		if OutcomeOf(err) != Unknown || i+1 == maxAttempts {
			return err
		}
		t := time.NewTimer(rand.N(min(backoffCap, backoffBase<<i)))
		select {
		case <-ctx.Done():
			t.Stop()
			return err
		case <-t.C:
		}
	}
}

// classify maps an SDK error to an *Error. Only an HTTP status proves
// anything: no response at all (transport error, deadline, cancellation
// after sending) is Unknown, as are 2xx with an unreadable reply, 408, 429
// and 5xx. 403 is Failed, never NotFound; a 404 is NotFound only with
// NoSuchKey, so a missing bucket is never an empty namespace.
func classify(op, key string, err error) error {
	if err == nil {
		return nil
	}
	var re interface{ HTTPStatusCode() int }
	if !errors.As(err, &re) || re.HTTPStatusCode() == 0 { // no response
		return &Error{Outcome: Unknown, Op: op, Key: key, Err: err}
	}
	code := ""
	if ae := (interface{ ErrorCode() string })(nil); errors.As(err, &ae) {
		code = ae.ErrorCode()
	}
	o := Failed
	switch st := re.HTTPStatusCode(); {
	case st == 304 && op == "get":
		o = NotModified
	case st == 404 && code == "NoSuchKey" && op == "cas":
		o = PreconditionFailed // If-Match on a missing key
	case st == 404 && code == "NoSuchKey" && (op == "get" || op == "delete"):
		o = NotFound
	case st == 412 && (op == "put" || op == "cas"), st == 409 && op == "cas":
		o = PreconditionFailed
	case st < 300, st == 408, st == 409, st == 429, st >= 500:
		o = Unknown
	}
	// Sanitized: status and code only, never the provider's message body.
	return &Error{Outcome: o, Op: op, Key: key, Err: fmt.Errorf("http %d %s", re.HTTPStatusCode(), code)}
}

func failed(op, key string, o Outcome, msg string) error {
	return &Error{Outcome: o, Op: op, Key: key, Err: errors.New(msg)}
}

// sizedDuration computes one attempt's timeout moving n bytes without int64 overflow.
func (s *S3) sizedDuration(n int64) time.Duration {
	if n <= 0 {
		return s.attempt
	}
	secs := n / minRate
	rem := n % minRate
	const maxSecs = (math.MaxInt64 / int64(time.Second)) - 1
	if secs >= maxSecs {
		return time.Duration(math.MaxInt64)
	}
	d := time.Duration(secs)*time.Second + time.Duration(rem)*time.Second/minRate
	if s.attempt > math.MaxInt64-d {
		return time.Duration(math.MaxInt64)
	}
	return s.attempt + d
}

// sized bounds one attempt moving n bytes: the attempt timeout plus n at
// minRate (PLAN §11.2: larger objects get bounded, size-based timeouts).
func (s *S3) sized(ctx context.Context, n int64) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, s.sizedDuration(n))
}

// minRate is the slowest transfer an attempt tolerates, in bytes per second.
const minRate = 256 << 10

// openChunkSize bounds each physical Range GET inside Open so multi-GiB objects
// stream in short-lived chunks and resume from the exact byte offset on drop.
var openChunkSize int64 = 64 << 20

// partSizeFor picks a multipart part size at least PartBytes that keeps the
// part count at or below 500 (well under S3 providers' 1,000-part limit for
// multi-GiB objects).
func partSizeFor(size int64) int64 {
	const maxParts = 500
	part := int64(PartBytes)
	if minPart := (size + maxParts - 1) / maxParts; minPart > part {
		part = (minPart + (1 << 20) - 1) &^ ((1 << 20) - 1)
	}
	return part
}

// partMD5s reads body once and returns the MD5 of each part, for the server
// to check what it receives, or an error unless the whole matches sum.
func partMD5s(ctx context.Context, key string, body io.ReaderAt, size, partSize int64, sum [32]byte) ([]*string, error) {
	var parts []*string
	whole := sha256.New()
	for off := int64(0); off == 0 || off < size; off += partSize {
		if err := ctx.Err(); err != nil {
			return nil, &Error{Outcome: Unknown, Op: "put", Key: key, Err: err}
		}
		part := md5.New()
		n := min(partSize, size-off)
		if _, err := io.CopyN(io.MultiWriter(whole, part), io.NewSectionReader(body, off, n), n); err != nil { // EOF if short
			return nil, &Error{Outcome: Failed, Op: "put", Key: key, Err: err}
		}
		parts = append(parts, b64(part.Sum(nil)))
	}
	if [32]byte(whole.Sum(nil)) != sum {
		return nil, failed("put", key, Failed, "body differs from its SHA-256")
	}
	return parts, nil
}

func (s *S3) PutFile(ctx context.Context, key string, body io.ReaderAt, size int64, sum [32]byte) error {
	k, partSize := aws.String(s.prefix+key), partSizeFor(size)
	var md5s []*string
	if s.GCSXML { // no SHA-256 for the server to check: check it here, before anything is sent
		var err error
		if md5s, err = partMD5s(ctx, key, body, size, partSize, sum); err != nil {
			return err
		}
	}
	if size <= PartBytes {
		return retry(ctx, func() error {
			ctx, cancel := s.sized(ctx, size)
			defer cancel()
			in, opts := &s3.PutObjectInput{Bucket: &s.bucket, Key: k, Body: io.NewSectionReader(body, 0, size),
				ContentLength: aws.Int64(size)}, []func(*s3.Options){s.once}
			if s.GCSXML {
				in.ContentMD5, opts = md5s[0], append(opts, ifGeneration("0"))
			} else {
				in.ChecksumSHA256, in.IfNoneMatch = b64(sum[:]), aws.String("*")
			}
			_, err := s.client.PutObject(ctx, in, opts...)
			return s.done(opPut, size, 0, classify("put", key, err))
		})
	}
	var up *s3.CreateMultipartUploadOutput
	if err := retry(ctx, func() (err error) {
		actx, cancel := context.WithTimeout(ctx, s.attempt)
		defer cancel()
		in := &s3.CreateMultipartUploadInput{Bucket: &s.bucket, Key: k}
		if !s.GCSXML {
			in.ChecksumAlgorithm = types.ChecksumAlgorithmSha256
		}
		up, err = s.client.CreateMultipartUpload(actx, in, s.once)
		return s.done(opPut, 0, 0, classify("put", key, err))
	}); err != nil {
		return err
	}
	complete := false
	defer func() {
		if !complete { // parts are billed until aborted
			actx, acancel := context.WithTimeout(context.WithoutCancel(ctx), s.attempt)
			defer acancel()
			s.client.AbortMultipartUpload(actx, &s3.AbortMultipartUploadInput{Bucket: &s.bucket, Key: k, UploadId: up.UploadId}, s.once)
		}
	}()
	parts := make([]types.CompletedPart, (size+partSize-1)/partSize)
	errs := make([]error, len(parts))
	var failed atomic.Bool
	sem, wg := make(chan struct{}, 4), sync.WaitGroup{}
dispatch:
	for i := range parts {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done(): // reported after wg.Wait
			break dispatch
		}
		if ctx.Err() != nil || failed.Load() {
			<-sem
			break
		}
		wg.Go(func() {
			defer func() { <-sem }()
			off := int64(i) * partSize
			part := io.NewSectionReader(body, off, min(partSize, size-off))
			in := &s3.UploadPartInput{Bucket: &s.bucket, Key: k, UploadId: up.UploadId,
				PartNumber: aws.Int32(int32(i + 1)), Body: part, ContentLength: aws.Int64(part.Size())}
			if s.GCSXML {
				in.ContentMD5 = md5s[i]
			} else {
				h := sha256.New()
				if _, errs[i] = io.Copy(h, part); errs[i] != nil {
					failed.Store(true)
					return
				}
				in.ChecksumSHA256 = b64(h.Sum(nil))
			}
			errs[i] = retry(ctx, func() error {
				ctx, cancel := s.sized(ctx, part.Size())
				defer cancel()
				part.Seek(0, io.SeekStart)
				out, err := s.client.UploadPart(ctx, in, s.once)
				if err == nil {
					parts[i] = types.CompletedPart{ETag: out.ETag, PartNumber: aws.Int32(int32(i + 1)), ChecksumSHA256: out.ChecksumSHA256}
				}
				return s.done(opPut, part.Size(), 0, classify("put", key, err))
			})
			if errs[i] != nil {
				failed.Store(true)
			}
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return &Error{Outcome: Unknown, Op: "put", Key: key, Err: err}
	}
	// Retry only the completion of this upload, never its parts. A
	// rejection such as NoSuchUpload after a lost reply cannot establish
	// whether an earlier attempt applied.
	in := &s3.CompleteMultipartUploadInput{Bucket: &s.bucket, Key: k, UploadId: up.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}}
	var unknown error
	err := retry(ctx, func() error {
		actx, cancel := context.WithTimeout(ctx, s.attempt)
		defer cancel()
		_, err := s.client.CompleteMultipartUpload(actx, in, s.once)
		err = s.done(opPut, 0, 0, classify("put", key, err))
		if OutcomeOf(err) == Unknown {
			unknown = err
		}
		return err
	})
	complete = err == nil
	if !complete && unknown != nil {
		return unknown
	}
	return err
}

func (s *S3) Copy(ctx context.Context, from, to string) error {
	return retry(ctx, func() error {
		actx, cancel := s.sized(ctx, PartBytes)
		defer cancel()
		src := strings.Split(s.bucket+"/"+s.prefix+from, "/")
		for i := range src {
			src[i] = url.PathEscape(src[i])
		}
		_, err := s.client.CopyObject(actx, &s3.CopyObjectInput{Bucket: &s.bucket, Key: aws.String(s.prefix + to),
			CopySource: aws.String(strings.Join(src, "/"))}, s.once)
		return s.done(opPut, 0, 0, classify("get", to, err)) // "get": a missing source is NotFound
	})
}

func b64(b []byte) *string { return aws.String(base64.StdEncoding.EncodeToString(b)) }

func (s *S3) Open(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	if n <= 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	rr := &rangeReader{s: s, ctx: ctx, key: key, off: off, rem: n, chunk: openChunkSize}
	if err := rr.openChunk(); err != nil {
		return nil, err
	}
	return rr, nil
}

// rangeReader streams [off, off+n) in bounded Range GET chunks, resuming from
// the exact byte offset on mid-stream drops or timeouts.
type rangeReader struct {
	s          *S3
	ctx        context.Context
	key        string
	off        int64
	rem        int64
	chunk      int64
	cur        io.ReadCloser
	curRem     int64
	cancel     context.CancelFunc
	midRetries int
	closed     bool
}

func (r *rangeReader) closeChunk() {
	if r.cur != nil {
		_ = r.cur.Close()
		r.cur = nil
	}
	if r.cancel != nil {
		r.cancel()
		r.cancel = nil
	}
	r.curRem = 0
}

func (r *rangeReader) openChunk() error {
	r.closeChunk()
	want := min(r.rem, r.chunk)
	if want <= 0 {
		return nil
	}
	var out *s3.GetObjectOutput
	var cancel context.CancelFunc
	err := retry(r.ctx, func() (err error) {
		var actx context.Context
		actx, cancel = r.s.sized(r.ctx, want) // body is read after GetObject returns; closeChunk cancels it
		out, err = r.s.client.GetObject(actx, &s3.GetObjectInput{
			Bucket: &r.s.bucket, Key: aws.String(r.s.prefix + r.key),
			Range: aws.String(fmt.Sprintf("bytes=%d-%d", r.off, r.off+want-1)),
		}, r.s.once)
		if err != nil {
			cancel()
			return r.s.done(opGet, 0, 0, classify("get", r.key, err))
		}
		got := want
		if out.ContentLength != nil && *out.ContentLength < got {
			got = *out.ContentLength
		}
		return r.s.done(opGet, 0, got, nil)
	})
	if err != nil {
		return err
	}
	r.cur, r.cancel, r.curRem = out.Body, cancel, want
	if out.ContentLength != nil && *out.ContentLength < want {
		// Object is genuinely shorter than requested range; clamp remaining bytes.
		r.curRem = *out.ContentLength
		r.rem = *out.ContentLength
	}
	return nil
}

func (r *rangeReader) Read(p []byte) (int, error) {
	for {
		if r.closed {
			return 0, io.ErrClosedPipe
		}
		if r.rem <= 0 {
			r.closeChunk()
			return 0, io.EOF
		}
		if r.cur == nil || r.curRem <= 0 {
			if err := r.openChunk(); err != nil {
				return 0, err
			}
			if r.curRem <= 0 {
				r.closeChunk()
				return 0, io.EOF
			}
		}
		buf := p
		if int64(len(buf)) > r.curRem {
			buf = buf[:r.curRem]
		}
		k, err := r.cur.Read(buf)
		if k > 0 {
			r.off += int64(k)
			r.rem -= int64(k)
			r.curRem -= int64(k)
			r.midRetries = 0
			if r.curRem == 0 {
				r.closeChunk()
			}
			return k, nil
		}
		if err == nil {
			continue
		}
		if err == io.EOF && r.curRem == 0 {
			r.closeChunk()
			if r.rem == 0 {
				return 0, io.EOF
			}
			continue
		}
		// Mid-stream drop or premature EOF with bytes still remaining: resume from exact r.off.
		r.closeChunk()
		if r.ctx.Err() != nil || r.midRetries >= maxAttempts {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return 0, &Error{Outcome: Unknown, Op: "get", Key: r.key, Err: err}
		}
		t := time.NewTimer(rand.N(min(backoffCap, backoffBase<<r.midRetries)))
		r.midRetries++
		select {
		case <-r.ctx.Done():
			t.Stop()
			return 0, &Error{Outcome: Unknown, Op: "get", Key: r.key, Err: r.ctx.Err()}
		case <-t.C:
		}
		if oerr := r.openChunk(); oerr != nil {
			return 0, oerr
		}
	}
}

func (r *rangeReader) Close() error {
	r.closed = true
	r.closeChunk()
	return nil
}

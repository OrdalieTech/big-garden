package store_test

import (
	"bytes"
	"cmp"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/xml"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/OrdalieTech/big-garden/internal/store"
	"github.com/OrdalieTech/big-garden/internal/storetest"
)

// gcs is a strict front-end of the Google Cloud Storage XML API: it refuses
// what that API refuses (S3 checksum headers and trailers, S3 conditions on a
// PUT, Accept-Encoding in the signature), and versions objects by generation.
// An ETag is the body's MD5, so equal bodies share one across generations.
type gcs struct {
	mu      sync.Mutex
	gen     int
	objects map[string]gcsObject
	parts   map[string][]byte
	uploads int
	aborted int
	refused []string
	joined  bool   // one x-goog-hash header, comma-separated, md5 first
	badGen  string // the generation every reply claims, if set
}

type gcsObject struct {
	body []byte
	gen  int
}

func (o gcsObject) etag() string { return fmt.Sprintf("\"%x\"", md5.Sum(o.body)) }

func (g *gcs) put(w http.ResponseWriter, key string, body []byte) {
	g.gen++
	o := gcsObject{body, 1700000000000000 + g.gen}
	g.objects[key] = o
	w.Header().Set("ETag", o.etag())
	w.Header().Set("x-goog-generation", cmp.Or(g.badGen, strconv.Itoa(o.gen)))
}

func (g *gcs) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	body, _ := io.ReadAll(r.Body)
	key, q, cond := r.URL.Path, r.URL.Query(), r.Header.Get("x-goog-if-generation-match")
	fail := func(status int, code string) {
		if status == 400 || status == 403 {
			g.refused = append(g.refused, r.Method+" "+key+" "+code)
		}
		w.WriteHeader(status)
		fmt.Fprintf(w, "<Error><Code>%s</Code></Error>", code)
	}
	_, signed, _ := strings.Cut(r.Header.Get("Authorization"), "SignedHeaders=")
	signed, _, _ = strings.Cut(signed, ",")
	switch names := strings.Split(signed, ";"); {
	case signed == "" || strings.Contains(signed, "accept-encoding"),
		cond != "" && !strings.Contains(strings.Join(names, ";"), "x-goog-if-generation-match"):
		fail(403, "SignatureDoesNotMatch")
		return
	}
	for h := range r.Header {
		if h = strings.ToLower(h); strings.HasPrefix(h, "x-amz-checksum") || strings.HasPrefix(h, "x-amz-sdk-checksum") || h == "x-amz-trailer" {
			fail(400, "InvalidArgument")
			return
		}
	}
	if r.Header.Get("Content-Encoding") != "" || r.Header.Get("Accept-Encoding") != "identity" ||
		r.Method != http.MethodGet && (r.Header.Get("If-Match") != "" || r.Header.Get("If-None-Match") != "") {
		fail(400, "InvalidArgument")
		return
	}
	cur, exists := g.objects[key]
	sum := md5.Sum(body)
	src, copying := r.Header["X-Amz-Copy-Source"]
	if r.Method == http.MethodPut && !copying && r.Header.Get("Content-MD5") != base64.StdEncoding.EncodeToString(sum[:]) {
		fail(400, "BadDigest") // or none: every adapter upload must carry one
		return
	}
	switch upload := q.Get("uploadId"); {
	case q.Has("list-type"):
		g.list(w, key, q)
	case copying:
		from, _ := url.PathUnescape(src[0])
		if o, ok := g.objects["/"+strings.TrimPrefix(from, "/")]; !ok {
			fail(404, "NoSuchKey")
		} else {
			g.put(w, key, o.body)
			fmt.Fprintf(w, "<CopyObjectResult><ETag>%s</ETag></CopyObjectResult>", o.etag())
		}
	case r.Method == http.MethodDelete && upload != "":
		g.aborted++
		w.WriteHeader(204)
	case (upload != "" || q.Has("uploads")) && cond != "":
		fail(400, "NotImplemented") // no preconditions on multipart uploads
	case r.Method == http.MethodPost && q.Has("uploads"):
		g.uploads++
		fmt.Fprintf(w, "<InitiateMultipartUploadResult><UploadId>u%d</UploadId></InitiateMultipartUploadResult>", g.uploads)
	case r.Method == http.MethodPut && upload != "":
		g.parts[upload+"/"+q.Get("partNumber")] = body
		w.Header().Set("ETag", gcsObject{body: body}.etag())
	case r.Method == http.MethodPost && upload != "":
		if strings.Contains(string(body), "Checksum") {
			fail(400, "MalformedXML")
			return
		}
		var req struct {
			Part []struct {
				PartNumber int
				ETag       string
			}
		}
		xml.Unmarshal(body, &req)
		var whole []byte
		for _, p := range req.Part {
			b := g.parts[upload+"/"+strconv.Itoa(p.PartNumber)]
			if p.ETag != (gcsObject{body: b}).etag() {
				fail(400, "InvalidPart")
				return
			}
			whole = append(whole, b...)
		}
		g.put(w, key, whole)
		fmt.Fprint(w, "<CompleteMultipartUploadResult><ETag>x</ETag></CompleteMultipartUploadResult>")
	case r.Method == http.MethodPut:
		switch {
		case cond == "":
			fail(400, "InvalidArgument") // every adapter PUT must be conditional
		case cond != strconv.Itoa(cur.gen): // 0 when absent
			fail(412, "PreconditionFailed")
		default:
			g.put(w, key, body)
		}
	case !exists:
		fail(404, "NoSuchKey")
	case r.Method == http.MethodDelete:
		delete(g.objects, key)
		w.WriteHeader(204)
	case r.Header.Get("If-None-Match") == cur.etag():
		w.WriteHeader(304)
	default:
		w.Header().Set("ETag", cur.etag())
		w.Header().Set("x-goog-generation", cmp.Or(g.badGen, strconv.Itoa(cur.gen)))
		crc := crc32.Checksum(cur.body, crc32.MakeTable(crc32.Castagnoli))
		hashes := []string{"crc32c=" + base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint32(nil, crc)), "md5=ignored=="}
		if g.joined {
			hashes = []string{hashes[1] + ", " + hashes[0]}
		}
		w.Header()["X-Goog-Hash"] = hashes
		b, status := cur.body, 200
		var from, to int
		if k, _ := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &from, &to); k == 2 {
			b, status = b[min(from, len(b)):min(to+1, len(b))], 206
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(b)))
		w.WriteHeader(status)
		w.Write(b)
	}
}

func (g *gcs) list(w http.ResponseWriter, bucket string, q url.Values) {
	limit, _ := strconv.Atoi(q.Get("max-keys"))
	n, more, out := 0, false, ""
	for _, k := range slices.Sorted(maps.Keys(g.objects)) {
		name := strings.TrimPrefix(k, strings.TrimSuffix(bucket, "/")+"/")
		if !strings.HasPrefix(name, q.Get("prefix")) || name <= q.Get("start-after") {
			continue
		}
		if more = n == limit; more {
			break
		}
		n++
		out += fmt.Sprintf("<Contents><Key>%s</Key><Size>%d</Size></Contents>", name, len(g.objects[k].body))
	}
	fmt.Fprintf(w, "<ListBucketResult><IsTruncated>%t</IsTruncated>%s</ListBucketResult>", more, out)
}

func gcsRig(t *testing.T) (*rig, *gcs) {
	g := &gcs{objects: map[string]gcsObject{}, parts: map[string][]byte{}}
	srv := httptest.NewServer(g)
	t.Cleanup(srv.Close)
	p, err := storetest.NewProxy(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	ep := storetest.Endpoint{URL: srv.URL, Region: "auto", Bucket: "b", Prefix: "ns", AccessKey: "a", SecretKey: "s"}
	r := &rig{s: store.NewS3(ep.Client(p.HTTPClient()), ep.Bucket, ep.Prefix, attempt), proxy: p}
	r.s.GCSXML = true
	return r, g
}

// TestGCSXML (D44) runs the adapter against the strict front-end: conditional
// writes on generations, conditional reads on ETags, and no refused request.
func TestGCSXML(t *testing.T) {
	r, g := gcsRig(t)
	s, c := r.s, ctx(t)
	_, err := s.Get(c, "absent", "", 100)
	want(t, err, store.NotFound)
	want(t, s.Delete(c, "absent"), store.OK)
	want(t, s.PutImmutable(c, "obj", []byte("one")), store.OK)
	want(t, s.PutImmutable(c, "obj", []byte("one")), store.PreconditionFailed)

	e1, err := s.PutCAS(c, "head", []byte("v1"), "")
	want(t, err, store.OK)
	_, err = s.PutCAS(c, "head", []byte("v1"), "")
	want(t, err, store.PreconditionFailed)
	_, err = s.Get(c, "head", e1, 100)
	want(t, err, store.NotModified)
	e2, err := s.PutCAS(c, "head", []byte("v2"), e1)
	want(t, err, store.OK)
	_, err = s.PutCAS(c, "head", []byte("v3"), e1)
	want(t, err, store.PreconditionFailed) // stale generation
	_, err = s.PutCAS(c, "nohead", []byte("v"), e2)
	want(t, err, store.PreconditionFailed) // replace of a missing key
	o, err := s.Get(c, "head", e1, 100)
	want(t, err, store.OK)
	if string(o.Body) != "v2" || o.ETag != e2 {
		t.Fatalf("get %q %s, want v2 %s", o.Body, o.ETag, e2)
	}
	if n := s.Counts(); n.CASAttempts != 5 || n.CASConflicts != 3 || n.AmbiguousPuts != 0 {
		t.Fatalf("counters %+v", n)
	}

	// Equal bytes share an ETag, not a generation: the old token must not pass.
	e3, err := s.PutCAS(c, "head", []byte("v1"), e2)
	want(t, err, store.OK)
	if e3 == e1 {
		t.Fatal("two generations share a token")
	}
	_, err = s.PutCAS(c, "head", []byte("v4"), e1)
	want(t, err, store.PreconditionFailed)

	// A token without a generation is refused before it is sent: "0" would
	// mean create, and none no condition at all.
	sent := len(r.proxy.Journal())
	for _, bad := range []string{`"etag"`, ` "etag"`, `0 "etag"`, `00 "etag"`, `abc "etag"`, `1a2 "etag"`, `-1 "etag"`} {
		_, err = s.PutCAS(c, "head", []byte("v5"), bad)
		want(t, err, store.Failed)
	}
	if n := len(r.proxy.Journal()); n != sent {
		t.Fatalf("%d requests sent under a token without a generation", n-sent)
	}
	want(t, s.Delete(c, "head"), store.OK)
	_, err = s.Get(c, "head", "", 100)
	want(t, err, store.NotFound)

	for _, size := range []int{0, 5, store.PartBytes, 2*store.PartBytes + 3} {
		body, key := make([]byte, size), fmt.Sprintf("f%d", size)
		rand.Read(body)
		want(t, s.PutFile(c, key, bytes.NewReader(body), int64(size), sha256.Sum256(body)), store.OK)
		if size <= store.PartBytes {
			want(t, s.PutFile(c, key, bytes.NewReader(body), int64(size), sha256.Sum256(body)), store.PreconditionFailed)
		}
		rd, err := s.Open(c, key, int64(size/3), int64(size/2+1))
		want(t, err, store.OK)
		got, err := io.ReadAll(rd)
		rd.Close()
		if err != nil || !bytes.Equal(got, body[size/3:min(size, size/3+size/2+1)]) {
			t.Fatalf("%s: range read %d bytes, %v", key, len(got), err)
		}
	}
	if g.uploads != 1 || len(g.refused) != 0 {
		t.Fatalf("%d multipart uploads, refused requests %q", g.uploads, g.refused)
	}
}

// TestGCSXMLFaults: a lost reply is Unknown and may have applied; bytes
// altered either way are refused; missing keys classify as on S3.
func TestGCSXMLFaults(t *testing.T) {
	r, _ := gcsRig(t)
	s, c := r.s, ctx(t)
	fault := func(f storetest.Fault) { r.proxy.SetPlan(func(storetest.Request) storetest.Fault { return f }) }
	e1, err := s.PutCAS(c, "h", []byte("v1"), "")
	want(t, err, store.OK)
	fault(storetest.Fault{Drop: true})
	_, err = s.PutCAS(c, "h", []byte("v2"), e1)
	want(t, err, store.Unknown)
	if n := s.Counts(); n.AmbiguousPuts != 1 || n.Attempts[1] != 2 {
		t.Fatalf("a lost reply was retried or not counted: %+v", n)
	}
	want(t, s.PutImmutable(c, "i", []byte("x")), store.Unknown)
	fault(storetest.Fault{CorruptRequest: true})
	_, err = s.PutCAS(c, "new", []byte("body"), "")
	want(t, err, store.Failed)
	fault(storetest.Fault{Corrupt: true})
	_, err = s.Get(c, "h", "", 100)
	want(t, err, store.Unknown)
	fault(storetest.Fault{Status: 404, Code: "NoSuchKey"})
	_, err = s.PutCAS(c, "h", []byte("v3"), e1)
	want(t, err, store.PreconditionFailed)
	want(t, s.Delete(c, "h"), store.OK)
	fault(storetest.Fault{Status: 200}) // applied, but no token to go on with
	_, err = s.PutCAS(c, "h", []byte("v3"), e1)
	want(t, err, store.Unknown)
	r.proxy.SetPlan(nil)
	if o, err := s.Get(c, "h", "", 100); err != nil || string(o.Body) != "v2" {
		t.Fatalf("after the lost reply: %q %v", o.Body, err)
	}
	_, err = s.Get(c, "new", "", 100)
	want(t, err, store.NotFound)
}

// TestGCSXMLOffIsRefused: the front-end is strict enough to refuse the
// adapter without its compatibility mode.
func TestGCSXMLOffIsRefused(t *testing.T) {
	r, g := gcsRig(t)
	r.s.GCSXML = false
	_, err := r.s.PutCAS(ctx(t), "h", []byte("v1"), "")
	want(t, err, store.Failed)
	if len(g.refused) != 1 {
		t.Fatalf("refused %q", g.refused)
	}
}

// TestGCSXMLListCopy: the operations without a condition pass too.
func TestGCSXMLListCopy(t *testing.T) {
	r, g := gcsRig(t)
	s, c := r.s, ctx(t)
	for i := range 4 {
		want(t, s.PutImmutable(c, fmt.Sprintf("dir/%d", i), []byte("x")), store.OK)
	}
	page, more, err := s.List(c, "dir/", "dir/0", 2)
	if err != nil || !more || !slices.Equal(page, []store.Entry{{Key: "dir/1", Size: 1}, {Key: "dir/2", Size: 1}}) {
		t.Fatalf("list %v more=%v %v", page, more, err)
	}
	if page, more, err = s.List(c, "dir/", "dir/2", 2); err != nil || more || len(page) != 1 {
		t.Fatalf("last page %v more=%v %v", page, more, err)
	}
	want(t, s.Copy(c, "dir/1", "copy"), store.OK)
	if o, err := s.Get(c, "copy", "", 100); err != nil || string(o.Body) != "x" {
		t.Fatalf("copy: %q %v", o.Body, err)
	}
	want(t, s.Copy(c, "absent", "copy2"), store.NotFound)
	if len(g.refused) != 0 {
		t.Fatalf("refused requests %q", g.refused)
	}
}

// TestGCSXMLReplyHeaders: a joined x-goog-hash is still checked, and a reply
// whose generation is not one yields no token.
func TestGCSXMLReplyHeaders(t *testing.T) {
	r, g := gcsRig(t)
	s, c := r.s, ctx(t)
	set := func(joined bool, badGen string) {
		g.mu.Lock()
		g.joined, g.badGen = joined, badGen
		g.mu.Unlock()
	}
	e1, err := s.PutCAS(c, "h", []byte("v1"), "")
	want(t, err, store.OK)
	set(true, "")
	_, err = s.Get(c, "h", "", 100)
	want(t, err, store.OK)
	r.proxy.SetPlan(func(storetest.Request) storetest.Fault { return storetest.Fault{Corrupt: true} })
	_, err = s.Get(c, "h", "", 100)
	want(t, err, store.Unknown)
	r.proxy.SetPlan(nil)
	for _, bad := range []string{"0", "abc", "1 2"} {
		set(false, bad)
		_, err = s.Get(c, "h", "", 100)
		want(t, err, store.Failed)
		_, err = s.PutCAS(c, "new"+bad[:1], []byte("v"), "")
		want(t, err, store.Unknown) // applied: the caller reads the head again
	}
	set(false, "")
	_, err = s.PutCAS(c, "h", []byte("v2"), e1)
	want(t, err, store.OK)
}

// TestPutFileGCSXMLCorruption: neither a body that differs from its digest nor
// bytes altered on the way to the server are ever published.
func TestPutFileGCSXMLCorruption(t *testing.T) {
	for _, size := range []int{0, 5, store.PartBytes, 2*store.PartBytes + 3} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			r, g := gcsRig(t)
			s, c := r.s, ctx(t)
			body := make([]byte, size)
			rand.Read(body)
			sum := sha256.Sum256(body)
			bad := sum
			bad[0] ^= 1
			want(t, s.PutFile(c, "f", bytes.NewReader(body), int64(size), bad), store.Failed)
			want(t, s.PutFile(c, "f", bytes.NewReader(body), int64(size)+1, sum), store.Failed) // short body
			if n := len(r.proxy.Journal()); n != 0 {
				t.Fatalf("%d requests sent for a body that differs from its digest", n)
			}
			if size > 0 {
				r.proxy.SetPlan(func(q storetest.Request) storetest.Fault {
					return storetest.Fault{CorruptRequest: q.Method == http.MethodPut}
				})
				want(t, s.PutFile(c, "f", bytes.NewReader(body), int64(size), sum), store.Failed)
				r.proxy.SetPlan(nil)
				g.mu.Lock()
				if len(g.objects) != 0 || len(g.refused) == 0 || !strings.HasSuffix(g.refused[0], "BadDigest") || g.aborted != g.uploads {
					t.Fatalf("%d objects, refused %q, %d of %d uploads aborted", len(g.objects), g.refused, g.aborted, g.uploads)
				}
				g.mu.Unlock()
			}
			want(t, s.PutFile(c, "f", bytes.NewReader(body), int64(size), sum), store.OK)
		})
	}
}

// TestPutFileGCSXMLSealed: the sealed store hands PutFile the digest of the
// stored bytes, multipart included.
func TestPutFileGCSXMLSealed(t *testing.T) {
	r, _ := gcsRig(t)
	s, err := store.Sealed(r.s, bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	body := make([]byte, store.PartBytes+3)
	rand.Read(body)
	const key = "entities/x/objects/big"
	want(t, s.PutFile(ctx(t), key, bytes.NewReader(body), int64(len(body)), sha256.Sum256(body)), store.OK)
	if got, err := readRange(t, s, key, 0, int64(len(body))); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("%d bytes, %v", len(got), err)
	}
}

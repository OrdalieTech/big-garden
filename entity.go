package garden

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/OrdalieTech/big-garden/internal/engine"
	"github.com/OrdalieTech/big-garden/internal/head"
	"github.com/OrdalieTech/big-garden/internal/store"
)

// entity is the in-memory state of one key (DECISIONS D8): the cached head,
// its ETag, the connection and the unresolved candidate. pages caches the
// decoded page frames of each of h's snapshot, deltas and tail (the replay
// pages of PROTOCOL §6 step 7 and §9); it is derived from h and reset with it.
type entity struct {
	mu          gate
	rw          rwGate // separates concurrent ReadStale (rlock) from file/head swaps and mutations (Lock); always acquired inside mu
	key         string
	h           *head.Head
	etag        string
	db          *engine.DB
	unresolved  *candidate
	pages       []uint32
	snap        *snapJob    // an off-mutex snapshot in flight (D35), under mu
	mutating    bool        // under rw: local SQLite mutation in flight
	unverified  atomic.Bool // a warm hint without full checksum verification, also read by serveStale
	qmu         sync.Mutex
	queue       []*waiter    // Updates waiting on mu that a batch may take (PROTOCOL §6 Batches)
	used        time.Time    // last admission: cache policy only (ResidentEntities, IdleTimeout)
	usedUnix    atomic.Int64 // unix nanos of last ReadStale hit
	refreshing  atomic.Bool  // background ReadStale revalidation in flight
	behindSince atomic.Int64 // unix nanos when local image was first seen behind head (0 when current)
	retryAfter  atomic.Int64 // unix nanos before next background refresh after an error
	building    bool         // under Node.mu: between room and unreserve, counted as resident
	tried       time.Time    // end of the last settle attempt of unresolved by enter (D22 fail fast)
	validMono   atomic.Int64 // monotonic nanos from monoBase that last proved h current: a GET, 304 or CAS (D23)
	refs        int          // operations holding e, under Node.mu: e leaves Node.entities at 0
	waiting     atomic.Int64 // callers queued on mu (PendingPerEntity)
	readers     atomic.Int64 // the Reads among them: they do not stop a batch (D23)
	bytes       atomic.Int64 // db + wal size last seen (CacheBytes); 0 when not resident
	since       atomic.Int64 // unix nanos unresolved was set, 0 when nil (Stats.OldestUnresolved)
}

// gate is the entity mutex (D8); lock also gives up when ctx ends.
type gate chan struct{}

func (g gate) Lock()   { g <- struct{}{} }
func (g gate) Unlock() { <-g }

func (g gate) TryLock() bool {
	select {
	case g <- struct{}{}:
		return true
	default:
		return false
	}
}

func (g gate) lock(ctx context.Context) error {
	select {
	case g <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// rwGate is a writer-preferring read-write lock whose read acquisition
// respects ctx.Done() so ReadStale never blocks past its caller deadline.
type rwGate struct {
	mu      sync.Mutex
	readers int
	writer  bool
	wWait   int
	rCh     chan struct{}
	wCh     chan struct{}
}

func (g *rwGate) RLock() { _ = g.rlock(context.Background()) }

func (g *rwGate) rlock(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for {
		g.mu.Lock()
		if !g.writer && g.wWait == 0 {
			g.readers++
			g.mu.Unlock()
			return nil
		}
		if err := ctx.Err(); err != nil {
			g.mu.Unlock()
			return err
		}
		ch := g.rCh
		if ch == nil {
			ch = make(chan struct{})
			g.rCh = ch
		}
		g.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (g *rwGate) RUnlock() {
	g.mu.Lock()
	g.readers--
	if g.readers < 0 {
		g.mu.Unlock()
		panic("garden: RUnlock of unlocked rwGate")
	}
	if g.readers == 0 && g.wCh != nil {
		close(g.wCh)
		g.wCh = nil
	}
	g.mu.Unlock()
}

func (g *rwGate) Lock() {
	g.mu.Lock()
	g.wWait++
	for g.writer || g.readers > 0 {
		ch := g.wCh
		if ch == nil {
			ch = make(chan struct{})
			g.wCh = ch
		}
		g.mu.Unlock()
		<-ch
		g.mu.Lock()
	}
	g.wWait--
	g.writer = true
	g.mu.Unlock()
}

func (g *rwGate) Unlock() {
	g.mu.Lock()
	if !g.writer {
		g.mu.Unlock()
		panic("garden: Unlock of unlocked rwGate")
	}
	g.writer = false
	if g.wWait > 0 {
		if g.wCh != nil {
			close(g.wCh)
			g.wCh = nil
		}
	} else if g.rCh != nil {
		close(g.rCh)
		g.rCh = nil
	}
	g.mu.Unlock()
}

// candidate is one publication (PROTOCOL §2). pages goes with next.
type candidate struct {
	base     *head.Head
	baseETag string
	next     head.Head
	nonces   []head.ID
	object   *head.Ref
	op       *head.OpID
	more     []head.OpID // the later members of a batch (PROTOCOL §6 Batches)
	bound    head.Digest
	pages    []uint32
}

// discard closes and deletes the cache file and drops the cached head (D10).
func (e *entity) discard() {
	e.rw.Lock()
	defer e.rw.Unlock()
	e.discardLocked()
}

func (e *entity) discardLocked() {
	if e.db != nil {
		e.db.Discard()
	}
	e.clearLocked()
}

// clear drops the local image (closed) and the cached head.
func (e *entity) clear() {
	e.rw.Lock()
	defer e.rw.Unlock()
	e.clearLocked()
}

var monoBase = time.Now().Add(-time.Second)

func (e *entity) clearLocked() {
	e.clearLocalLocked()
	e.bytes.Store(0)
}

func (e *entity) clearLocalLocked() {
	e.db, e.h, e.etag, e.pages = nil, nil, "", nil
	e.unverified.Store(false)
	e.validMono.Store(0)
	e.behindSince.Store(0)
}

func (e *entity) setValid(t time.Time) {
	if t.IsZero() {
		e.validMono.Store(0)
	} else {
		e.validMono.Store(max(int64(1), int64(t.Sub(monoBase))))
	}
}

func (e *entity) validAge() (time.Duration, bool) {
	v := e.validMono.Load()
	if v == 0 || e.unverified.Load() {
		return 0, false
	}
	return max(time.Since(monoBase)-time.Duration(v), 0), true
}

func (e *entity) touch() { e.usedUnix.Store(time.Now().UnixNano()) }

func (e *entity) lastUsed() time.Time {
	if u := e.usedUnix.Load(); u > 0 {
		if t := time.Unix(0, u); t.After(e.used) {
			return t
		}
	}
	return e.used
}

// roReady reports whether e holds a settled, verified local image matching
// ref that concurrent ReadStale calls can query directly; caller holds rw.RLock.
func (e *entity) roReady(ref Ref) bool {
	return !e.mutating && e.unresolved == nil && e.db != nil && e.h != nil && !e.h.Deleted &&
		e.h.Incarnation == ref.Incarnation && e.db.Published() == imageOf(e.h)
}

// current reports whether a request issued after t0 proved e.h current and
// the local image is exactly e.h (D23): a strong read or a barrier invoked
// at t0 then needs no GET of its own.
func (e *entity) current(t0 time.Time) bool {
	v := e.validMono.Load()
	return v > 0 && v > int64(t0.Sub(monoBase)) && e.db != nil && e.db.Published() == imageOf(e.h)
}

// links are h's snapshot, deltas and tail, in order.
func links(h *head.Head) []head.Ref {
	refs := append([]head.Ref{h.Snapshot}, h.Deltas...)
	if h.Tail != nil {
		refs = append(refs, h.Tail.Ref())
	}
	return refs
}

// resolved clears the unresolved candidate and its since.
func (e *entity) resolved() {
	e.rw.Lock()
	e.unresolved = nil
	e.rw.Unlock()
	e.since.Store(0)
}

func imageOf(h *head.Head) engine.Image {
	return engine.Image{Sequence: h.Sequence, PageCount: h.PageCount, Checksum: h.DatabaseChecksum}
}

// decodeHead strictly decodes a head of key in this namespace; inc, if not
// zero, must be its incarnation.
func (n *Node) decodeHead(b []byte, key string, inc head.ID) (*head.Head, error) {
	h, err := head.Decode(b)
	if err != nil {
		return nil, newError(CodeCorrupt, "head.json: "+err.Error(), nil)
	}
	if h.Namespace != n.ns || h.Key != key {
		return nil, newError(CodeCorrupt, "head.json names another namespace or key", nil)
	}
	if inc != (head.ID{}) && h.Incarnation != inc {
		return nil, &Error{Code: CodeIncarnationMismatch, Route: routeOf(&h), Message: "the key has another incarnation"}
	}
	return &h, nil
}

func routeOf(h *head.Head) *Route {
	r := &Route{Ref: Ref{Key: h.Key, Incarnation: h.Incarnation}, Epoch: h.Epoch, Revision: h.Revision, Bytes: int64(h.PageCount) * head.PageSize}
	if h.Owner != nil {
		r.Owner = Owner{NodeID: h.Owner.Node, Session: h.Owner.Session}
	}
	return r
}

// missing returns not_found if no head was ever published (no head.json,
// and nothing but birth.json, D27), else state_missing.
func (n *Node) missing(ctx context.Context, key string) error {
	_, err := n.st.Get(ctx, head.BirthKey(key), "", head.MaxBirthBytes)
	switch store.OutcomeOf(err) {
	case store.OK:
		if err := n.untouched(ctx, key); err != nil {
			return err
		}
		return newError(CodeNotFound, "", nil)
	case store.NotFound:
		return newError(CodeNotFound, "", nil)
	}
	return storeError(err)
}

func (n *Node) mine(h *head.Head) bool { return h.Owner != nil && *h.Owner == n.self }

func notOwner(h *head.Head) error {
	return &Error{Code: CodeNotOwner, Route: routeOf(h), Message: "another session owns the entity"}
}

// commitContext is the node-owned publication context: the caller's
// cancellation does not cancel it (PROTOCOL §2 step 3).
func (n *Node) commitContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), n.cfg.Limits.CommitTimeout)
}

// cas sends c's proposal as one hedged head CAS (D3). unsure is false if
// every request of it definitely did not apply (§2 step 5).
func (n *Node) cas(ctx context.Context, e *entity, c *candidate) (tag string, unsure bool, err error) {
	body, err := c.next.Encode()
	if err != nil {
		return "", false, newError(CodeCorrupt, "candidate head: "+err.Error(), nil)
	}
	failpoint("cas.before")
	tag, errs, err := store.Hedge(ctx, n.cfg.Limits.StorageAttemptTimeout/2, func(ctx context.Context) (string, error) {
		return n.st.PutCAS(ctx, head.HeadKey(e.key), body, c.baseETag)
	})
	if err == nil {
		failpoint("cas.after")
	}
	return tag, slices.ContainsFunc(errs, func(err error) bool { return store.OutcomeOf(err) != store.Failed }), err
}

// publish runs PROTOCOL §2: one CAS, then resolve on anything but OK. A nil
// error means committed; rec is the stored receipt when resolution proved
// the commit through it.
func (n *Node) publish(e *entity, c *candidate) (rec *engine.Receipt, err error) {
	if err = errors.Join(head.Successor(c.base, &c.next), c.next.Validate()); err != nil {
		e.discard()
		return nil, newError(CodeCorrupt, "candidate head: "+err.Error(), nil)
	}
	ctx, cancel := n.commitContext()
	defer cancel()
	e.rw.Lock()
	e.unresolved = c
	e.rw.Unlock()
	c.nonces = []head.ID{c.next.Nonce}
	issued := time.Now()
	e.since.Store(issued.UnixNano())
	etag, unsure, err := n.cas(ctx, e, c)
	if err == nil {
		n.settle(e, c, &c.next, etag, issued)
		if c.base != nil && c.next.Epoch != c.base.Epoch && e.db != nil { // a new owner epoch: blobs of earlier ones may be dead
			e.db.SweepDue = true
		}
		return nil, nil
	}
	if !unsure { // definitely not committed (§2 step 5)
		e.discard()
		e.resolved()
		return nil, storeError(err)
	}
	refused := store.OutcomeOf(err) != store.Unknown // every request was answered 412 or Failed: none applied
	rec, err = n.resolve(ctx, e, c)
	var pe *Error
	switch {
	case e.unresolved == nil || !errors.As(err, &pe) || pe.Code == CodeStateMissing:
	case refused && len(c.nonces) == 1 && c.op == nil:
		// the only proposal was refused and carries no operation another
		// node may have committed: definitely not committed, the reread
		// alone failed (PLAN §8.2, PROTOCOL §2 step 5)
		e.discard()
		e.resolved()
		if pe.Code == CodeOutcomeUnknown {
			err = newError(CodeUnavailable, "head unreadable after a refused publication", pe)
		}
	case pe.Code != CodeOutcomeUnknown:
		// still possibly committed: nothing but outcome_unknown may describe it (§2 rule 5)
		err = &Error{Code: CodeOutcomeUnknown, Operation: opOf(c), Message: "publication outcome unknown: " + pe.Message, cause: pe}
	}
	return rec, err
}

// settle records a committed candidate (PROTOCOL §2, after committed): the
// local image is checkpointed if it is the candidate's, and discarded if it
// is not cur's. issued is when the request that returned cur was sent.
func (n *Node) settle(e *entity, c *candidate, cur *head.Head, etag string, issued time.Time) {
	e.rw.Lock()
	e.unresolved = nil
	e.since.Store(0)
	n.countCommit(c)
	if e.db != nil && slices.Contains(c.nonces, cur.Nonce) {
		e.pages = c.pages
		if e.db.Published() != imageOf(cur) && e.db.Checkpoint(imageOf(cur)) != nil {
			e.discardLocked()
		}
	}
	if e.db != nil && e.db.Published() != imageOf(cur) {
		e.discardLocked()
	}
	h := *cur              // a copy: cur may be &c.next, and c.base chains every earlier head
	e.h, e.etag = &h, etag // kept even without a local image: the next access activates or revalidates it
	e.setValid(issued)
	if e.db != nil {
		e.bytes.Store(e.db.Bytes())
	}
	e.rw.Unlock()
	if e.db != nil {
		n.writeSidecar(e)
		n.trimCache(e, min(n.cfg.Limits.EntityBytes, 1<<20))
	}
}

// resolve runs PROTOCOL §2 resolve(c) until ctx ends.
func (n *Node) resolve(ctx context.Context, e *entity, c *candidate) (*engine.Receipt, error) {
	limit := len(c.nonces) + 2 // D12: two re-proposals per call
	for i := 0; ; i++ {
		if i > 0 && pause(ctx, rand.N(10*time.Millisecond<<min(i, 7))) != nil { // full jitter, 10 ms doubling to 1 s
			return nil, &Error{Code: CodeOutcomeUnknown, Operation: opOf(c), Message: "publication outcome unknown", cause: ctx.Err()}
		}
		issued := time.Now()
		obj, err := n.st.Get(ctx, head.HeadKey(e.key), "", head.MaxHeadBytes)
		switch store.OutcomeOf(err) {
		case store.OK:
			cur, err := n.decodeHead(obj.Body, e.key, head.ID{})
			switch {
			case err != nil:
				return nil, err
			case slices.Contains(c.nonces, cur.Nonce):
				n.settle(e, c, cur, obj.ETag, issued)
				return nil, nil
			case c.base == nil || cur.Revision > c.base.Revision:
				return n.dead(ctx, e, c, cur, obj.ETag, issued)
			case cur.Nonce != c.base.Nonce:
				return nil, newError(CodeCorrupt, "head revision went backwards", nil)
			}
		case store.NotFound:
			if c.base != nil {
				return nil, newError(CodeStateMissing, "head.json disappeared during publication", nil)
			}
		default:
			continue
		}
		if len(c.nonces) < limit { // D12: re-propose with a fresh nonce under the same condition
			c.next.Nonce = head.NewID()
			c.nonces, issued = append(c.nonces, c.next.Nonce), time.Now()
			if etag, _, err := n.cas(ctx, e, c); err == nil {
				n.settle(e, c, &c.next, etag, issued)
				return nil, nil
			}
		}
	}
}

// dead settles a candidate whose every proposal can no longer apply
// (PROTOCOL §2 resolve step 3).
func (n *Node) dead(ctx context.Context, e *entity, c *candidate, cur *head.Head, etag string, issued time.Time) (*engine.Receipt, error) {
	committed := false
	var rec *engine.Receipt
	switch {
	case c.object != nil && slices.ContainsFunc(links(cur), func(r head.Ref) bool { return r.Key == c.object.Key }):
		committed = true
	case c.next.Deleted: // Delete: done iff the incarnation is gone, by this delete or another (D25)
		committed = cur.Deleted || cur.Incarnation != c.next.Incarnation
	case c.op != nil && cur.Deleted: // a tombstone holds no receipt (D25)
		if c.base == nil || cur.Revision != c.base.Revision+1 { // c may have committed, then been deleted
			e.discard()
			e.resolved()
			return nil, &Error{Code: CodeOutcomeUnknown, Operation: opOf(c), Message: "the entity was deleted during publication"}
		}
	case c.op != nil: // the tail is not an object: an inline mutation always lands here
		e.discard()
		if err := n.activate(ctx, e, cur, etag); err != nil {
			return nil, err // e.unresolved stays: a later operation resolves again
		}
		r, ok, err := e.db.Receipt(*c.op)
		m, merr := e.db.Meta()
		if err = errors.Join(err, merr); err != nil {
			e.discard()
			return nil, engineError(err)
		}
		if ok && r.InputHash != c.bound {
			e.resolved()
			return nil, &Error{Code: CodeIDConflict, Operation: opOf(c), Message: "operation ID used with another input"}
		}
		// Absent from another incarnation, c may have committed in a deleted
		// one, unless that incarnation began at the very revision c proposed.
		// A genesis of another incarnation at c's own revision lost a create race
		// with c (D27): no delete can have come between.
		deleted := cur.Incarnation != c.next.Incarnation && cur.Revision != c.next.Revision
		if !ok && (deleted || tsOf(opOf(c)) <= int64(m.FloorMs)) { // or a newer owner pruned our receipt
			e.discard()
			e.resolved()
			return nil, &Error{Code: CodeOutcomeUnknown, Operation: opOf(c), Message: "receipt floor passed or entity deleted during publication"}
		}
		committed, rec = ok, &r
	case c.object != nil: // maintenance: committed only if its object is referenced
	default: // takeover (owner set) or release (owner null)
		committed = n.mine(cur) == (c.next.Owner != nil)
	}
	if committed {
		n.settle(e, c, cur, etag, issued)
		return rec, nil
	}
	e.discard()
	e.resolved()
	switch {
	case cur.Deleted: // not committed, and the entity is gone (D25)
		return nil, n.deleted(e)
	case !n.mine(cur):
		return nil, notOwner(cur)
	}
	return nil, &Error{Code: CodeRouteChanged, Route: routeOf(cur), Message: "the head changed during publication"}
}

func opOf(c *candidate) MutationID {
	if c.op == nil {
		return MutationID{}
	}
	return MutationID(*c.op)
}

// activate restores exactly h into a new cache file (PROTOCOL §4), restarting
// with the current head if an object vanished or changed under it.
func (n *Node) activate(ctx context.Context, e *entity, h *head.Head, etag string) error {
	return n.activateMode(ctx, e, h, etag, true, false, time.Time{})
}

// A follower passes the start time of its head check. Other callers
// already validated ownership and only advance that time on a new head.
func (n *Node) activateMode(ctx context.Context, e *entity, h *head.Head, etag string, tryWarm, forRead bool, follow time.Time) error {
	oldBytes := e.bytes.Load()
	db, cur, curTag, issued, pages, err := n.restoreNew(ctx, e, h, etag, tryWarm, forRead)
	if err != nil {
		return err
	}
	e.rw.Lock()
	old := e.db
	e.db, e.h, e.etag, e.pages = db, cur, curTag, pages
	e.unverified.Store(false)
	if !follow.IsZero() {
		e.behindSince.Store(0)
		if issued.IsZero() {
			issued = follow
		}
		e.setValid(issued)
	} else if curTag != etag {
		e.setValid(issued)
	}
	e.rw.Unlock()
	n.retireActivation(e, old, oldBytes)
	n.writeSidecar(e)
	return nil
}

// e.mu is held and the swap has drained readers of old. Keep both
// images charged until discard finishes, then account for any residue.
func (n *Node) retireActivation(e *entity, old *engine.DB, oldBytes int64) {
	var err error
	if old != nil {
		err = old.Discard()
	}
	var size int64
	if e.db != nil {
		size = e.db.Bytes()
	}
	if err != nil {
		n.mu.Lock()
		defer n.mu.Unlock()
		n.chargeCleanup(err, oldBytes)
	}
	e.bytes.Store(size)
}

// restoreNew builds a verified *engine.DB for h (or a newer head if an object
// was collected meanwhile) in a fresh cache file, without holding e.rw so
// concurrent ReadStale calls on an existing image stay unblocked.
func (n *Node) restoreNew(ctx context.Context, e *entity, h *head.Head, etag string, tryWarm, forRead bool) (
	restored *engine.DB, _ *head.Head, _ string, _ time.Time, _ []uint32, _ error) {
	select {
	case n.recoveries <- struct{}{}:
		defer func() { <-n.recoveries }()
	case <-ctx.Done():
		return nil, nil, "", time.Time{}, nil, newError(CodeCapacity, "Recoveries activations in progress", ctx.Err())
	}
	need := n.activationBytes(h)
	// When replacing a resident image, first try to reserve room alongside e.db
	// (shedding other warm files or idle entities if needed) so ReadStale keeps
	// serving the previous sequence while the replacement downloads. Only discard
	// e.db ahead of download if two copies cannot fit within CacheBytes at all.
	reserved := false
	if e.db != nil {
		if n.fitFor(e, need, true) {
			reserved = true
		} else {
			e.rw.Lock()
			old := e.db
			e.clearLocalLocked()
			e.rw.Unlock()
			n.retireActivation(e, old, e.bytes.Load())
			tryWarm = true
		}
	}
	if !reserved {
		if err := n.cacheFor(ctx, e, need); err != nil {
			return nil, nil, "", time.Time{}, nil, err
		}
	}
	defer func() { n.unreserveFor(e, need, restored != nil) }()
	// Peers can publish a grow/shrink chain or replace the head during
	// restore. Charge only actual growth, before applying that link.
	grow := func(pages uint32) error {
		total := int64(pages)*head.PageSize + 1<<20
		if total <= need {
			return nil
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		if !n.reclaim(nil, total-need, false) {
			return newError(CodeCapacity, "insufficient cache for intermediate recovery image", nil)
		}
		n.reserved += total - need
		need = total
		return nil
	}
	if tryWarm {
		if db, pages, err := n.warmRestore(ctx, e, h, forRead, grow); db != nil || err != nil {
			return db, h, etag, time.Time{}, pages, err
		}
	}
	var issued time.Time
	for {
		path := filepath.Join(n.dir, head.NewID().String()+".db")
		db, pages, err := engine.RestoreStream(ctx, n.drv, path, n.maxPages(), h, grow, func(r head.Ref) (io.ReadCloser, error) {
			if h.Tail != nil && r == h.Tail.Ref() {
				return io.NopCloser(bytes.NewReader(h.Tail.Data)), nil
			}
			body, err := n.st.Open(ctx, r.Key, 0, int64(r.Bytes))
			if err != nil {
				return nil, err
			}
			return &countedStream{rc: body, key: r.Key, downloaded: &n.counters.activationBytes}, nil
		})
		if err != nil {
			if _, held := errors.AsType[*engine.Residue](err); held {
				n.mu.Lock()
				n.chargeCleanup(err, need)
				n.mu.Unlock()
				return nil, nil, "", time.Time{}, nil, engineError(err)
			}
			if capacity, ok := errors.AsType[*Error](err); ok && capacity.Code == CodeCapacity {
				return nil, nil, "", time.Time{}, nil, capacity
			}
		}
		if err != nil && miss(err) { // collection race, or a missing or corrupt object
			issued = time.Now()
			obj, gerr := n.st.Get(ctx, head.HeadKey(e.key), etag, head.MaxHeadBytes)
			switch store.OutcomeOf(gerr) {
			case store.OK:
				if h, gerr = n.decodeHead(obj.Body, e.key, h.Incarnation); gerr != nil {
					return nil, nil, "", time.Time{}, nil, gerr
				}
				if h.Deleted { // deleted meanwhile: its refs are the dead incarnation's (D25)
					return nil, nil, "", time.Time{}, nil, n.deleted(e)
				}
				etag = obj.ETag
				continue
			case store.NotModified:
				n.counters.activationFailures.Add(1)
				if errors.Is(err, engine.ErrCorrupt) {
					return nil, nil, "", time.Time{}, nil, newError(CodeCorrupt, "object differs from its reference", err)
				}
				return nil, nil, "", time.Time{}, nil, newError(CodeStateMissing, "an object of the head is missing", nil)
			case store.NotFound:
				return nil, nil, "", time.Time{}, nil, n.missing(ctx, e.key)
			}
			return nil, nil, "", time.Time{}, nil, storeError(gerr)
		}
		if err != nil {
			var se *store.Error
			if errors.As(err, &se) {
				return nil, nil, "", time.Time{}, nil, storeError(err)
			}
			n.counters.activationFailures.Add(1)
			return nil, nil, "", time.Time{}, nil, engineError(err)
		}
		n.counters.activations.Add(1)
		return db, h, etag, issued, pages, nil
	}
}

type countedStream struct {
	rc         io.ReadCloser
	key        string
	downloaded *atomic.Uint64
}

func (c *countedStream) Read(p []byte) (int, error) {
	n, err := c.rc.Read(p)
	if n > 0 {
		c.downloaded.Add(uint64(n))
	}
	switch {
	case err == nil || err == io.EOF:
		return n, err
	case errors.Is(err, store.ErrSealBroken):
		return n, engine.ErrCorrupt
	default:
		return n, &store.Error{Outcome: store.Unknown, Op: "get", Key: c.key, Err: err}
	}
}

func (c *countedStream) Close() error { return c.rc.Close() }

func (n *Node) fetchLink(ctx context.Context, r head.Ref, dst *spool, downloaded *atomic.Uint64) error {
	body, err := n.st.Open(ctx, r.Key, 0, int64(r.Bytes))
	if err != nil {
		return err
	}
	h := sha256.New()
	k, err := io.Copy(io.MultiWriter(dst, h), body)
	body.Close()
	downloaded.Add(uint64(k))
	if err != nil && !errors.Is(err, store.ErrSealBroken) {
		return &store.Error{Outcome: store.Unknown, Op: "get", Key: r.Key, Err: err}
	}
	if err != nil || uint64(k) != r.Bytes || [32]byte(h.Sum(nil)) != r.SHA256 {
		return engine.ErrCorrupt
	}
	return nil
}

var errNoSpoolRoom = errors.New("insufficient cache space for recovery spools")

// objects GETs the links refs of h, four at a time, each streamed into a
// spool (D34) and checked for its length and SHA-256. h's tail, if refs ends with it, is read from h.
// err is the first failure, a store error before NotFound or corruption;
// done removes the spools.
func (n *Node) objects(ctx context.Context, refs []head.Ref, h *head.Head, downloaded *atomic.Uint64, retry bool) (_ []io.ReaderAt, done func(), _ error) {
	tail := h.Tail != nil && len(refs) > 0 && refs[len(refs)-1] == h.Tail.Ref()
	if tail {
		refs = refs[:len(refs)-1]
	}
	// Reserve the disk-backed links through the last consumer, including
	// retries. Small links stay in memory and the inline tail is in h.
	var staged int64
	for _, r := range refs {
		if r.Bytes > spoolMemory {
			staged += int64(r.Bytes)
		}
	}
	if staged > 0 {
		n.mu.Lock()
		if !n.reclaim(nil, staged, false) {
			n.mu.Unlock()
			return nil, func() {}, errNoSpoolRoom
		}
		n.staging.Add(staged)
		n.mu.Unlock()
	}
	objs, errs, spools := make([]io.ReaderAt, len(refs), len(refs)+1), make([]error, len(refs)), make([]*spool, len(refs))
	done = func() {
		for _, s := range spools {
			s.Close()
		}
		n.staging.Add(-staged)
	}
	var wg sync.WaitGroup
	sem := make(chan struct{}, 4)
	for i, r := range refs {
		spools[i] = n.spool()
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			err := n.fetchLink(ctx, r, spools[i], downloaded)
			// A cold restore would fetch the whole snapshot and all
			// links. Retry just a failed GET, never a local spool error.
			if _, local := errors.AsType[*os.PathError](err); retry && !local && !miss(err) && store.OutcomeOf(err) == store.Unknown && pause(ctx, rand.N(50*time.Millisecond)) == nil {
				spools[i].Close()
				spools[i] = n.spool()
				err = n.fetchLink(ctx, r, spools[i], downloaded)
			}
			objs[i], errs[i] = spools[i].ReaderAt(), err
		})
	}
	wg.Wait()
	var err error
	for _, e := range errs {
		if e != nil && !miss(e) {
			return nil, done, e
		}
		err = cmp.Or(err, e)
	}
	if tail {
		objs = append(objs, bytes.NewReader(h.Tail.Data))
	}
	return objs, done, err
}

// replayPages returns nil if the warm hint lacks any of the requested links.
func (w *warmFile) replayPages(refs []head.Ref) []uint32 {
	pages := make([]uint32, len(refs))
	for i, r := range refs {
		p, known := w.Pages[r.SHA256]
		if !known {
			return nil
		}
		pages[i] = p
	}
	return pages
}

// warmRestore activates h from its warm file, if it has one (D21): an
// unchanged file only passes the checksum gate of a cold restore; one behind
// h gets the links after it, the first overlaid. A nil DB without an error
// means activate cold.
func (n *Node) warmRestore(ctx context.Context, e *entity, h *head.Head, forRead bool, grow func(uint32) error) (*engine.DB, []uint32, error) {
	path := filepath.Join(n.dir, head.NewID().String()+".db")
	if forRead && ctx.Err() != nil {
		return nil, nil, storeError(ctx.Err())
	}
	w, indexed := n.claimWarm(e.key, path)
	if !indexed {
		if ctx.Err() != nil {
			return nil, nil, nil
		}
		var ok bool
		if w, ok = n.claimLate(h, path, forRead); !ok {
			return nil, nil, nil
		}
	}
	refs := links(h)
	i := slices.IndexFunc(refs, func(r head.Ref) bool { return r.MaxSequence > w.Image.Sequence })
	if i < 0 {
		i = len(refs)
	}
	pages := w.replayPages(refs[:i])
	failpoint("warm.claim")
	if (pages != nil || forRead) && i > 0 && w.Image.Sequence <= h.Sequence {
		objs, done, err := n.objects(ctx, refs[i:], h, &n.counters.activationBytes, true)
		defer done()
		failpoint("warm.apply.mid")                            // the kill lands inside Restore's overlay
		if err != nil && err != errNoSpoolRoom && !miss(err) { // the store, not the file: keep it for the next attempt
			n.unclaimWarm(e.key, path, w)
			if _, local := errors.AsType[*os.PathError](err); local { // cold restore needs no spool
				return nil, nil, nil
			}
			return nil, nil, storeError(err)
		}
		if err == nil && len(objs) > 1 {
			var suffix engine.Suffix
			if suffix, err = engine.CheckObjects(refs[i:], objs); err == nil {
				if err = grow(suffix.Peak()); err != nil {
					n.unclaimWarm(e.key, path, w)
					return nil, nil, err
				}
			}
		}
		if err == nil {
			db, p, err := engine.Restore(ctx, n.drv, path, n.maxPages(), h, objs, &w.Image)
			if forRead && errors.Is(err, engine.ErrWarmInterrupted) {
				// Return only the untouched file. A peer can have parked
				// a replacement during the scan. Never overwrite it.
				hash := filepath.Base(head.EntityDir(e.key))
				n.wmu.Lock()
				if os.Link(path, filepath.Join(n.warmDir, hash)+".db") == nil && indexed {
					w.Head = nil // require a full restore gate, even for stale readers
					n.warmPut(hash, w)
				}
				n.wmu.Unlock()
				if cleanup := engine.DiscardCacheFiles(path); cleanup != nil {
					n.mu.Lock()
					n.chargeCleanup(cleanup, int64(h.PageCount)*head.PageSize)
					n.mu.Unlock()
				}
				return nil, nil, engineError(err)
			}
			if errors.Is(err, engine.ErrPinned) {
				n.unclaimWarm(e.key, path, w)
				return nil, nil, newError(CodeCapacity, "warm image pinned during catch-up", err)
			}
			if err == nil {
				n.counters.activations.Add(1)
				if i == len(refs) {
					n.counters.warmHits.Add(1)
				} else {
					n.counters.catchUps.Add(1)
				}
				if pages != nil {
					pages = append(pages, p...)
				}
				if indexed { // late claims never clean up a peer's shared paths
					n.claimWarm(e.key, "")
				}
				return db, pages, nil
			}
		}
	}
	os.Remove(path)
	if indexed {
		n.claimWarm(e.key, "")
	}
	return nil, nil, nil
}

// miss reports a missing or corrupt object, as opposed to a store failure.
func miss(err error) bool {
	return store.OutcomeOf(err) == store.NotFound || errors.Is(err, engine.ErrCorrupt)
}

// replay is the decoded page count of the deltas plus the tail.
func (e *entity) replay() uint64 {
	var r uint64
	for i, p := range e.pages {
		if i > 0 {
			r += uint64(p)
		}
	}
	return r
}

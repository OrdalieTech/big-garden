// Package garden stores durable SQLite entities in S3.
//
// Each entity is one SQLite database identified by a caller-chosen key. A
// mutation runs a caller callback in a local SQLite transaction, uploads the
// changed pages as an immutable LTX object, and publishes it by a conditional
// replacement of the entity's head object. That compare-and-swap is the
// commit: a successful return means the mutation is recoverable from S3
// alone, after every node and local cache is gone.
//
// Guarantees, per entity: acknowledged mutations are durable; mutations and
// strong reads are linearizable; only the current owner session can publish;
// no unpublished state is ever returned; a Request ID with the same hash
// commits at most once within the receipt retention window; missing or
// corrupt state fails closed and is never recreated empty.
//
// Not provided: cross-entity transactions, durable timers, exactly-once
// callback execution, or sandboxing of callbacks. Callbacks are trusted,
// synchronous and must not cause external effects; a callback may run again
// after an unacknowledged attempt.
//
// Read is linearizable (one head check per call or shared group); ReadStale
// serves concurrent reads directly from a node's resident image without
// waiting on S3 while the image is within maxAge, revalidating asynchronously
// and catching up in place from LTX deltas when the head advances. ReadSet
// joins up to ten such images in one read-only query. Either may serve an
// image kept from an earlier session before its first head check: its age is
// unknown then, and Result.Stale is the maximum Duration, never 0.
//
// # Extensions
//
// Pages are replicated, not SQL, so an extension whose state lives in the
// SQLite file needs nothing more. Callbacks may create virtual tables of the
// built-in fts5, fts5vocab, rtree, rtree_i32 and geopoly modules, and use the
// JSON and math functions. Config.Extend registers Go functions and virtual
// table modules on the Node's private driver; they may be called from
// statements but not from schema objects (index expressions, triggers,
// views, CHECK, generated columns), so activation never needs them. Native
// extensions (load_extension) are not available. Package vec adds vector
// search over float32 BLOBs:
//
//	cfg.Extend = vec.Register
//	// in an Update: CREATE TABLE docs(id INTEGER PRIMARY KEY, emb BLOB);
//	//               INSERT INTO docs VALUES (1, vec_f32('[0.1, 0.7, 0.2]'))
//	// in a Read:    SELECT id FROM docs ORDER BY vec_distance_cosine(emb, vec_f32(?)) LIMIT 10
//
// # Files
//
// An entity holds named files beside its tables (DECISIONS D33): PutBlob
// stores bytes on the owner, Tx.SetFile names them in the same mutation as
// the rows that use them, View.File finds them in a read, OpenBlob reads
// them on any Node, by range, each 1 MiB checked against the SHA-256 the
// image recorded. Up to 16 KiB a file is inline in the image; larger ones
// are immutable objects under the entity's prefix, collected once no name
// holds them and deleted with the entity:
//
//	b, err := node.PutBlob(ctx, ref, pdf)
//	// in an Update: INSERT INTO docs ... ; tx.SetFile("contract.pdf", &b)
//	// in a Read:    f, ok, err := v.File(ctx, "contract.pdf")
//	r, err := node.OpenBlob(ctx, ref, f) // io.ReadSeekCloser and io.ReaderAt
//
// Errors are *Error values with a stable Code. CodeOutcomeUnknown means the
// mutation may have committed: retry with the identical Request, never with
// a new ID.
//
// # Ownership
//
// Update and Migrate run only on the entity's owner session. A Node that
// does not own the entity, including an unowned one (after Release), gets
// CodeNotOwner with Error.Route set; Takeover(*Error.Route) claims it, then
// retry the identical Request. CodeRouteChanged means another session moved
// the entity first; its Error.Route is current. A Node takes over
// implicitly, on a mutation, from earlier sessions of its own NodeID (a
// restarted process), never from other NodeIDs. Close does not release
// ownership; Release does.
//
// Read, Lookup and Export run on any Node and never change the owner. They
// are strong (linearizable) with no read lease: the head is proven current
// by a request issued after the call began, and the local image must be
// exactly that head. Concurrent reads share one such GET, and reads queued
// behind a publication share its CAS. A Node that reads an entity it does
// not own keeps its file and catches up from it when the head moves (one
// copy per reading Node, within CacheBytes). Resolve costs one GET: keep the
// Ref of each key rather than resolving before every call.
//
//	for {
//		res, err := n.Update(ctx, ref, req, fn) // same req on every attempt
//		var e *garden.Error
//		if !errors.As(err, &e) || e.Code != garden.CodeNotOwner {
//			return res, err
//		}
//		if _, err := n.Takeover(ctx, *e.Route); err != nil &&
//			(!errors.As(err, &e) || e.Code != garden.CodeRouteChanged) {
//			return res, err
//		} // route_changed: retry, the next not_owner carries the new route
//	}
//
// A real loop bounds its attempts: two Nodes taking over from each other
// otherwise trade the entity indefinitely. Routing, which the caller owns
// (the library cannot forward a request), follows three rules: send an
// entity's mutations to its owner (Resolve, or the Route of an error);
// take over only on the Node that Preferred names for the key, or when
// membership says the owner is gone; back off before retrying a
// route_changed. A misrouted mutation costs a takeover and an activation
// (about 5x a routed one); reads need no routing.
//
// # Deletion
//
// Delete, on the owner, ends a Ref's incarnation: its head becomes a
// tombstone, and every object of the incarnation is deleted before Delete
// returns nil. Every operation on the Ref is then CodeNotFound, on every
// Node; Delete again only finishes the erasure, so retry it after any error.
// Create or Import on the key starts a new incarnation with nothing of the
// old one, and the old Ref gets CodeIncarnationMismatch. Receipts end with
// their incarnation: a Create retried after the Delete creates the key
// again, so a caller that may redeliver a Create uses a fresh key or checks
// first. The tombstone (at most 64 KiB) stays: keys are not reclaimed.
//
// # Callbacks
//
// A callback runs while the entity's gate is held: it must not call the
// Node, neither on its own entity (the call waits until its context ends,
// then fails with outcome_unknown or unavailable) nor on another one (two
// such callbacks deadlock the same way). Do cross-entity work after the
// callback returns.
package garden

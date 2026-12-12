// Package kit holds tools built on the public API of package garden only:
// nothing here is needed to use an entity, and the core needs nothing from
// it.
package kit

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"time"

	garden "github.com/OrdalieTech/big-garden"
)

// Backup writes every live entity of n's namespace to w, as a tar of one
// Export archive per entity named by the hex of its key. Each member is a
// validated state of its entity; the entities are not a single cut (there is
// no cross-entity atomicity). It runs on any Node. It returns the number of
// entities written; on error the output is not a backup.
func Backup(ctx context.Context, n *garden.Node, w io.Writer) (int, error) {
	tw := tar.NewWriter(w)
	count := 0
	b, err := os.CreateTemp("", "garden-backup-*") // one archive at a time: an entity's files may not fit in memory
	if err != nil {
		return count, err
	}
	defer os.Remove(b.Name())
	defer b.Close()
	for route, err := range n.Scan(ctx, "") {
		if err != nil {
			return count, err
		}
		if _, err := b.Seek(0, io.SeekStart); err != nil {
			return count, err
		}
		if err := b.Truncate(0); err != nil {
			return count, err
		}
		if _, err := n.Export(ctx, route.Ref, b); err != nil {
			var ge *garden.Error
			if errors.As(err, &ge) && ge.Code == garden.CodeNotFound { // deleted since the scan
				continue
			}
			return count, err
		}
		hdr := &tar.Header{Name: hex.EncodeToString([]byte(route.Ref.Key)) + ".tar", Typeflag: tar.TypeReg, Mode: 0o600,
			ModTime: time.Unix(0, 0), Format: tar.FormatPAX}
		if hdr.Size, err = b.Seek(0, io.SeekCurrent); err != nil {
			return count, err
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return count, err
		}
		if _, err := b.Seek(0, io.SeekStart); err != nil {
			return count, err
		}
		if _, err := io.Copy(tw, b); err != nil {
			return count, err
		}
		count++
	}
	return count, tw.Close()
}

// Restore imports every archive of a Backup into n, which should be a fresh
// namespace (another prefix: PLAN §10.3), under the same keys. A key that
// already exists there is skipped, so a Restore retried after a failure
// goes on where it stopped. It returns the number of entities imported.
func Restore(ctx context.Context, n *garden.Node, r io.Reader) (int, error) {
	cr := &countedReader{r: r}
	tr := tar.NewReader(cr)
	spool, err := os.CreateTemp("", "garden-restore-*")
	if err != nil {
		return 0, err
	}
	defer os.Remove(spool.Name())
	defer spool.Close()
	count := 0
	var afterLast int64
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			if cr.n < afterLast+1024 {
				return count, errors.New("kit: truncated backup archive (missing end-of-archive blocks)")
			}
			rest, rerr := io.ReadAll(io.LimitReader(r, 1<<20+1))
			if rerr != nil || len(rest) > 1<<20 || bytes.ContainsFunc(rest, func(c rune) bool { return c != 0 }) {
				return count, errors.New("kit: trailing data after backup archive")
			}
			return count, nil
		}
		if err != nil {
			return count, err
		}
		name, ok := strings.CutSuffix(hdr.Name, ".tar")
		key, err := hex.DecodeString(name)
		if !ok || err != nil {
			return count, errors.New("kit: not a Backup member: " + hdr.Name)
		}
		var ge *garden.Error
		if _, err := n.Resolve(ctx, string(key)); err == nil {
			if _, derr := io.Copy(io.Discard, tr); derr != nil {
				return count, derr
			}
			afterLast = (cr.n + 511) &^ 511
			continue // imported by an earlier attempt
		} else if !errors.As(err, &ge) || ge.Code != garden.CodeNotFound {
			return count, err
		}
		if _, err := spool.Seek(0, io.SeekStart); err != nil {
			return count, err
		}
		if err := spool.Truncate(0); err != nil {
			return count, err
		}
		h := sha256.New()
		if _, err := io.Copy(io.MultiWriter(spool, h), tr); err != nil {
			return count, err
		}
		afterLast = (cr.n + 511) &^ 511
		if _, err := spool.Seek(0, io.SeekStart); err != nil {
			return count, err
		}
		req := garden.Request{Hash: [32]byte(h.Sum(nil))}
		if req.Schema, err = archiveSchema(spool); err != nil {
			return count, err
		}
		if _, err := spool.Seek(0, io.SeekStart); err != nil {
			return count, err
		}
		if req.ID, err = garden.NewMutationID(time.Now()); err != nil {
			return count, err
		}
		if _, _, err = n.Import(ctx, string(key), req, spool); err != nil {
			return count, err
		}
		count++
	}
}

type countedReader struct {
	r io.Reader
	n int64
}

func (c *countedReader) Read(p []byte) (int, error) {
	k, err := c.r.Read(p)
	c.n += int64(k)
	return k, err
}

// archiveSchema reads the schema from an Export archive's manifest.json
// (PROTOCOL §11), which Import checks against the request.
func archiveSchema(r io.Reader) (uint32, error) {
	tr := tar.NewReader(r)
	hdr, err := tr.Next()
	if err != nil || hdr.Name != "manifest.json" {
		return 0, errors.New("kit: an Export archive starts with manifest.json")
	}
	var m struct{ Schema uint32 }
	return m.Schema, json.NewDecoder(tr).Decode(&m)
}

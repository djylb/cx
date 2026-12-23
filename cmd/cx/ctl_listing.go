package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// listingCallTimeout is how long a node may stay silent during a listing.
const listingCallTimeout = 30 * time.Second

// rowDigests lets a controller fetch only the rows that differ from its cached
// listing. A busy node keeps thousands of finished jobs whose rows never change.
type rowDigests struct {
	CacheWarning any         `json:"cache_warning,omitempty"`
	Jobs         [][2]string `json:"jobs"` // job ID and row digest, in listing order
}

// rowDigest identifies a row's content. The decode round trip gives the node's
// typed values and the controller's decoded ones the same encoding. The cache
// warning belongs to the host and is sent once.
func rowDigest(row fields) (string, error) {
	b, err := json.Marshal(row)
	if err != nil {
		return "", err
	}
	var plain fields
	if err = decodeRows(b, &plain); err != nil {
		return "", err
	}
	delete(plain, "cache_warning")
	if b, err = json.Marshal(plain); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(b))[:12], nil
}

func newRowDigests(rows []fields) (rowDigests, error) {
	d := rowDigests{Jobs: make([][2]string, 0, len(rows))}
	for _, row := range rows {
		digest, err := rowDigest(row)
		if err != nil {
			return d, err
		}
		d.Jobs = append(d.Jobs, [2]string{listingJobID(row), digest})
		d.CacheWarning = row["cache_warning"]
	}
	return d, nil
}

// unknownNodeOperation reports that an older node parsed a newer operation as a
// direct job command.
func unknownNodeOperation(r reply, err error) bool {
	return err == nil && r.code == 1 && strings.Contains(r.diagnostic, `invalid job id`)
}

// listHostRows returns a host's full listing. Over SSH it transfers only the
// rows that changed since the cached listing, when most of them did not.
func listHostRows(ctx context.Context, h endpoint, host string) (reply, error) {
	full := func() (reply, error) { return h.call(ctx, listingCallTimeout, "rows", "", "") }
	if h.SSH == "" {
		return full()
	}
	cached, err := loadLSSnapshot(h, host)
	if err != nil || len(cached.Jobs) == 0 {
		return full()
	}
	r, err := h.call(ctx, listingCallTimeout, "row-digests")
	if unknownNodeOperation(r, err) {
		return full()
	}
	if err != nil || r.code != 0 {
		return r, err
	}
	var current rowDigests
	if decodeRows(r.data, &current) != nil {
		return full()
	}
	known := make(map[string]fields, len(cached.Jobs))
	for _, row := range cached.Jobs {
		digest, digestErr := rowDigest(row)
		if digestErr != nil {
			return full()
		}
		known[listingJobID(row)+" "+digest] = row
	}
	var changed []string
	for _, job := range current.Jobs {
		if known[job[0]+" "+job[1]] == nil {
			changed = append(changed, job[0])
		}
	}
	if len(changed) > len(current.Jobs)/2 {
		return full()
	}
	fetched := make(map[string]fields, len(changed))
	if len(changed) != 0 { // Without job IDs the node would list every job.
		r, err = h.call(ctx, listingCallTimeout, append([]string{"rows", "", ""}, changed...)...)
		if err != nil || r.code != 0 {
			return r, err
		}
		var rows []fields
		if err = decodeRows(r.data, &rows); err != nil {
			return r, err
		}
		for _, row := range rows {
			fetched[listingJobID(row)] = row
		}
	}
	rows := make([]fields, 0, len(current.Jobs))
	for _, job := range current.Jobs {
		row := known[job[0]+" "+job[1]]
		if row == nil {
			row = fetched[job[0]]
		}
		if row == nil {
			continue // The job was removed between the two calls.
		}
		delete(row, "cache_warning")
		if current.CacheWarning != nil {
			row["cache_warning"] = current.CacheWarning
		}
		rows = append(rows, row)
	}
	r.data, err = json.Marshal(rows)
	return r, err
}

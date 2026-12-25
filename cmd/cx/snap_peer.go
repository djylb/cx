package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"
)

type snapshotTransfer struct {
	Snapshot        SnapshotID        `json:"snapshot"`
	Target          string            `json:"target"`
	Source          string            `json:"source,omitempty"`
	CacheHit        bool              `json:"cache_hit"`
	ControllerBytes int64             `json:"controller_payload_bytes"`
	Attempts        []snapshotAttempt `json:"attempts"`
}

type snapshotAttempt struct {
	Source       string `json:"source"`
	Relay        string `json:"relay,omitempty"` // host that receives the upload and sends it on
	Status       string `json:"status"`
	PayloadBytes *int64 `json:"payload_bytes"` // nil when the peer receipt was lost
	Detail       string `json:"detail,omitempty"`
}

type snapshotState struct {
	Store string `json:"store"`
	Ready *bool  `json:"ready"`
}

// Bind the two independently configured routes to the same receiving store
// before sharing any objects. Concurrent initial probes read the winning ID.
func snapshotStoreID(store string) (string, error) {
	path := filepath.Join(store, ".peer-store-id")
	raw, err := readSharedFile(path)
	if os.IsNotExist(err) {
		id := snapSum([]byte(rand.Text()))
		writeErr := snapImmutable(path, []byte(id))
		raw, err = readSharedFile(path)
		if err != nil {
			return "", errors.Join(writeErr, err)
		}
	}
	if err != nil {
		return "", err
	}
	if !snapHex(string(raw), 64) {
		return "", errors.New("invalid snapshot store identity")
	}
	return string(raw), nil
}

func snapshotPeerNode(ctx context.Context, args []string) error {
	if len(args) < 2 || !snapHex(args[1], 64) {
		return errors.New("invalid snapshot ID")
	}
	store, err := snapStore()
	if err != nil {
		return err
	}
	id := args[1]
	switch {
	case args[0] == "snap-ready" && len(args) == 2:
		key, keyErr := snapshotStoreID(store)
		if keyErr != nil {
			return keyErr
		}
		ready, probeErr := snapshotAvailable(ctx, store, id)
		if probeErr != nil {
			return probeErr
		}
		return json.NewEncoder(os.Stdout).Encode(snapshotState{key, &ready})
	case args[0] == "snap-peer-publish" && len(args) == 4 && snapHex(args[3], 64):
		traffic := packetTraffic{}
		result := snapshotAttempt{PayloadBytes: &traffic.PayloadBytes}
		result.Status, err = publishPeerCopy(ctx, store, id, args[2], args[3], &traffic)
		if err != nil {
			result.Status, result.Detail = "failed", brief(err.Error())
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	default:
		return errors.New("invalid snapshot peer request")
	}
}

func publishPeerCopy(ctx context.Context, store, id, target, expectedStore string, traffic *packetTraffic) (string, error) {
	ready, err := snapshotAvailable(ctx, store, id)
	if err != nil || !ready {
		return "miss", err
	}
	hs, err := loadEndpoints()
	if err != nil {
		return "", err
	}
	h, err := hs.get(target)
	if err != nil {
		return "", err
	}
	if h.SSH == "" || h.relay != nil {
		return "", errors.New("snapshot peer requires a configured direct remote destination")
	}
	state, err := h.snapshotState(ctx, id)
	if err != nil {
		return "", err
	}
	if state.Store != expectedStore {
		return "", errors.New("snapshot destination store identity mismatch")
	}
	if *state.Ready {
		return "cached", rememberConfirmedSnapshot(h, id)
	}
	if err = publishSnapshot(ctx, h, SnapshotID(id), nil, traffic, false); err != nil {
		return "", err
	}
	if traffic.CacheHit && traffic.PayloadBytes == 0 {
		return "cached", nil
	}
	return "sent", nil
}

func (h endpoint) snapshotState(ctx context.Context, id string) (snapshotState, error) {
	var state snapshotState
	probe, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	r, err := h.invokeWithOptions(probe, 30*time.Second, invocationOptions{}, "snap-ready", id)
	if err != nil {
		return state, err
	}
	if r.code != 0 {
		return state, fmt.Errorf("snap-ready: %w", ctlExit(r.code))
	}
	if err = json.Unmarshal(r.data, &state); err != nil {
		return state, err
	}
	if !snapHex(state.Store, 64) || state.Ready == nil {
		return state, errors.New("invalid snapshot availability reply")
	}
	return state, nil
}

func (hs endpoints) publishWithSources(ctx context.Context, h endpoint, id SnapshotID, progress func(int64)) (*snapshotTransfer, error) {
	report := &snapshotTransfer{Snapshot: id, Target: h.name}
	if len(h.SnapshotSources) > 0 && (hs.trySnapshotSources(ctx, h, report) || hs.relaySnapshot(ctx, h, report, progress)) {
		return report, rememberConfirmedSnapshot(h, string(id))
	}
	if err := ctx.Err(); err != nil {
		return report, err
	}
	var traffic packetTraffic
	err := publishSnapshot(ctx, h, id, progress, &traffic, len(h.SnapshotSources) == 0)
	report.ControllerBytes += traffic.PayloadBytes
	result := snapshotAttempt{Source: "controller", PayloadBytes: &traffic.PayloadBytes, Status: "sent"}
	if err != nil {
		result.Status, result.Detail = "failed", brief(err.Error())
	} else if traffic.CacheHit && traffic.PayloadBytes == 0 {
		result.Status = "cached"
		report.Source = h.name
		report.CacheHit = len(report.Attempts) == 0 || report.Attempts[0].Status == "probe_failed"
	} else {
		report.Source = "controller"
	}
	report.Attempts = append(report.Attempts, result)
	return report, err
}

// relaySnapshot uploads a snapshot that no source holds to the target's configured
// relay, which then sends it on. A relay that did not answer as a source is skipped.
func (hs endpoints) relaySnapshot(ctx context.Context, target endpoint, report *snapshotTransfer, progress func(int64)) bool {
	name := target.SnapshotRelay
	missed := slices.ContainsFunc(report.Attempts, func(a snapshotAttempt) bool { return a.Source == name && a.Status == "miss" })
	if name == "" || !missed || ctx.Err() != nil {
		return false
	}
	var traffic packetTraffic
	err := publishSnapshot(ctx, hs[name], report.Snapshot, progress, &traffic, true)
	report.ControllerBytes += traffic.PayloadBytes
	attempt := snapshotAttempt{Source: "controller", Relay: name, Status: "sent", PayloadBytes: &traffic.PayloadBytes}
	if err != nil {
		attempt.Status, attempt.Detail = "failed", brief(err.Error())
	}
	report.Attempts = append(report.Attempts, attempt)
	if err != nil {
		return false
	}
	target.SnapshotSources = []string{name}
	return hs.trySnapshotSources(ctx, target, report)
}

func (hs endpoints) trySnapshotSources(ctx context.Context, target endpoint, report *snapshotTransfer) bool {
	// Keep time for controller publication if the preferred sources fail.
	limit := 5 * time.Minute
	if deadline, ok := ctx.Deadline(); ok {
		limit = min(limit, time.Until(deadline)/2)
	}
	peerCtx, stop := context.WithTimeout(ctx, limit)
	defer stop()
	id := string(report.Snapshot)
	initial, err := target.snapshotState(peerCtx, id)
	if err != nil {
		report.Attempts = append(report.Attempts, snapshotAttempt{Source: target.name, Status: "probe_failed",
			PayloadBytes: new(int64), Detail: brief(err.Error())})
		return false
	}
	if *initial.Ready {
		report.Source, report.CacheHit = target.name, true
		report.Attempts = append(report.Attempts, snapshotAttempt{Source: target.name, Status: "cached", PayloadBytes: new(int64)})
		return true
	}
	for index, name := range target.SnapshotSources {
		if peerCtx.Err() != nil {
			break
		}
		deadline, _ := peerCtx.Deadline()
		attempt, finish := context.WithTimeout(peerCtx, time.Until(deadline)/time.Duration(len(target.SnapshotSources)-index))
		result := hs[name].sendPeerSnapshot(attempt, id, target.name, initial.Store)
		finish()
		result.Source = name
		report.Attempts = append(report.Attempts, result)
		if result.Status == "miss" || result.Status == "failed" && result.PayloadBytes != nil && *result.PayloadBytes == 0 {
			continue
		}
		// A lost receipt can mean a successful import. Confirm the actual
		// target before classifying success or asking another source to send.
		state, checkErr := target.snapshotState(peerCtx, id)
		if checkErr == nil && state.Store == initial.Store && *state.Ready {
			switch result.Status {
			case "sent":
				report.Source = name
			case "cached":
				report.Source = target.name
			}
			// When the source is unknown, keep that distinction in the receipt.
			return true
		}
		last := &report.Attempts[len(report.Attempts)-1]
		if last.Status != "unknown" {
			last.Status, last.Detail = "unconfirmed", "controller could not confirm the snapshot on the intended target"
		}
	}
	return false
}

func (h endpoint) sendPeerSnapshot(ctx context.Context, id, target, store string) snapshotAttempt {
	r, err := h.invokeWithOptions(ctx, 5*time.Minute, invocationOptions{}, "snap-peer-publish", id, target, store)
	if err == nil && r.code != 0 {
		err = fmt.Errorf("snap-peer-publish: %w", ctlExit(r.code))
	}
	var result snapshotAttempt
	if err == nil {
		err = json.Unmarshal(r.data, &result)
	}
	if err == nil {
		if result.PayloadBytes == nil || *result.PayloadBytes < 0 {
			err = errors.New("invalid peer byte count")
		} else {
			switch result.Status {
			case "sent", "cached", "miss", "failed":
				return result
			default:
				err = errors.New("invalid peer status")
			}
		}
	}
	return snapshotAttempt{Status: "unknown", Detail: brief(err.Error())}
}

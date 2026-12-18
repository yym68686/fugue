package edge

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"fugue/internal/edgetransfer"
)

// Keep the control plane off the request path. After a crash a new writer
// opens its own segment. No request payload or replayable application
// metadata is stored. Only a matching durable acknowledgement retires it.
var errReview = errors.New("transfer outbox needs reconciliation")
var errDeferred = errors.New("transfer acknowledgement unavailable")

func (s *Service) sendUsage(ctx context.Context, receipts []eventUsage) error {
	batch := edgetransfer.Batch{Group: s.Config.EdgeGroupID, Receipts: receipts}
	if !batch.Valid() || batch.Receipts[0].Node != s.Config.EdgeID {
		return errReview
	}
	data, err := json.Marshal(batch)
	if err != nil || len(data) > edgetransfer.MaxBody {
		return errReview
	}
	base, err := url.Parse(s.Config.APIURL)
	if err != nil || base.Scheme != "https" || base.Host == "" || base.User != nil || s.HTTPClient == nil {
		return errDeferred
	}
	target := base.JoinPath("v1/edge/transfer-receipts")
	target.RawQuery = url.Values{"token": []string{s.Config.EdgeToken}}.Encode()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(data))
	if err != nil {
		return errDeferred
	}
	req.Header.Set("Content-Type", "application/json")
	// Use the same pinned transport as the heartbeat. Never log a URL error
	// which can contain the query credential.
	client := &http.Client{Transport: s.HTTPClient.Transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return errDeferred
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusConflict {
		return errReview
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1025))
	var ack edgetransfer.Ack
	if err != nil || len(raw) > 1024 || resp.StatusCode != 200 || json.Unmarshal(raw, &ack) != nil || ack.Digest != eventHash(data) {
		return errDeferred
	}
	return nil
}

func (s *Service) replaySegment(ctx context.Context, path string) error {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || info.Size() > segmentLimit+edgetransfer.MaxBody {
		return errReview
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	reader := bufio.NewReaderSize(f, edgetransfer.MaxBody+128)
	batch := make([]eventUsage, 0, edgetransfer.MaxBatch)
	indices := map[string]int{}
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := s.sendUsage(ctx, batch); err != nil {
			return err
		}
		batch = batch[:0]
		clear(indices)
		return nil
	}
	for {
		raw, err := reader.ReadSlice('\n')
		if err == io.EOF && len(raw) == 0 {
			return flush()
		}
		if err != nil {
			// The durable prefix is still useful after power loss. Keep the
			// original segment for inspection, including any incomplete suffix.
			if sendErr := flush(); sendErr != nil {
				return sendErr
			}
			return errReview
		}
		checksum, data, ok := bytes.Cut(raw[:len(raw)-1], []byte(" "))
		var line []eventUsage
		if !ok || string(checksum) != eventHash(data) || json.Unmarshal(data, &line) != nil || len(line) == 0 {
			if err := flush(); err != nil {
				return err
			}
			return errReview
		}
		for _, r := range line {
			if !r.Valid() {
				return errReview
			}
			if index, ok := indices[r.Transaction]; ok {
				latest, err := edgetransfer.Latest(batch[index], r)
				if err != nil {
					return errReview
				}
				batch[index] = latest
			} else {
				indices[r.Transaction] = len(batch)
				batch = append(batch, r)
			}
			if len(batch) >= 128 {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
}

func (j *usageJournal) deliver(ctx context.Context, s *Service) error {
	j.mu.Lock()
	files, err := os.ReadDir(j.dir)
	j.path = ""
	j.mu.Unlock()
	if err != nil {
		return err
	}
	for _, file := range files {
		if !strings.HasPrefix(file.Name(), "batch-") || !strings.HasSuffix(file.Name(), ".wal") {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		path := filepath.Join(j.dir, file.Name())
		err := s.replaySegment(ctx, path)
		if errors.Is(err, errReview) {
			if err = os.Rename(path, path+".review"); err != nil {
				return err
			}
			j.mu.Lock()
			j.review = true
			j.mu.Unlock()
			continue
		}
		if err != nil {
			return err
		}
		info, err := file.Info()
		if err != nil {
			return err
		}
		if err = os.Remove(path); err != nil {
			return err
		}
		j.mu.Lock()
		j.used -= info.Size()
		j.mu.Unlock()
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.review {
		return errReview
	}
	return nil
}

func (j *usageJournal) run(ctx context.Context, s *Service) {
	wait := 15 * time.Second
	for {
		err := j.deliver(ctx, s)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			if s.Logger != nil {
				s.Logger.Printf("edge receipt delivery pending; reconciliation_required=%t retry_in=%v", errors.Is(err, errReview), wait)
			}
			wait = min(2*wait, 2*time.Minute)
		} else {
			wait = 15 * time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

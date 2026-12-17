package releasequery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// RunQuery reads independent, attempt-bound reports. The historical list
// never fills a missing receipt from a later attempt or a reused node name.
type RunQuery struct {
	Runs       []string
	Run        string
	Attempt    int
	History    bool
	FleetOnly  bool
	Node       string
	Generation int64
}

func (repo ActionsRepo) Reports(parent context.Context, q RunQuery) ([]Overview, error) {
	if strings.TrimSpace(string(repo)) == "" {
		return nil, errors.New("--repo must name the GitHub release repository")
	}
	if q.Attempt < 0 || q.Generation < 0 || q.History && q.Attempt != 0 {
		return nil, errors.New("invalid attempt, generation or history selection")
	}
	ctx, cancel := context.WithTimeout(parent, 4*time.Minute)
	defer cancel()
	if len(q.Runs) > 0 {
		if q.Run != "" || q.Attempt != 0 || len(q.Runs) > 20 {
			return nil, errors.New("provide up to 20 distinct runs without --run or --attempt")
		}
		seen := map[string]bool{}
		for _, id := range q.Runs {
			n, err := strconv.ParseUint(id, 10, 64)
			if err != nil || n == 0 || strconv.FormatUint(n, 10) != id || seen[id] {
				return nil, errors.New("expected distinct numeric Actions run IDs")
			}
			seen[id] = true
		}
		var reports []Overview
		for _, id := range q.Runs {
			q.Run = id
			group, err := repo.reportsForRun(ctx, q)
			if err != nil {
				return nil, fmt.Errorf("run %s: %w", id, err)
			}
			reports = append(reports, group...)
		}
		return reports, nil
	}
	if q.Run != "" {
		return repo.reportsForRun(ctx, q)
	}
	if !q.FleetOnly || (q.Node == "" && q.Generation == 0) || q.Attempt != 0 {
		return nil, errors.New("required flag \"run\" not set")
	}
	// Bound automatic discovery. A caller can always name an older exact run.
	raw, err := boundedOutput(repo.command(ctx, "list", "--workflow", "ci.yml", "--branch", "main", "--limit", "10", "--json", "databaseId,event"))
	if err != nil {
		return nil, fmt.Errorf("list recent main workflows: %w", err)
	}
	var runs []struct {
		DatabaseID int64
		Event      string
	}
	if err = json.Unmarshal(raw, &runs); err != nil {
		return nil, err
	}
	var reports []Overview
	for _, run := range runs {
		if run.DatabaseID <= 0 || (run.Event != "push" && run.Event != "schedule") {
			continue
		}
		q.Run = strconv.FormatInt(run.DatabaseID, 10)
		result, err := repo.reportsForRun(ctx, q)
		if err != nil {
			return nil, err
		}
		for _, r := range result {
			if r.Fleet != nil {
				reports = append(reports, r)
			}
		}
		if len(reports) > 0 && !q.History {
			break
		}
	}
	if len(reports) == 0 {
		return nil, errors.New("no matching verified Fleet observation in the ten most recent main workflows, specify --run")
	}
	return reports, nil
}

func (repo ActionsRepo) reportsForRun(ctx context.Context, q RunQuery) ([]Overview, error) {
	last, err := repo.resolve(ctx, q.Run, q.Attempt)
	if err != nil {
		return nil, err
	}
	first := last.Attempt
	if q.History {
		if last.Attempt > 50 {
			return nil, errors.New("history exceeds 50 attempts, select --attempt explicitly")
		}
		first = 1
	}
	var reports []Overview
	for i := first; i <= last.Attempt; i++ {
		run := last
		if i != last.Attempt {
			run, err = repo.resolve(ctx, q.Run, i)
			if err != nil {
				return nil, err
			}
			if run.HeadSHA != last.HeadSHA {
				return nil, errors.New("revision changed between attempts")
			}
		}
		r, err := repo.overview(ctx, q.Run, run, q.FleetOnly)
		if err != nil {
			return nil, err
		}
		if f := r.Fleet; f != nil {
			if q.Generation != 0 && f.Generation != q.Generation {
				continue
			}
			if q.Node != "" {
				other := func(n FleetNode) bool { return n.NodeUID != q.Node && n.Node != q.Node }
				f.Nodes = slices.DeleteFunc(f.Nodes, other)
				if f.Extra != nil {
					f.Extra.Nodes = slices.DeleteFunc(f.Extra.Nodes, other)
				}
				if len(f.Nodes) == 0 && (f.Extra == nil || len(f.Extra.Nodes) == 0) {
					continue
				}
			}
		} else if q.FleetOnly && len(r.Gaps) == 0 {
			r.Gaps = []string{"no Fleet job in this attempt"}
		}
		reports = append(reports, r)
	}
	return reports, nil
}

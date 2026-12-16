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
				f.Nodes = slices.DeleteFunc(f.Nodes, func(n FleetNode) bool { return n.NodeUID != q.Node && n.Node != q.Node })
				if len(f.Nodes) == 0 {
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

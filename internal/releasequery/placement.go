package releasequery

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"regexp"
	"time"
)

// PlacementReport is scoped to one workflow attempt. A saved policy and an
// independent post-write witness answer different questions.
type PlacementReport struct {
	Schema       string            `json:"schema"`
	Run          string            `json:"run"`
	Attempt      int               `json:"attempt"`
	Commit       string            `json:"commit"`
	Generation   int               `json:"generation"`
	Mode         string            `json:"mode"`
	Operation    string            `json:"operation"`
	IntentDigest string            `json:"intentDigest"`
	Nodes        []PlacementResult `json:"nodes"`
}

type placementPlan struct {
	Generation                    int
	Mode, Operation, IntentDigest string
	Targets                       []PlacementTarget
}

type PlacementTarget struct {
	RetireIdleDriver string `json:"retireIdleDriver,omitempty"`
	Node             string `json:"node"`
	NodeUID          string `json:"nodeUID"`
	Group            string `json:"group"`
	Machine          string `json:"machine"`
	Runtime          string `json:"runtime,omitempty"`
	Updater          string `json:"updater"`
	ExpectedRevision string `json:"expectedRevision,omitempty"`
	App              *bool  `json:"app"`
	Builds           *bool  `json:"builds"`
	DNS              *bool  `json:"dns"`
	Lightweight      *bool  `json:"lightweight"`
	FromLightweight  *bool  `json:"fromLightweight"`
}

type PlacementResult struct {
	Target         PlacementTarget `json:"target"`
	Status         string          `json:"status"`
	Write          string          `json:"write"`
	PolicyRevision string          `json:"policyRevision,omitempty"`
	Baseline       string          `json:"baseline,omitempty"`
	Witness        string          `json:"witness,omitempty"`
	DNS            string          `json:"dns,omitempty"`
	Routes         string          `json:"routes,omitempty"`
	LastConfirmed  string          `json:"lastConfirmed"`
	FirstUnmet     string          `json:"firstUnmet,omitempty"`
	Next           string          `json:"next"`
	ObservedAt     string          `json:"observedAt"`
	AttemptedAt    string          `json:"attemptedAt,omitempty"`
	SavedAt        string          `json:"savedAt,omitempty"`
}

var placementID = regexp.MustCompile(`^[a-zA-Z0-9][-_.a-zA-Z0-9]{0,252}$`)

func (repo ActionsRepo) placementReport(ctx context.Context, dir string, run Overview, plan *placementPlan) (*PlacementReport, string) {
	if plan == nil {
		return nil, "no per-node Edge placement evidence in the recorded plan, never infer a write from Fleet status"
	}
	name := fmt.Sprintf("edge-placement-%s-%d", run.Run, run.Attempt)
	path := filepath.Join(dir, "placement")
	if repo.command(ctx, "download", run.Run, "--name", name, "--dir", path).Run() != nil {
		return nil, "missing " + name + ", check the placement job and current policy before recovery"
	}
	var result PlacementReport
	if err := readEvidenceFile(path, "placement", &result); err != nil {
		return nil, "invalid " + name
	}
	if err := result.validate(run, *plan); err != nil {
		return nil, "cannot verify " + name + ", " + err.Error()
	}
	return &result, ""
}

func (r PlacementReport) validate(run Overview, plan placementPlan) error {
	if r.Schema != "fugue.edge-placement-result/v1" || r.Commit != run.Revision || r.Run != run.Run || r.Attempt != run.Attempt ||
		r.Generation <= 0 || r.Generation != plan.Generation || r.Operation != plan.Operation || r.IntentDigest != plan.IntentDigest ||
		!fleetDigest.MatchString(r.Operation) || !fleetDigest.MatchString(r.IntentDigest) || r.Mode != plan.Mode ||
		(r.Mode != "verify" && r.Mode != "apply" && r.Mode != "resume" && r.Mode != "retire") || (r.Mode != "resume" && r.Operation != r.IntentDigest) ||
		len(r.Nodes) == 0 || len(r.Nodes) != len(plan.Targets) {
		return errors.New("placement result does not match the operation, revision and attempt")
	}
	seen := map[string]bool{}
	for i, row := range r.Nodes {
		t := row.Target
		if !reflect.DeepEqual(t, plan.Targets[i]) || t.App == nil || t.DNS == nil || t.Builds == nil || t.Lightweight == nil || t.FromLightweight == nil ||
			(t.Runtime != "" && !placementID.MatchString(t.Runtime)) || !placementID.MatchString(t.Group) {
			return errors.New("incomplete or changed placement scope")
		}
		for field, value := range map[string]string{"node": t.Node, "uid": t.NodeUID, "machine": t.Machine, "updater": t.Updater} {
			key := field + "=" + value
			if !placementID.MatchString(value) || seen[key] {
				return errors.New("ambiguous placement identity")
			}
			seen[key] = true
		}
		if err := row.validate(r.Mode); err != nil {
			return fmt.Errorf("target %d: %w", i+1, err)
		}
	}
	return nil
}

func (r PlacementResult) validate(mode string) error {
	t := r.Target
	for _, stamp := range []string{r.ObservedAt, r.AttemptedAt, r.SavedAt} {
		if stamp != "" {
			if _, err := time.Parse(time.RFC3339Nano, stamp); err != nil {
				return errors.New("invalid placement time")
			}
		}
	}
	for _, d := range []string{r.Baseline, r.Witness, r.PolicyRevision, t.ExpectedRevision} {
		if d != "" && !fleetDigest.MatchString(d) {
			return errors.New("invalid placement digest")
		}
	}
	if r.ObservedAt == "" || !fleetCode.MatchString(r.LastConfirmed) || !fleetCode.MatchString(r.Next) ||
		(r.FirstUnmet != "" && !fleetCode.MatchString(r.FirstUnmet)) || (r.Status == "verified") != (r.FirstUnmet == "") {
		return errors.New("incomplete placement progress")
	}
	if (mode == "retire") != (t.RetireIdleDriver != "") {
		return errors.New("driver retirement requires an explicit standalone operation")
	}
	if mode == "retire" {
		if !fleetDigest.MatchString(t.RetireIdleDriver) || !*t.Lightweight || !*t.FromLightweight || t.ExpectedRevision != "" {
			return errors.New("driver retirement requires converged lightweight placement")
		}
	} else if mode == "verify" {
		if r.Write != "none" || *t.FromLightweight != *t.Lightweight || r.Baseline != "" || t.ExpectedRevision != "" {
			return errors.New("read-only placement claimed a write")
		}
	} else if t.ExpectedRevision == "" || *t.FromLightweight == *t.Lightweight {
		return errors.New("placement lacks the expected transition")
	}
	switch r.Write {
	case "none":
		if r.AttemptedAt != "" || r.SavedAt != "" {
			return errors.New("unexpected placement write")
		}
	case "unknown":
		if r.Status != "unknown" || r.AttemptedAt == "" || r.SavedAt != "" {
			return errors.New("uncertain placement cannot be settled")
		}
	case "evicted":
		if mode != "retire" || r.AttemptedAt == "" || r.SavedAt == "" || r.Baseline == "" || r.PolicyRevision == "" {
			return errors.New("missing eviction evidence")
		}
	case "observed", "confirmed":
		if mode == "retire" {
			return errors.New("unexpected policy edit during retirement")
		}
		if r.PolicyRevision == "" || r.PolicyRevision == t.ExpectedRevision ||
			(r.Write == "confirmed" && (r.AttemptedAt == "" || r.SavedAt == "")) ||
			(r.Write == "observed" && (mode != "resume" || r.AttemptedAt != "" || r.SavedAt != "")) {
			return errors.New("missing saved policy revision")
		}
	default:
		return errors.New("invalid placement write state")
	}
	switch r.Status {
	case "verified":
		dns := "not_applicable"
		if *t.DNS {
			dns = "verified"
		}
		if r.PolicyRevision == "" || r.Witness == "" || r.DNS != dns || r.Routes != "verified" || r.Next != "none" {
			return errors.New("missing placement witness")
		}
		if mode == "verify" && r.LastConfirmed != "public_routes" || mode != "verify" && (r.LastConfirmed != "continuity" || r.Baseline != r.Witness || r.Write == "none") {
			return errors.New("missing placement continuity")
		}
	case "not_started":
		if r.DNS != "" || r.Routes != "" || r.Write != "none" || r.LastConfirmed != "declared" || r.Baseline != "" || r.PolicyRevision != "" || r.Witness != "" {
			return errors.New("contradictory unstarted target")
		}
	case "evicting":
		if r.Write != "evicted" {
			return errors.New("missing eviction receipt")
		}
	case "saved":
		if r.Write != "observed" && r.Write != "confirmed" {
			return errors.New("missing saved policy evidence")
		}
	case "checking", "held", "offline", "unknown", "conflict":
	default:
		return errors.New("unknown placement state")
	}
	return nil
}

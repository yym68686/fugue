// Package nodediagnosis collects and interprets read-only node host evidence.
package nodediagnosis

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	quickCollectorBudget             = 4 * time.Second
	hotPathCollectorBudget           = 8 * time.Second
	clusterNodeDiagnosisHotPathLimit = 20
	clusterNodeDiagnosisJournalLimit = 80
	hotPathTimeoutMarker             = "__FUGUE_HOT_PATH_TIMEOUT__"
)

type Scope string

const (
	ScopeAll     Scope = "all"
	ScopeDisk    Scope = "disk"
	ScopeJournal Scope = "journal"
	ScopeMetrics Scope = "metrics"
)

const clusterNodeDiagnosisFilesystemScript = `
set -euo pipefail
chroot /host /bin/sh -lc '
for path in / /var/lib /var/log /var/lib/fugue /var/lib/containerd /var/lib/rancher /var/log/pods; do
  [ -e "$path" ] || continue
  df -P -B1 "$path" 2>/dev/null | awk "NR>1 {printf \"%s\t%s\t%s\t%s\t%s\t%s\n\", \$1, \$2, \$3, \$4, \$5, \$6}"
done' | awk '!seen[$0]++'
`

const clusterNodeDiagnosisHotPathsScript = `
set -euo pipefail
# Serialize scans across API replicas without writing to the host filesystem.
# Keep the lock descriptor open throughout the scan, including in timeout's
# children if the Kubernetes exec stream goes away.
umask 077
exec 9>>"${TMPDIR:-/tmp}/fugue-node-diagnosis-hot-path.lock"
if chroot /host /bin/sh -ec 'exec flock -n -E 75 9'; then
  :
else
  status=$?
  if [ "$status" -eq 75 ]; then
    printf '%s\n' 'another disk scan is already running' >&2
  fi
  exit "$status"
fi

# Bound address space for du (notably its inode table) and let the host enforce
# the wall-clock limit, independent of the API request context.
if inventory="$(
set +e
chroot /host /bin/sh -ec 'exec timeout -k 1s 5s nice -n 10 /bin/sh -ec "$1"' fugue-hot-paths '
ulimit -v 65536
export LC_ALL=C
# Inspect likely high-usage subtrees before walking broad parent directories.
for base in /var/lib/fugue /var/lib/containerd /var/lib/rancher /var/log/pods /var/log /var/lib; do
  [ -d "$base" ] || continue
  if ! du -x -B1 -d1 "$base" 2>/dev/null; then
    printf "could not finish scanning %s\n" "$base" >&2
    exit 1
  fi
done' | LC_ALL=C awk -F '\t' -v limit=20 '
  $1 ~ /^[0-9]+$/ && $2 ~ /^\// {
    size = $1 + 0
    path = substr($0, length($1) + 2)
    for (i = 1; i <= count; i++) {
      if (path == paths[i] || size > sizes[i] || (size == sizes[i] && path < paths[i])) break
    }
    if (i > limit) next
    for (j = i; j <= count && paths[j] != path; j++) {}
    if (j <= count && sizes[j] >= size) next
    if (j > limit) j = limit
    if (j > count) count = j
    for (; j > i; j--) {
      paths[j] = paths[j-1]
      sizes[j] = sizes[j-1]
    }
    paths[i] = path
    sizes[i] = size
  }
  END {
    for (i = 1; i <= count; i++) printf "%.0f\t%s\n", sizes[i], paths[i]
  }
'
status=("${PIPESTATUS[@]}")
if [ "${status[1]}" -ne 0 ]; then exit "${status[1]}"; fi
if [ "${status[0]}" -eq 124 ]; then
  printf '%s\n' '` + hotPathTimeoutMarker + `'
else
  exit "${status[0]}"
fi
)"; then
  printf '%s\n' "$inventory"
else
  exit "$?"
fi
`

const clusterNodeDiagnosisJournalScript = `
set -euo pipefail
# Keep journal output separate from stderr: quiet grep with no matches exits
# 1, while some actual journal read failures also exit 1 but report an error.
exec 3>&1
if diagnostic="$(chroot /host /bin/sh -ec 'exec journalctl -q -u k3s -u k3s-agent --since "-1 hour" --no-pager -n 120 -o short-iso --grep "eviction|disk pressure|ephemeral-storage|imagefs|image filesystem|image garbage collection|image_gc_manager|FreeDiskSpaceFailed|ImageGCFailed|nodefs|stats/summary|metrics-server|summary" --case-sensitive=no' 2>&1 >&3)"; then
  exit 0
else
  status=$?
fi
[ "$status" -eq 1 ] && [ -z "$diagnostic" ] && exit 0
[ -z "$diagnostic" ] || printf '%s\n' "$diagnostic" >&2
exit "$status"
`

const clusterNodeControlPlaneIncidentScript = `
set -euo pipefail
chroot /host /bin/sh -lc '
base=/var/log/fugue/incidents
[ -d "$base" ] || exit 0
latest=""
if [ -e "$base/latest-k3s" ]; then
  latest="$base/latest-k3s"
elif command -v find >/dev/null 2>&1; then
  latest="$(find "$base" -maxdepth 1 -type d -name "k3s-*" -printf "%T@ %p\n" 2>/dev/null | sort -nr | awk "NR == 1 {print \$2}")"
fi
[ -n "$latest" ] && [ -d "$latest" ] || exit 0
if command -v readlink >/dev/null 2>&1; then
  resolved="$(readlink -f "$latest" 2>/dev/null || true)"
  [ -n "$resolved" ] && latest="$resolved"
fi
name="$(basename "$latest")"
archive="$base/${name}.tar.gz"
printf "__FUGUE_FIELD__\tname\t%s\n" "$name"
printf "__FUGUE_FIELD__\tpath\t%s\n" "$latest"
[ -f "$archive" ] && printf "__FUGUE_FIELD__\tarchive_path\t%s\n" "$archive"
if [ -f "$latest/diagnosis.txt" ]; then
  printf "__FUGUE_DIAGNOSIS_BEGIN__\n"
  sed "s/\r$//" "$latest/diagnosis.txt" | head -200
fi
'
`

type FilesystemUsage struct {
	Filesystem     string   `json:"filesystem,omitempty"`
	MountPath      string   `json:"mount_path"`
	SizeBytes      *int64   `json:"size_bytes,omitempty"`
	UsedBytes      *int64   `json:"used_bytes,omitempty"`
	AvailableBytes *int64   `json:"available_bytes,omitempty"`
	UsedPercent    *float64 `json:"used_percent,omitempty"`
}

type PathUsage struct {
	Path  string `json:"path"`
	Bytes int64  `json:"bytes"`
}

type JournalEntry struct {
	Timestamp *time.Time `json:"timestamp,omitempty"`
	Unit      string     `json:"unit,omitempty"`
	Message   string     `json:"message"`
}

type ControlPlaneIncident struct {
	Name                 string         `json:"name,omitempty"`
	Path                 string         `json:"path,omitempty"`
	ArchivePath          string         `json:"archive_path,omitempty"`
	PrimaryFailureSignal string         `json:"primary_failure_signal,omitempty"`
	RootCauseStatus      string         `json:"root_cause_status,omitempty"`
	EvidenceCounts       map[string]int `json:"evidence_counts,omitempty"`
	BaselineFirst        string         `json:"baseline_first,omitempty"`
	BaselineLast         string         `json:"baseline_last,omitempty"`
	SelectedEvidence     []string       `json:"selected_evidence,omitempty"`
	NextChecks           []string       `json:"next_checks,omitempty"`
	DiagnosisText        string         `json:"diagnosis_text,omitempty"`
}

type HostEvidence struct {
	Filesystems          []FilesystemUsage
	HotPaths             []PathUsage
	Journal              []JournalEntry
	ControlPlaneIncident *ControlPlaneIncident
	Warnings             []string
}

// Capture only runs the requested host collectors. In a full diagnosis,
// preserve inexpensive and incident evidence before attempting a disk scan.
func Capture(ctx context.Context, scope Scope, run func(context.Context, string) ([]byte, error)) HostEvidence {
	out := HostEvidence{Filesystems: []FilesystemUsage{}, HotPaths: []PathUsage{}, Journal: []JournalEntry{}}
	collect := func(label string, budget time.Duration, script string, parse func([]byte)) {
		collectorCtx, cancel := context.WithTimeout(ctx, budget)
		defer cancel()
		data, err := run(collectorCtx, script)
		if err != nil {
			out.Warnings = append(out.Warnings, fmt.Sprintf("%s unavailable: %v", label, err))
			return
		}
		parse(data)
	}

	if scope == ScopeAll || scope == ScopeJournal || scope == ScopeMetrics {
		collect("kubelet journal evidence", quickCollectorBudget, clusterNodeDiagnosisJournalScript, func(data []byte) {
			out.Journal = parseClusterNodeJournalEntries(data, clusterNodeDiagnosisJournalLimit)
		})
	}
	if scope == ScopeAll || scope == ScopeJournal {
		collect("control-plane incident summary", quickCollectorBudget, clusterNodeControlPlaneIncidentScript, func(data []byte) {
			out.ControlPlaneIncident = parseClusterNodeControlPlaneIncident(data)
		})
	}
	if scope == ScopeAll || scope == ScopeDisk {
		collect("filesystem inventory", quickCollectorBudget, clusterNodeDiagnosisFilesystemScript, func(data []byte) {
			out.Filesystems = parseClusterNodeFilesystemUsage(data)
		})
		collect("bounded hot-path inventory", hotPathCollectorBudget, clusterNodeDiagnosisHotPathsScript, func(data []byte) {
			inventory := strings.TrimRight(string(data), "\n")
			if inventory == hotPathTimeoutMarker {
				out.Warnings = append(out.Warnings, "disk hot-path scan reached its time limit before collecting any paths")
				return
			}
			inventory, partial := strings.CutSuffix(inventory, "\n"+hotPathTimeoutMarker)
			if partial {
				out.Warnings = append(out.Warnings, "disk hot-path inventory is incomplete: scan reached its time limit")
			}
			out.HotPaths = parseClusterNodePathUsage([]byte(inventory), clusterNodeDiagnosisHotPathLimit)
		})
	}
	return out
}

func parseClusterNodeFilesystemUsage(raw []byte) []FilesystemUsage {
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	out := make([]FilesystemUsage, 0, len(lines))
	seen := map[string]struct{}{}
	for _, line := range lines {
		fields := strings.Split(strings.TrimSpace(line), "\t")
		if len(fields) < 6 {
			continue
		}
		key := strings.Join(fields, "\x00")
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, FilesystemUsage{
			Filesystem:     strings.TrimSpace(fields[0]),
			SizeBytes:      parseOptionalInt64(strings.TrimSpace(fields[1])),
			UsedBytes:      parseOptionalInt64(strings.TrimSpace(fields[2])),
			AvailableBytes: parseOptionalInt64(strings.TrimSpace(fields[3])),
			UsedPercent:    parsePercent(strings.TrimSpace(fields[4])),
			MountPath:      strings.TrimSpace(fields[5]),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		left := out[i].UsedBytes
		right := out[j].UsedBytes
		switch {
		case left != nil && right != nil && *left != *right:
			return *left > *right
		case out[i].MountPath != out[j].MountPath:
			return out[i].MountPath < out[j].MountPath
		default:
			return out[i].Filesystem < out[j].Filesystem
		}
	})
	return out
}

func parseClusterNodePathUsage(raw []byte, limit int) []PathUsage {
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	out := make([]PathUsage, 0, len(lines))
	seen := map[string]struct{}{}
	for _, line := range lines {
		fields := strings.SplitN(strings.TrimSpace(line), "\t", 2)
		if len(fields) != 2 {
			continue
		}
		path := strings.TrimSpace(fields[1])
		if path == "" {
			continue
		}
		if _, ok := seen[path]; ok {
			continue
		}
		seen[path] = struct{}{}
		bytesValue, err := strconv.ParseInt(strings.TrimSpace(fields[0]), 10, 64)
		if err != nil {
			continue
		}
		out = append(out, PathUsage{Path: path, Bytes: bytesValue})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Bytes != out[j].Bytes {
			return out[i].Bytes > out[j].Bytes
		}
		return out[i].Path < out[j].Path
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

func parseClusterNodeJournalEntries(raw []byte, limit int) []JournalEntry {
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	out := make([]JournalEntry, 0, len(lines))
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		entry := JournalEntry{Message: line}
		if timestamp, rest, ok := parseJournalTimestampPrefix(line); ok {
			entry.Timestamp = &timestamp
			entry.Message = rest
		}
		out = append(out, entry)
	}
	if limit > 0 && len(out) > limit {
		out = out[len(out)-limit:]
	}
	return out
}

func parseClusterNodeControlPlaneIncident(raw []byte) *ControlPlaneIncident {
	text := strings.TrimSpace(string(raw))
	if text == "" {
		return nil
	}
	incident := &ControlPlaneIncident{
		EvidenceCounts: map[string]int{},
	}
	diagnosisLines := []string{}
	section := ""
	inDiagnosis := false

	for _, rawLine := range strings.Split(text, "\n") {
		line := strings.TrimRight(rawLine, "\r")
		if strings.HasPrefix(line, "__FUGUE_FIELD__\t") {
			fields := strings.SplitN(strings.TrimPrefix(line, "__FUGUE_FIELD__\t"), "\t", 2)
			if len(fields) != 2 {
				continue
			}
			switch strings.TrimSpace(fields[0]) {
			case "name":
				incident.Name = strings.TrimSpace(fields[1])
			case "path":
				incident.Path = strings.TrimSpace(fields[1])
			case "archive_path":
				incident.ArchivePath = strings.TrimSpace(fields[1])
			}
			continue
		}
		if line == "__FUGUE_DIAGNOSIS_BEGIN__" {
			inDiagnosis = true
			continue
		}
		if !inDiagnosis {
			continue
		}
		diagnosisLines = append(diagnosisLines, line)
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		switch trimmed {
		case "evidence_counts:":
			section = "evidence_counts"
			continue
		case "selected_evidence:":
			section = "selected_evidence"
			continue
		case "next_checks:":
			section = "next_checks"
			continue
		}
		if key, value, ok := strings.Cut(trimmed, "="); ok {
			key = strings.TrimSpace(key)
			value = strings.TrimSpace(value)
			switch key {
			case "primary_failure_signal":
				incident.PrimaryFailureSignal = value
			case "root_cause_status":
				incident.RootCauseStatus = value
			case "baseline_first":
				incident.BaselineFirst = value
			case "baseline_last":
				incident.BaselineLast = value
			default:
				if section == "evidence_counts" {
					if count, err := strconv.Atoi(value); err == nil {
						incident.EvidenceCounts[key] = count
					}
				}
			}
			continue
		}
		switch section {
		case "selected_evidence":
			if len(incident.SelectedEvidence) < 40 {
				incident.SelectedEvidence = append(incident.SelectedEvidence, trimmed)
			}
		case "next_checks":
			if len(incident.NextChecks) < 12 {
				incident.NextChecks = append(incident.NextChecks, strings.TrimSpace(strings.TrimPrefix(trimmed, "- ")))
			}
		}
	}

	incident.DiagnosisText = strings.TrimSpace(strings.Join(diagnosisLines, "\n"))
	if len(incident.EvidenceCounts) == 0 {
		incident.EvidenceCounts = nil
	}
	if incident.Name == "" &&
		incident.Path == "" &&
		incident.ArchivePath == "" &&
		incident.PrimaryFailureSignal == "" &&
		incident.DiagnosisText == "" {
		return nil
	}
	return incident
}

func parseJournalTimestampPrefix(line string) (time.Time, string, bool) {
	if len(line) < len("2006-01-02T15:04:05Z07:00") {
		return time.Time{}, line, false
	}
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return time.Time{}, line, false
	}
	candidate := strings.TrimSpace(fields[0] + "T" + fields[1])
	if value, err := time.Parse(time.RFC3339, candidate); err == nil {
		return value.UTC(), strings.TrimSpace(strings.TrimPrefix(line, fields[0]+" "+fields[1])), true
	}
	if value, err := time.Parse("2006-01-02T15:04:05-0700", candidate); err == nil {
		return value.UTC(), strings.TrimSpace(strings.TrimPrefix(line, fields[0]+" "+fields[1])), true
	}
	return time.Time{}, line, false
}

func parseOptionalInt64(raw string) *int64 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return nil
	}
	return &value
}

func parsePercent(raw string) *float64 {
	raw = strings.TrimSuffix(strings.TrimSpace(raw), "%")
	if raw == "" {
		return nil
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return nil
	}
	return &value
}

func MetricsEvidence(entries []JournalEntry) []string {
	out := make([]string, 0, 4)
	for _, entry := range entries {
		text := strings.ToLower(strings.TrimSpace(entry.Message))
		if text == "" {
			continue
		}
		if strings.Contains(text, "stats/summary") || strings.Contains(text, "metrics-server") || strings.Contains(text, "summary") {
			out = append(out, entry.Message)
		}
		if len(out) >= 4 {
			break
		}
	}
	return out
}

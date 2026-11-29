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
	CommandBudget                    = 20 * time.Second
	clusterNodeDiagnosisHotPathLimit = 20
	clusterNodeDiagnosisJournalLimit = 80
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
# Consume the full sorted stream: head closes the pipe early and makes a
# successful inventory fail with SIGPIPE under pipefail.
chroot /host /bin/sh -lc '
for base in /var/lib /var/log /var/lib/fugue /var/lib/containerd /var/lib/rancher /var/log/pods; do
  [ -d "$base" ] || continue
  du -x -B1 -d1 "$base" 2>/dev/null
done' | sort -rn -k1,1 | awk '!seen[$2]++ && ++count <= 20'
`

const clusterNodeDiagnosisJournalScript = `
set -euo pipefail
if chroot /host /bin/sh -lc 'command -v journalctl >/dev/null 2>&1'; then
  # Filter before the line limit so ordinary kubelet chatter cannot hide recent
  # failures. Bound the lookback to avoid returning old, unrelated incidents.
  chroot /host /bin/sh -lc 'journalctl -u k3s -u k3s-agent --since "-1 hour" --no-pager -n 120 -o short-iso --grep "eviction|disk pressure|ephemeral-storage|imagefs|image filesystem|image garbage collection|image_gc_manager|FreeDiskSpaceFailed|ImageGCFailed|nodefs|stats/summary|metrics-server|summary" --case-sensitive=no 2>/dev/null' || true
fi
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

// Capture gathers read-only evidence through a single janitor execution port.
// The four commands share one deadline, and individual failures are reported
// alongside any available evidence.
func Capture(ctx context.Context, run func(context.Context, string) ([]byte, error)) HostEvidence {
	ctx, cancel := context.WithTimeout(ctx, CommandBudget)
	defer cancel()
	out := HostEvidence{Filesystems: []FilesystemUsage{}, HotPaths: []PathUsage{}, Journal: []JournalEntry{}}
	if data, err := run(ctx, clusterNodeDiagnosisFilesystemScript); err != nil {
		out.Warnings = append(out.Warnings, fmt.Sprintf("filesystem inventory unavailable: %v", err))
	} else {
		out.Filesystems = parseClusterNodeFilesystemUsage(data)
	}
	if data, err := run(ctx, clusterNodeDiagnosisHotPathsScript); err != nil {
		out.Warnings = append(out.Warnings, fmt.Sprintf("hot-path inventory unavailable: %v", err))
	} else {
		out.HotPaths = parseClusterNodePathUsage(data, clusterNodeDiagnosisHotPathLimit)
	}
	if data, err := run(ctx, clusterNodeDiagnosisJournalScript); err != nil {
		out.Warnings = append(out.Warnings, fmt.Sprintf("kubelet journal evidence unavailable: %v", err))
	} else {
		out.Journal = parseClusterNodeJournalEntries(data, clusterNodeDiagnosisJournalLimit)
	}
	if data, err := run(ctx, clusterNodeControlPlaneIncidentScript); err != nil {
		out.Warnings = append(out.Warnings, fmt.Sprintf("control-plane incident summary unavailable: %v", err))
	} else {
		out.ControlPlaneIncident = parseClusterNodeControlPlaneIncident(data)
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

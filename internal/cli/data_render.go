package cli

import (
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
)

func renderPullPreflight(w io.Writer, workspace model.DataWorkspace, snapshot model.DataSnapshot, plan pullPlan) {
	renderDataKeyValueTable(w, [][]string{
		{"Data workspace", workspace.Name},
		{"Version", snapshot.Version},
	})
	renderPullIssues := func(header, colTitle string, items []pullConflict) {
		if len(items) == 0 {
			return
		}
		fmt.Fprintln(w, header)
		rows := make([][]string, 0, len(items))
		for _, item := range items {
			rows = append(rows, []string{item.Kind, item.Path, item.Reason})
		}
		renderDataTable(w, []dataTableColumn{{Title: colTitle}, {Title: "Path"}, {Title: "Reason"}}, rows)
	}
	renderPullIssues("\nPull preflight found conflicts.", "Conflict", plan.Conflicts)
	renderPullIssues("\nWarnings:", "Warning", plan.Warnings)
	if len(plan.Conflicts) > 0 {
		fmt.Fprintln(w)
		fmt.Fprintln(w, "No files were changed.")
		fmt.Fprintln(w)
		fmt.Fprintln(w, "Run one of:")
		fmt.Fprintln(w, "  fugue data pull --dry-run")
		fmt.Fprintln(w, "  fugue data pull --keep-local")
		fmt.Fprintln(w, "  fugue data pull --overwrite")
		fmt.Fprintln(w, "  fugue data pull --prune --confirm")
		fmt.Fprintln(w, "  fugue data push --version local-before-pull")
		return
	}
	fmt.Fprintln(w)
	renderDataKeyValueTable(w, [][]string{
		{"Planning download", strconv.Itoa(len(plan.Download))},
		{"Files to skip", strconv.Itoa(len(plan.Skip))},
	})
}

func renderDataEvictPlan(w io.Writer, workspace model.DataWorkspace, snapshot model.DataSnapshot, plan dataEvictPlan, dryRun bool) {
	mode := "delete"
	if dryRun {
		mode = "dry-run"
	}
	renderDataKeyValueTable(w, [][]string{
		{"Data workspace", workspace.Name},
		{"Latest version", snapshot.Version},
		{"Mode", mode},
	})
	rows := make([][]string, 0, len(plan.Evict)+len(plan.Skip)+len(plan.Blocked))
	for _, item := range plan.Evict {
		rows = append(rows, []string{"evict", item.Name, item.Path, strconv.Itoa(item.Files), formatBytes(item.Bytes), ""})
	}
	for _, item := range plan.Skip {
		rows = append(rows, []string{"skip", item.Name, item.Path, strconv.Itoa(item.Files), formatBytes(item.Bytes), item.Reason})
	}
	for _, item := range plan.Blocked {
		rows = append(rows, []string{"blocked", item.Name, item.Path, strconv.Itoa(item.Files), formatBytes(item.Bytes), item.Reason})
	}
	if len(rows) == 0 {
		fmt.Fprintln(w, "\nNo tracked assets can be evicted.")
		return
	}
	fmt.Fprintln(w)
	renderDataTable(w, []dataTableColumn{
		{Title: "Action"},
		{Title: "Asset"},
		{Title: "Local path"},
		{Title: "Files", Align: dataTableAlignRight},
		{Title: "Size", Align: dataTableAlignRight},
		{Title: "Reason"},
	}, rows)
	if dryRun && len(plan.Evict) > 0 {
		fmt.Fprintln(w)
		fmt.Fprintln(w, "Run `fugue data evict --confirm` to delete the safe local asset paths.")
	}
}

func renderDataWorkspace(c *CLI, workspace model.DataWorkspace) error {
	if c.wantsJSON() {
		return c.writeJSON(map[string]any{"workspace": workspace})
	}
	renderDataKeyValueTable(c.stdout, [][]string{
		{"Data workspace", workspace.Name},
		{"Backend", workspace.StorageBackendID},
		{"Used", formatBytes(workspace.UsedBytes)},
	})
	return nil
}

func newDataProgressRenderer(w io.Writer, enabled bool, label string, total int64) *dataProgressRenderer {
	return &dataProgressRenderer{w: w, enabled: enabled, label: label, total: total, start: time.Now()}
}

func (p *dataProgressRenderer) advance(delta int64) {
	if p == nil || !p.enabled || delta == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.finished {
		return
	}
	p.done += delta
	if p.done < 0 {
		p.done = 0
	}
	if p.total > 0 && p.done > p.total {
		p.done = p.total
	}
	now := time.Now()
	if p.start.IsZero() {
		p.start = now
	}
	if !p.last.IsZero() && now.Sub(p.last) < 500*time.Millisecond && (p.total <= 0 || p.done < p.total) {
		return
	}
	p.last = now
	final := p.total > 0 && p.done >= p.total
	p.writeLineLocked(p.renderLocked(now), final)
	if final {
		p.finished = true
	}
}

func (p *dataProgressRenderer) finish() {
	if p == nil || !p.enabled {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.finished {
		return
	}
	if p.total > 0 {
		p.done = p.total
	}
	if p.done == 0 && p.total <= 0 && !p.lineActive {
		return
	}
	now := time.Now()
	p.last = now
	p.writeLineLocked(p.renderLocked(now), true)
	p.finished = true
}

func (p *dataProgressRenderer) renderLocked(now time.Time) string {
	elapsed := now.Sub(p.start)
	if elapsed < time.Second {
		elapsed = time.Second
	}
	rate := float64(p.done) / elapsed.Seconds()
	rateText := formatBytes(int64(rate)) + "/s"
	if p.total <= 0 {
		return fmt.Sprintf("%s  %s  %s  elapsed %s", p.label, formatBytes(p.done), rateText, formatProgressDuration(elapsed))
	}
	percent := float64(p.done) / float64(p.total) * 100
	if percent > 100 {
		percent = 100
	}
	eta := "ETA --"
	if p.done >= p.total {
		eta = "ETA 0s"
	} else if rate > 0 {
		remaining := float64(p.total-p.done) / rate
		eta = "ETA " + formatProgressDuration(time.Duration(remaining*float64(time.Second)))
	}
	return fmt.Sprintf("%s  %s  %5.1f%%  %s/%s  %s  %s", p.label, dataProgressBar(percent, 20), percent, formatBytes(p.done), formatBytes(p.total), rateText, eta)
}

func (p *dataProgressRenderer) writeLineLocked(line string, final bool) {
	width := dataDisplayWidth(line)
	padding := ""
	if p.lastWidth > width {
		padding = strings.Repeat(" ", p.lastWidth-width)
	}
	if p.lineActive || !final {
		fmt.Fprint(p.w, "\r")
	}
	fmt.Fprint(p.w, line, padding)
	if final {
		fmt.Fprint(p.w, "\n")
		p.lineActive = false
		p.lastWidth = 0
		return
	}
	p.lineActive = true
	p.lastWidth = width
}

func dataProgressBar(percent float64, width int) string {
	if width <= 0 {
		width = 20
	}
	if percent < 0 {
		percent = 0
	}
	if percent > 100 {
		percent = 100
	}
	units := int(percent / 100 * float64(width*8))
	if percent > 0 && units == 0 {
		units = 1
	}
	if units > width*8 {
		units = width * 8
	}
	full := units / 8
	partial := units % 8
	bar := strings.Repeat("█", full)
	if partial > 0 && full < width {
		partials := []string{"▏", "▎", "▍", "▌", "▋", "▊", "▉"}
		bar += partials[partial-1]
		full++
	}
	return bar + strings.Repeat("░", width-full)
}

func renderDataTable(w io.Writer, columns []dataTableColumn, rows [][]string) {
	if len(columns) == 0 {
		return
	}
	widths := make([]int, len(columns))
	headers := make([]string, len(columns))
	for idx, column := range columns {
		headers[idx] = dataTableCell(column.Title)
		widths[idx] = dataDisplayWidth(headers[idx])
	}
	cells := make([][]string, 0, len(rows))
	for _, row := range rows {
		clean := make([]string, len(columns))
		for idx := range columns {
			if idx < len(row) {
				clean[idx] = dataTableCell(row[idx])
			}
			if width := dataDisplayWidth(clean[idx]); width > widths[idx] {
				widths[idx] = width
			}
		}
		cells = append(cells, clean)
	}
	renderDataTableBorder(w, "┌", "┬", "┐", widths)
	renderDataTableRow(w, columns, headers, widths)
	renderDataTableBorder(w, "├", "┼", "┤", widths)
	for _, row := range cells {
		renderDataTableRow(w, columns, row, widths)
	}
	renderDataTableBorder(w, "└", "┴", "┘", widths)
}

func renderDataKeyValueTable(w io.Writer, rows [][]string) {
	renderDataTable(w, []dataTableColumn{
		{Title: "Field"},
		{Title: "Value"},
	}, rows)
}

func renderDataAssetsTable(w io.Writer, assets []model.DataAsset) {
	rows := make([][]string, 0, len(assets))
	for _, asset := range assets {
		rows = append(rows, []string{asset.Name, asset.Path})
	}
	renderDataTable(w, []dataTableColumn{
		{Title: "Asset"},
		{Title: "Local path"},
	}, rows)
}

func renderDataWorkspaceAssetsTable(w io.Writer, assets []model.DataAsset, manifest model.DataManifest) {
	statsByAsset := manifestStatsByAsset(manifest)
	rows := make([][]string, 0, len(assets))
	for _, asset := range assets {
		stats := statsByAsset[asset.Name]
		rows = append(rows, []string{asset.Name, asset.Path, fmt.Sprintf("%d", stats.Files), formatBytes(stats.Bytes)})
	}
	renderDataTable(w, []dataTableColumn{
		{Title: "Asset"},
		{Title: "Local path"},
		{Title: "Files", Align: dataTableAlignRight},
		{Title: "Latest size", Align: dataTableAlignRight},
	}, rows)
}

func renderDataTableBorder(w io.Writer, left, middle, right string, widths []int) {
	fmt.Fprint(w, left)
	for idx, width := range widths {
		if idx > 0 {
			fmt.Fprint(w, middle)
		}
		fmt.Fprint(w, strings.Repeat("─", width+2))
	}
	fmt.Fprintln(w, right)
}

func renderDataTableRow(w io.Writer, columns []dataTableColumn, row []string, widths []int) {
	fmt.Fprint(w, "│")
	for idx := range columns {
		value := ""
		if idx < len(row) {
			value = row[idx]
		}
		fmt.Fprintf(w, " %s │", dataTablePad(value, widths[idx], columns[idx].Align))
	}
	fmt.Fprintln(w)
}

func dataTablePad(value string, width int, align dataTableAlign) string {
	padding := width - dataDisplayWidth(value)
	if padding <= 0 {
		return value
	}
	if align == dataTableAlignRight {
		return strings.Repeat(" ", padding) + value
	}
	return value + strings.Repeat(" ", padding)
}

func dataTableCell(value string) string {
	value = strings.NewReplacer("\r", " ", "\n", " ", "\t", "    ").Replace(strings.TrimSpace(value))
	if value == "" {
		return "-"
	}
	return value
}

func dataDisplayWidth(value string) int {
	width := 0
	for _, r := range value {
		switch {
		case r == '\t':
			width += 4
		case r == '\r' || r == '\n' || r < 0x20:
		case dataRuneIsWide(r):
			width += 2
		default:
			width++
		}
	}
	return width
}

func dataRuneIsWide(r rune) bool {
	return r >= 0x1100 && (r <= 0x115f ||
		r == 0x2329 || r == 0x232a ||
		(r >= 0x2e80 && r <= 0xa4cf) ||
		(r >= 0xac00 && r <= 0xd7a3) ||
		(r >= 0xf900 && r <= 0xfaff) ||
		(r >= 0xfe10 && r <= 0xfe19) ||
		(r >= 0xfe30 && r <= 0xfe6f) ||
		(r >= 0xff00 && r <= 0xff60) ||
		(r >= 0xffe0 && r <= 0xffe6))
}

func formatProgressDuration(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	d = d.Round(time.Second)
	totalSeconds := int64(d / time.Second)
	hours := totalSeconds / 3600
	minutes := (totalSeconds % 3600) / 60
	seconds := totalSeconds % 60
	if hours > 0 {
		return fmt.Sprintf("%dh%02dm", hours, minutes)
	}
	if minutes > 0 {
		return fmt.Sprintf("%dm%02ds", minutes, seconds)
	}
	return fmt.Sprintf("%ds", seconds)
}

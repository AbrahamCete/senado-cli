package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/AbrahamCete/senado-cli/internal/senado"
)

// sanitizeText removes ANSI escape sequences (CSI/OSC/ESC), ASCII/C1 control chars,
// Unicode BiDi overrides/isolates/marks, and Unicode line/paragraph separators.
func sanitizeText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	runes := []rune(s)
	for i := 0; i < len(runes); i++ {
		r := runes[i]
		if r == 0x1b {
			if i+1 < len(runes) {
				next := runes[i+1]
				if next == '[' {
					i += 2
					for i < len(runes) && (runes[i] < 0x40 || runes[i] > 0x7e) {
						i++
					}
					continue
				}
				if next == ']' {
					i += 2
					for i < len(runes) {
						if runes[i] == 0x07 {
							break
						}
						if runes[i] == 0x1b && i+1 < len(runes) && runes[i+1] == '\\' {
							i++
							break
						}
						i++
					}
					continue
				}
				i++
			}
			continue
		}
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			if r == '\t' || r == '\n' || r == '\r' {
				b.WriteByte(' ')
			}
			continue
		}
		if r == 0x061c || r == 0x200e || r == 0x200f ||
			(r >= 0x202a && r <= 0x202e) ||
			(r >= 0x2066 && r <= 0x2069) ||
			r == 0x2028 || r == 0x2029 {
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// writeContext writes data to w while honoring ctx cancellation so a CLI
// command blocked on an unread stdout/stderr pipe terminates promptly on SIGTERM/SIGINT.
func writeContext(ctx context.Context, w io.Writer, data []byte) error {
	if ctx == nil || ctx.Done() == nil {
		_, err := w.Write(data)
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	errCh := make(chan error, 1)
	go func() {
		_, err := w.Write(data)
		errCh <- err
	}()
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func writeJSON(ctx context.Context, w io.Writer, v any) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return err
	}
	return writeContext(ctx, w, escapeJSONDisplayControls(buf.Bytes()))
}

func fallbackDash(s string) string {
	c := sanitizeText(strings.TrimSpace(s))
	if c == "" {
		return "-"
	}
	return c
}

func formatOptInt(v *int) string {
	if v == nil {
		return "-"
	}
	return strconv.Itoa(*v)
}

func truncate(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	if max <= 1 {
		return string(r[:max])
	}
	return string(r[:max-1]) + "…"
}

func writeAttributionFooter(buf *bytes.Buffer, source, license string) {
	fmt.Fprintf(buf, "Source: %s\n", sanitizeText(source))
	if license != "" {
		fmt.Fprintf(buf, "License: %s\n", sanitizeText(license))
	}
}

func formatPartyCount(g senado.ParliamentaryGroup) string {
	if !g.PartiesPresent && len(g.Parties) == 0 {
		return "-"
	}
	return strconv.Itoa(len(g.Parties))
}

func renderGroupsHuman(ctx context.Context, w io.Writer, res *senado.GroupsResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Senado de España — Parliamentary Groups (Legislature %d): %d of %d\n",
		res.Legislature, res.Count, res.TotalInDataset)
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	if len(res.Groups) == 0 {
		fmt.Fprintln(&buf, "No parliamentary groups match the current filter.")
		writeAttributionFooter(&buf, res.Source, res.License)
		return writeContext(ctx, w, buf.Bytes())
	}
	fmt.Fprintf(&buf, "%-8s  %-6s  %-7s  %s\n", "ACRONYM", "TOTAL", "PARTIES", "NAME")
	for _, g := range res.Groups {
		fmt.Fprintf(&buf, "%-8s  %-6s  %-7s  %s\n",
			truncate(fallbackDash(g.Acronym), 8),
			truncate(formatOptInt(g.TotalSenators), 6),
			truncate(formatPartyCount(g), 7),
			fallbackDash(g.Name),
		)
	}
	writeAttributionFooter(&buf, res.Source, res.License)
	return writeContext(ctx, w, buf.Bytes())
}

func renderOrganigramaHuman(ctx context.Context, w io.Writer, res *senado.OrganigramaResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Senado de España — Organigrama: showing %d of %d matching (dataset total: %d)\n",
		res.Count, res.TotalMatching, res.TotalInDataset)
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	if len(res.Units) == 0 {
		fmt.Fprintln(&buf, "No organizational units match the current filter.")
		writeAttributionFooter(&buf, res.Source, res.License)
		return writeContext(ctx, w, buf.Bytes())
	}
	fmt.Fprintf(&buf, "%-5s  %-10s  %-14s  %s\n", "LEVEL", "CODE", "TYPE", "NAME")
	for _, u := range res.Units {
		name := u.OfficialName
		if name == "" {
			name = u.Name
		}
		fmt.Fprintf(&buf, "%-5s  %-10s  %-14s  %s\n",
			truncate(formatOptInt(u.Level), 5),
			truncate(fallbackDash(u.Code), 10),
			truncate(fallbackDash(u.UnitType), 14),
			fallbackDash(name),
		)
	}
	writeAttributionFooter(&buf, res.Source, res.License)
	return writeContext(ctx, w, buf.Bytes())
}

func renderCommitteesHuman(ctx context.Context, w io.Writer, res *senado.CommitteesResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Senado de España — Committees (Legislature %d): showing %d of %d matching (dataset total: %d)\n",
		res.Legislature, res.Count, res.TotalMatching, res.TotalInDataset)
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	if len(res.Committees) == 0 {
		fmt.Fprintln(&buf, "No committees match the current filter.")
		writeAttributionFooter(&buf, res.Source, res.License)
		return writeContext(ctx, w, buf.Bytes())
	}
	fmt.Fprintf(&buf, "%-10s  %-22s  %s\n", "CODE", "SHORT NAME", "NAME")
	for _, c := range res.Committees {
		fmt.Fprintf(&buf, "%-10s  %-22s  %s\n",
			truncate(fallbackDash(c.Code), 10),
			truncate(fallbackDash(c.ShortName), 22),
			fallbackDash(c.Name),
		)
	}
	writeAttributionFooter(&buf, res.Source, res.License)
	return writeContext(ctx, w, buf.Bytes())
}

func renderInitiativesHuman(ctx context.Context, w io.Writer, res *senado.InitiativesResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Senado de España — Legislative Initiatives (Legislature %d): showing %d of %d matching (dataset total: %d)\n",
		res.Legislature, res.Count, res.TotalMatching, res.TotalInDataset)
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	if len(res.Initiatives) == 0 {
		fmt.Fprintln(&buf, "No legislative initiatives match the current filter.")
		writeAttributionFooter(&buf, res.Source, res.License)
		return writeContext(ctx, w, buf.Bytes())
	}
	fmt.Fprintf(&buf, "%-6s  %-10s  %s\n", "TYPE", "NUMBER", "TITLE")
	for _, it := range res.Initiatives {
		fmt.Fprintf(&buf, "%-6s  %-10s  %s\n",
			truncate(fallbackDash(it.ExpedientType), 6),
			truncate(fallbackDash(it.ExpedientNumber), 10),
			fallbackDash(it.Title),
		)
	}
	writeAttributionFooter(&buf, res.Source, res.License)
	return writeContext(ctx, w, buf.Bytes())
}

func renderSenatorsHuman(ctx context.Context, w io.Writer, res *senado.SenatorsResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Senado de España — Historical Senators (since 1977): showing %d of %d matching (dataset total: %d)\n",
		res.Count, res.TotalMatching, res.TotalInDataset)
	hasShifted := false
	for _, s := range res.Senators {
		if s.GroupColumnsShifted {
			hasShifted = true
			break
		}
	}
	if hasShifted {
		fmt.Fprintln(&buf, "Note: Shifted upstream XML group columns detected on one or more rows; showing reliable group name where available (raw columns preserved in JSON).")
	}
	if res.Party != "" {
		for _, note := range res.Notes {
			if strings.Contains(note, "--party") {
				fmt.Fprintf(&buf, "Note: %s\n", sanitizeText(note))
			}
		}
	}
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	if len(res.Senators) == 0 {
		fmt.Fprintln(&buf, "No senators match the current filter.")
		writeAttributionFooter(&buf, res.Source, res.License)
		return writeContext(ctx, w, buf.Bytes())
	}
	fmt.Fprintf(&buf, "%-6s  %-10s  %-26s  %s\n", "LEGIS", "GROUP", "ORIGIN", "NAME")
	for _, s := range res.Senators {
		var grp string
		if s.GroupColumnsShifted {
			grp = s.GroupName
		} else {
			grp = s.GroupAcronym
			if grp == "" {
				grp = s.GroupName
			}
		}
		origin := s.OriginPlace
		if origin == "" {
			origin = s.OriginLabel
		}
		fmt.Fprintf(&buf, "%-6s  %-10s  %-26s  %s\n",
			truncate(fallbackDash(s.Legislature), 6),
			truncate(fallbackDash(grp), 10),
			truncate(fallbackDash(origin), 26),
			fallbackDash(s.FullName),
		)
	}
	writeAttributionFooter(&buf, res.Source, res.License)
	return writeContext(ctx, w, buf.Bytes())
}

func renderSessionsHuman(ctx context.Context, w io.Writer, res *senado.SessionsResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Senado de España — Plenary Sessions (Legislature %d): showing %d of %d matching (dataset total: %d)\n",
		res.Legislature, res.Count, res.TotalMatching, res.TotalInDataset)
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	if len(res.Sessions) == 0 {
		fmt.Fprintln(&buf, "No plenary sessions match the current filter.")
		writeAttributionFooter(&buf, res.Source, res.License)
		return writeContext(ctx, w, buf.Bytes())
	}
	fmt.Fprintf(&buf, "%-4s  %-10s  %-5s  %s\n", "NO.", "DATE", "TIME", "TITLE")
	for _, s := range res.Sessions {
		fmt.Fprintf(&buf, "%-4s  %-10s  %-5s  %s\n",
			truncate(formatOptInt(s.SessionNumber), 4),
			truncate(fallbackDash(s.StartDate), 10),
			truncate(fallbackDash(s.StartTime), 5),
			fallbackDash(s.Title),
		)
	}
	writeAttributionFooter(&buf, res.Source, res.License)
	return writeContext(ctx, w, buf.Bytes())
}

func renderAgendaHuman(ctx context.Context, w io.Writer, res *senado.AgendaResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Senado de España — Parliamentary Agenda: showing %d of %d matching (dataset total: %d)\n",
		res.Count, res.TotalMatching, res.TotalInDataset)
	if res.ReportDate != "" {
		fmt.Fprintf(&buf, "Report date: %s\n", sanitizeText(res.ReportDate))
	}
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	if len(res.Entries) == 0 {
		fmt.Fprintln(&buf, "No agenda entries match the current filter.")
		writeAttributionFooter(&buf, res.Source, res.License)
		return writeContext(ctx, w, buf.Bytes())
	}
	fmt.Fprintf(&buf, "%-10s  %-5s  %-24s  %s\n", "DATE", "START", "SENATOR", "ACTIVITY")
	for _, e := range res.Entries {
		fmt.Fprintf(&buf, "%-10s  %-5s  %-24s  %s\n",
			truncate(fallbackDash(e.Date), 10),
			truncate(fallbackDash(e.StartTime), 5),
			truncate(fallbackDash(e.FullName), 24),
			fallbackDash(e.Activity),
		)
	}
	writeAttributionFooter(&buf, res.Source, res.License)
	return writeContext(ctx, w, buf.Bytes())
}

func renderHemicicloHuman(ctx context.Context, w io.Writer, res *senado.HemicicloResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Senado de España — Current Hemiciclo (Legislature %s): showing %d of %d matching (dataset total: %d)\n",
		fallbackDash(res.Legislature), res.Count, res.TotalMatching, res.TotalInDataset)
	if res.ReportDate != "" {
		fmt.Fprintf(&buf, "Report date: %s\n", sanitizeText(res.ReportDate))
	}
	for _, note := range res.Notes {
		if strings.Contains(note, "fewer than") {
			fmt.Fprintf(&buf, "Note: %s\n", sanitizeText(note))
		}
	}
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	if len(res.Seats) == 0 {
		fmt.Fprintln(&buf, "No hemiciclo seats match the current filter.")
		writeAttributionFooter(&buf, res.Source, res.License)
		return writeContext(ctx, w, buf.Bytes())
	}
	fmt.Fprintf(&buf, "%-5s  %-14s  %-18s  %s\n", "SEAT", "PARTY", "CONSTITUENCY", "SENATOR")
	for _, s := range res.Seats {
		fmt.Fprintf(&buf, "%-5s  %-14s  %-18s  %s\n",
			truncate(fallbackDash(s.SeatNumber), 5),
			truncate(fallbackDash(s.Party), 14),
			truncate(fallbackDash(s.Constituency), 18),
			fallbackDash(s.FullName),
		)
	}
	writeAttributionFooter(&buf, res.Source, res.License)
	return writeContext(ctx, w, buf.Bytes())
}

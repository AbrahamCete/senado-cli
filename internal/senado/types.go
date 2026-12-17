package senado

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	// DefaultBaseURL is the official public Senate of Spain origin.
	DefaultBaseURL = "https://www.senado.es"

	// PathOpenData is the official Senado Open Data XML servlet path.
	PathOpenData = "/web/ficopendataservlet"

	// DefaultLegislature is the current XV Legislature of Spain's Cortes Generales.
	DefaultLegislature = 15

	// MinLegislature and MaxLegislature bound valid legislature query parameters.
	MinLegislature = 1
	MaxLegislature = 20

	// Dataset tipoFich codes verified on www.senado.es/web/ficopendataservlet.
	TipoFichGroups      = 4
	TipoFichOrganigrama = 5
	TipoFichCommittees  = 7
	TipoFichInitiatives = 9
	TipoFichSenators    = 10
	TipoFichSessions    = 14
	TipoFichAgenda      = 19
	TipoFichHemiciclo   = 20

	// Attribution and source metadata (CC-BY 4.0).
	LicenseURL         = "https://creativecommons.org/licenses/by/4.0/"
	LicenseAttribution = "Senado de España — Open Data (CC-BY 4.0: https://creativecommons.org/licenses/by/4.0/); official XML normalized and optionally filtered by senado-cli"
	SourceGroups       = "Senado de España — Parliamentary Groups & Parties (https://www.senado.es/web/ficopendataservlet?tipoFich=4, CC-BY 4.0: https://creativecommons.org/licenses/by/4.0/)"
	SourceOrganigrama  = "Senado de España — Organizational Chart (https://www.senado.es/web/ficopendataservlet?tipoFich=5, CC-BY 4.0: https://creativecommons.org/licenses/by/4.0/)"
	SourceCommittees   = "Senado de España — Committees (https://www.senado.es/web/ficopendataservlet?tipoFich=7, CC-BY 4.0: https://creativecommons.org/licenses/by/4.0/)"
	SourceInitiatives  = "Senado de España — Legislative Initiatives (https://www.senado.es/web/ficopendataservlet?tipoFich=9, CC-BY 4.0: https://creativecommons.org/licenses/by/4.0/)"
	SourceSenators     = "Senado de España — Historical Senators since 1977 (https://www.senado.es/web/ficopendataservlet?tipoFich=10, CC-BY 4.0: https://creativecommons.org/licenses/by/4.0/)"
	SourceSessions     = "Senado de España — Plenary Sessions (https://www.senado.es/web/ficopendataservlet?tipoFich=14, CC-BY 4.0: https://creativecommons.org/licenses/by/4.0/)"
	SourceAgenda       = "Senado de España — Parliamentary Agenda (https://www.senado.es/web/ficopendataservlet?tipoFich=19, CC-BY 4.0: https://creativecommons.org/licenses/by/4.0/)"
	SourceHemiciclo    = "Senado de España — Current Hemiciclo Composition (https://www.senado.es/web/ficopendataservlet?tipoFich=20, CC-BY 4.0: https://creativecommons.org/licenses/by/4.0/)"

	// HistoricalSenatorsNote documents tipoFich=10 coverage and upstream column-shift quirk.
	HistoricalSenatorsNote = "Dataset tipoFich=10 contains all historical senators since 1977; filters (--legis, --group, --party, --query) are applied client-side. Some upstream records exhibit shifted origin/group XML columns (e.g. appointment text in grupoCod and numeric code in grupoSiglas); raw columns are preserved verbatim with group_columns_shifted=true and excluded from unreliable group/party matching."

	// RobotsPolicyNote documents robots.txt compliance and in-process caching.
	RobotsPolicyNote = "Honors www.senado.es robots.txt Crawl-delay: 60 via a process-shared per-origin pacer (>= 60s between uncached requests) plus an in-process read-through XML cache (10-minute TTL)."
)

// ValidationError signals invalid caller arguments or configuration (CLI exit 2, MCP -32602).
type ValidationError struct {
	Message string
}

func (e *ValidationError) Error() string { return e.Message }

// NotFoundError signals that the requested upstream resource was not found (CLI exit 3, MCP not_found).
type NotFoundError struct {
	Message string
}

func (e *NotFoundError) Error() string { return e.Message }

// CrawlDelayError signals that the required robots.txt crawl-delay exceeds the caller's remaining deadline.
type CrawlDelayError struct {
	WaitSeconds int
	Message     string
}

func (e *CrawlDelayError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("robots.txt crawl-delay wait (%ds) exceeds remaining request timeout", e.WaitSeconds)
}

func (e *CrawlDelayError) Unwrap() error { return context.DeadlineExceeded }

// UpstreamError signals network, HTTP, rate-limit, redirect, or malformed XML failures (CLI exit 1).
type UpstreamError struct {
	StatusCode int
	Blocked    bool
	RetryAfter string
	Message    string
}

func (e *UpstreamError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	if e.Blocked {
		return fmt.Sprintf("upstream rate-limited or blocked request (HTTP %d)", e.StatusCode)
	}
	return fmt.Sprintf("upstream error (HTTP %d)", e.StatusCode)
}

// --- Options ---

// GroupsOptions configures parliamentary group listing (tipoFich=4).
type GroupsOptions struct {
	Legislature int
	Query       string
}

// OrganigramaOptions configures organizational chart listing (tipoFich=5).
type OrganigramaOptions struct {
	Query    string
	UnitType string
	Level    *int
	Limit    int
}

// CommitteesOptions configures committee listing (tipoFich=7).
type CommitteesOptions struct {
	Legislature int
	Query       string
	Limit       int
}

// InitiativesOptions configures legislative initiative listing (tipoFich=9).
type InitiativesOptions struct {
	Legislature   int
	Query         string
	ExpedientType string
	Limit         int
}

// SenatorsOptions configures historical senator listing (tipoFich=10).
type SenatorsOptions struct {
	Legislature int // 0 means all legislatures since 1977
	Group       string
	Party       string
	Query       string
	Limit       int
}

// SessionsOptions configures plenary session listing (tipoFich=14).
type SessionsOptions struct {
	Legislature int
	Query       string
	From        string
	Until       string
	Limit       int
}

// AgendaOptions configures parliamentary agenda listing (tipoFich=19).
type AgendaOptions struct {
	Query   string
	Senator string
	From    string
	Until   string
	Limit   int
}

// HemicicloOptions configures current hemiciclo composition listing (tipoFich=20).
type HemicicloOptions struct {
	Party        string
	Community    string
	Constituency string
	Query        string
	Limit        int
}

// --- Result Types ---

// GroupsResult is the normalized JSON response for tipoFich=4.
type GroupsResult struct {
	Legislature    int                  `json:"legislature"`
	RetrievedAt    string               `json:"retrieved_at"`
	Cached         bool                 `json:"cached,omitempty"`
	Query          string               `json:"query,omitempty"`
	TotalInDataset int                  `json:"total_in_dataset"`
	Count          int                  `json:"count"`
	Groups         []ParliamentaryGroup `json:"groups"`
	Notes          []string             `json:"notes,omitempty"`
	Warnings       []string             `json:"warnings,omitempty"`
	License        string               `json:"license"`
	Source         string               `json:"source"`
}

// ParliamentaryGroup represents one parliamentary group in the Senate.
type ParliamentaryGroup struct {
	Code              string           `json:"code,omitempty"`
	Name              string           `json:"name,omitempty"`
	Acronym           string           `json:"acronym,omitempty"`
	WebNotes          string           `json:"web_notes,omitempty"`
	ConstitutionDate  string           `json:"constitution_date,omitempty"`
	DissolutionDate   string           `json:"dissolution_date,omitempty"`
	TotalSenators     *int             `json:"total_senators,omitempty"`
	ElectedSenators   *int             `json:"elected_senators,omitempty"`
	AppointedSenators *int             `json:"appointed_senators,omitempty"`
	Parties           []PoliticalParty `json:"parties,omitempty"`
	PartiesPresent    bool             `json:"-"`
}

// MarshalJSON preserves the distinction between an absent <listaPartidosPoliticos> element
// (omitted "parties" field) and a present-but-empty <listaPartidosPoliticos/> ("parties": []).
func (g ParliamentaryGroup) MarshalJSON() ([]byte, error) {
	if g.PartiesPresent && len(g.Parties) == 0 {
		type groupWithEmptyParties struct {
			Code              string           `json:"code,omitempty"`
			Name              string           `json:"name,omitempty"`
			Acronym           string           `json:"acronym,omitempty"`
			WebNotes          string           `json:"web_notes,omitempty"`
			ConstitutionDate  string           `json:"constitution_date,omitempty"`
			DissolutionDate   string           `json:"dissolution_date,omitempty"`
			TotalSenators     *int             `json:"total_senators,omitempty"`
			ElectedSenators   *int             `json:"elected_senators,omitempty"`
			AppointedSenators *int             `json:"appointed_senators,omitempty"`
			Parties           []PoliticalParty `json:"parties"`
		}
		return json.Marshal(groupWithEmptyParties{
			Code:              g.Code,
			Name:              g.Name,
			Acronym:           g.Acronym,
			WebNotes:          g.WebNotes,
			ConstitutionDate:  g.ConstitutionDate,
			DissolutionDate:   g.DissolutionDate,
			TotalSenators:     g.TotalSenators,
			ElectedSenators:   g.ElectedSenators,
			AppointedSenators: g.AppointedSenators,
			Parties:           []PoliticalParty{},
		})
	}
	type groupAlias ParliamentaryGroup
	return json.Marshal(groupAlias(g))
}

// PoliticalParty represents a political party inside a parliamentary group.
type PoliticalParty struct {
	Code              string `json:"code,omitempty"`
	Acronym           string `json:"acronym,omitempty"`
	Name              string `json:"name,omitempty"`
	URL               string `json:"url,omitempty"`
	TotalSenators     *int   `json:"total_senators,omitempty"`
	ElectedSenators   *int   `json:"elected_senators,omitempty"`
	AppointedSenators *int   `json:"appointed_senators,omitempty"`
}

// OrganigramaResult is the normalized JSON response for tipoFich=5.
type OrganigramaResult struct {
	RetrievedAt    string            `json:"retrieved_at"`
	Cached         bool              `json:"cached,omitempty"`
	Query          string            `json:"query,omitempty"`
	UnitType       string            `json:"unit_type,omitempty"`
	Level          *int              `json:"level,omitempty"`
	TotalInDataset int               `json:"total_in_dataset"`
	TotalMatching  int               `json:"total_matching"`
	Count          int               `json:"count"`
	Units          []OrganigramaUnit `json:"units"`
	Notes          []string          `json:"notes,omitempty"`
	Warnings       []string          `json:"warnings,omitempty"`
	License        string            `json:"license"`
	Source         string            `json:"source"`
}

// OrganigramaUnit represents one administrative/organizational unit in tipoFich=5.
type OrganigramaUnit struct {
	Level        *int   `json:"level,omitempty"`
	Code         string `json:"code,omitempty"`
	ParentCode   string `json:"parent_code,omitempty"`
	Name         string `json:"name,omitempty"`
	OfficialName string `json:"official_name,omitempty"`
	UnitType     string `json:"unit_type,omitempty"`
	Head         string `json:"head,omitempty"`
	Email        string `json:"email,omitempty"`
	Phone        string `json:"phone,omitempty"`
}

// CommitteesResult is the normalized JSON response for tipoFich=7.
type CommitteesResult struct {
	Legislature    int         `json:"legislature"`
	LegislatureXML string      `json:"legislature_xml,omitempty"`
	RetrievedAt    string      `json:"retrieved_at"`
	Cached         bool        `json:"cached,omitempty"`
	Query          string      `json:"query,omitempty"`
	TotalInDataset int         `json:"total_in_dataset"`
	TotalMatching  int         `json:"total_matching"`
	Count          int         `json:"count"`
	Committees     []Committee `json:"committees"`
	Notes          []string    `json:"notes,omitempty"`
	Warnings       []string    `json:"warnings,omitempty"`
	License        string      `json:"license"`
	Source         string      `json:"source"`
}

// Committee represents one parliamentary committee in tipoFich=7.
type Committee struct {
	Code       string `json:"code,omitempty"`
	Name       string `json:"name,omitempty"`
	ShortName  string `json:"short_name,omitempty"`
	ParentCode string `json:"parent_code,omitempty"`
	ClassCode  string `json:"class_code,omitempty"`
	Class      string `json:"class,omitempty"`
}

// InitiativesResult is the normalized JSON response for tipoFich=9.
type InitiativesResult struct {
	Legislature    int          `json:"legislature"`
	RetrievedAt    string       `json:"retrieved_at"`
	Cached         bool         `json:"cached,omitempty"`
	Query          string       `json:"query,omitempty"`
	ExpedientType  string       `json:"expedient_type,omitempty"`
	TotalInDataset int          `json:"total_in_dataset"`
	TotalMatching  int          `json:"total_matching"`
	Count          int          `json:"count"`
	Initiatives    []Initiative `json:"initiatives"`
	Notes          []string     `json:"notes,omitempty"`
	Warnings       []string     `json:"warnings,omitempty"`
	License        string       `json:"license"`
	Source         string       `json:"source"`
}

// Initiative represents one legislative initiative in tipoFich=9.
type Initiative struct {
	ExpedientType   string                `json:"expedient_type,omitempty"`
	ExpedientNumber string                `json:"expedient_number,omitempty"`
	Title           string                `json:"title,omitempty"`
	PageURL         string                `json:"page_url,omitempty"`
	Files           []InitiativeFile      `json:"files,omitempty"`
	Amendments      []InitiativeAmendment `json:"amendments,omitempty"`
	VoteFileURLs    []string              `json:"vote_file_urls,omitempty"`
}

// InitiativeFile represents an attached document reference inside <fichero>.
type InitiativeFile struct {
	URL         string `json:"url,omitempty"`
	Format      string `json:"format,omitempty"`
	Description string `json:"description,omitempty"`
	Size        string `json:"size,omitempty"`
}

// InitiativeAmendment represents an amendment list entry inside <listaEnmiendas>.
type InitiativeAmendment struct {
	Title string `json:"title,omitempty"`
	URL   string `json:"url,omitempty"`
}

// SenatorsResult is the normalized JSON response for tipoFich=10.
type SenatorsResult struct {
	Legislature    *int      `json:"legislature,omitempty"`
	Group          string    `json:"group,omitempty"`
	Party          string    `json:"party,omitempty"`
	Query          string    `json:"query,omitempty"`
	RetrievedAt    string    `json:"retrieved_at"`
	Cached         bool      `json:"cached,omitempty"`
	TotalInDataset int       `json:"total_in_dataset"`
	TotalMatching  int       `json:"total_matching"`
	Count          int       `json:"count"`
	Senators       []Senator `json:"senators"`
	Notes          []string  `json:"notes,omitempty"`
	Warnings       []string  `json:"warnings,omitempty"`
	License        string    `json:"license"`
	Source         string    `json:"source"`
}

// Senator represents one historical senator record from tipoFich=10.
type Senator struct {
	FirstName           string `json:"first_name,omitempty"`
	LastName            string `json:"last_name,omitempty"`
	FullName            string `json:"full_name,omitempty"`
	Legislature         string `json:"legislature,omitempty"`
	LastCredential      string `json:"last_credential,omitempty"`
	OriginType          string `json:"origin_type,omitempty"`
	OriginLabel         string `json:"origin_label,omitempty"`
	OriginPlace         string `json:"origin_place,omitempty"`
	GroupCode           string `json:"group_code,omitempty"`
	GroupAcronym        string `json:"group_acronym,omitempty"`
	GroupName           string `json:"group_name,omitempty"`
	GroupColumnsShifted bool   `json:"group_columns_shifted,omitempty"`
	Party               string `json:"party,omitempty"`
	PartyAcronym        string `json:"party_acronym,omitempty"`
	PartyName           string `json:"party_name,omitempty"`
}

// SessionsResult is the normalized JSON response for tipoFich=14.
type SessionsResult struct {
	Legislature    int              `json:"legislature"`
	RetrievedAt    string           `json:"retrieved_at"`
	Cached         bool             `json:"cached,omitempty"`
	Query          string           `json:"query,omitempty"`
	From           string           `json:"from,omitempty"`
	Until          string           `json:"until,omitempty"`
	TotalInDataset int              `json:"total_in_dataset"`
	TotalMatching  int              `json:"total_matching"`
	Count          int              `json:"count"`
	Sessions       []PlenarySession `json:"sessions"`
	Notes          []string         `json:"notes,omitempty"`
	Warnings       []string         `json:"warnings,omitempty"`
	License        string           `json:"license"`
	Source         string           `json:"source"`
}

// PlenarySession represents one plenary session from tipoFich=14.
type PlenarySession struct {
	Legislature   string `json:"legislature,omitempty"`
	SessionNumber *int   `json:"session_number,omitempty"`
	StartDate     string `json:"start_date,omitempty"`
	StartTime     string `json:"start_time,omitempty"`
	Title         string `json:"title,omitempty"`
	PageURL       string `json:"page_url,omitempty"`
	VotesPageURL  string `json:"votes_page_url,omitempty"`
	VotesFileURL  string `json:"votes_file_url,omitempty"`
	DetailFileURL string `json:"detail_file_url,omitempty"`
	parsedISODate string
}

// AgendaResult is the normalized JSON response for tipoFich=19.
type AgendaResult struct {
	ReportDate     string        `json:"report_date,omitempty"`
	RetrievedAt    string        `json:"retrieved_at"`
	Cached         bool          `json:"cached,omitempty"`
	Query          string        `json:"query,omitempty"`
	Senator        string        `json:"senator,omitempty"`
	From           string        `json:"from,omitempty"`
	Until          string        `json:"until,omitempty"`
	TotalInDataset int           `json:"total_in_dataset"`
	TotalMatching  int           `json:"total_matching"`
	Count          int           `json:"count"`
	Entries        []AgendaEntry `json:"entries"`
	Notes          []string      `json:"notes,omitempty"`
	Warnings       []string      `json:"warnings,omitempty"`
	License        string        `json:"license"`
	Source         string        `json:"source"`
}

// AgendaEntry represents one parliamentary agenda item from tipoFich=19.
type AgendaEntry struct {
	FirstName     string `json:"first_name,omitempty"`
	LastName      string `json:"last_name,omitempty"`
	FullName      string `json:"full_name,omitempty"`
	Activity      string `json:"activity,omitempty"`
	Date          string `json:"date,omitempty"`
	StartTime     string `json:"start_time,omitempty"`
	EndTime       string `json:"end_time,omitempty"`
	Location      string `json:"location,omitempty"`
	parsedISODate string
}

// HemicicloResult is the normalized JSON response for tipoFich=20.
type HemicicloResult struct {
	Legislature    string          `json:"legislature,omitempty"`
	ReportDate     string          `json:"report_date,omitempty"`
	RetrievedAt    string          `json:"retrieved_at"`
	Cached         bool            `json:"cached,omitempty"`
	Party          string          `json:"party,omitempty"`
	Community      string          `json:"community,omitempty"`
	Constituency   string          `json:"constituency,omitempty"`
	Query          string          `json:"query,omitempty"`
	TotalInDataset int             `json:"total_in_dataset"`
	TotalMatching  int             `json:"total_matching"`
	Count          int             `json:"count"`
	Seats          []HemicicloSeat `json:"seats"`
	Notes          []string        `json:"notes,omitempty"`
	Warnings       []string        `json:"warnings,omitempty"`
	License        string          `json:"license"`
	Source         string          `json:"source"`
}

// HemicicloSeat represents one seat in the current Senate hemiciclo (tipoFich=20).
type HemicicloSeat struct {
	SeatNumber          string `json:"seat_number,omitempty"`
	FirstName           string `json:"first_name,omitempty"`
	LastName            string `json:"last_name,omitempty"`
	FullName            string `json:"full_name,omitempty"`
	Party               string `json:"party,omitempty"`
	AppointmentDate     string `json:"appointment_date,omitempty"`
	Gender              string `json:"gender,omitempty"`
	Legislature         string `json:"legislature,omitempty"`
	Origin              string `json:"origin,omitempty"`
	Constituency        string `json:"constituency,omitempty"`
	AutonomousCommunity string `json:"autonomous_community,omitempty"`
}

// --- Validation Helpers ---

// HasControlChars reports whether s contains ASCII or C1 control characters.
func HasControlChars(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			return true
		}
	}
	return false
}

// ValidateLegislature validates a required legislature number (1..20; 0 defaults to DefaultLegislature).
func ValidateLegislature(legis int) (int, error) {
	if legis == 0 {
		return DefaultLegislature, nil
	}
	if legis < MinLegislature || legis > MaxLegislature {
		return 0, &ValidationError{Message: fmt.Sprintf("legis must be an integer between %d and %d", MinLegislature, MaxLegislature)}
	}
	return legis, nil
}

// ValidateOptionalLegislature validates an optional legislature filter (0 = all, or 1..20).
func ValidateOptionalLegislature(legis int) (int, error) {
	if legis == 0 {
		return 0, nil
	}
	if legis < MinLegislature || legis > MaxLegislature {
		return 0, &ValidationError{Message: fmt.Sprintf("legis must be an integer between %d and %d", MinLegislature, MaxLegislature)}
	}
	return legis, nil
}

// ValidateFilterText validates an optional searchable text filter pre-I/O,
// rejecting invalid UTF-8, control chars, > 256 runes, blank strings, and strings that
// fold to empty under FoldLatinSearch (such as lone combining diacritics).
func ValidateFilterText(raw, field string) (string, error) {
	if raw == "" {
		return "", nil
	}
	if !utf8.ValidString(raw) {
		return "", &ValidationError{Message: fmt.Sprintf("%s must be valid UTF-8", field)}
	}
	if utf8.RuneCountInString(raw) > 256 {
		return "", &ValidationError{Message: fmt.Sprintf("%s must not exceed 256 characters", field)}
	}
	if HasControlChars(raw) {
		return "", &ValidationError{Message: fmt.Sprintf("%s must not contain control characters", field)}
	}
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", &ValidationError{Message: fmt.Sprintf("%s must not be blank", field)}
	}
	if FoldLatinSearch(s) == "" {
		return "", &ValidationError{Message: fmt.Sprintf("%s must contain at least one searchable character", field)}
	}
	return s, nil
}

// ValidateISODate validates a strict calendar YYYY-MM-DD date pre-I/O.
func ValidateISODate(raw, field string) (string, time.Time, error) {
	if !utf8.ValidString(raw) {
		return "", time.Time{}, &ValidationError{Message: fmt.Sprintf("%s must be valid UTF-8", field)}
	}
	if utf8.RuneCountInString(raw) > 10 || HasControlChars(raw) {
		return "", time.Time{}, &ValidationError{Message: fmt.Sprintf("invalid %s: expected YYYY-MM-DD", field)}
	}
	s := strings.TrimSpace(raw)
	if len(s) != 10 {
		return "", time.Time{}, &ValidationError{Message: fmt.Sprintf("invalid %s: expected YYYY-MM-DD", field)}
	}
	t, err := time.Parse("2006-01-02", s)
	if err != nil || t.Format("2006-01-02") != s {
		return "", time.Time{}, &ValidationError{Message: fmt.Sprintf("invalid %s: expected a valid YYYY-MM-DD calendar date", field)}
	}
	return s, t.UTC(), nil
}

func validateDateRange(fromRaw, untilRaw string) (string, string, error) {
	var (
		fromNorm, untilNorm string
		fromT, untilT       time.Time
		err                 error
	)
	if fromRaw != "" {
		fromNorm, fromT, err = ValidateISODate(fromRaw, "from")
		if err != nil {
			return "", "", err
		}
	}
	if untilRaw != "" {
		untilNorm, untilT, err = ValidateISODate(untilRaw, "until")
		if err != nil {
			return "", "", err
		}
	}
	if fromNorm != "" && untilNorm != "" && fromT.After(untilT) {
		return "", "", &ValidationError{Message: fmt.Sprintf("from (%s) must not be after until (%s)", fromNorm, untilNorm)}
	}
	return fromNorm, untilNorm, nil
}

func validateLimit(limit, maxLimit int) error {
	if limit < 0 || limit > maxLimit {
		return &ValidationError{Message: fmt.Sprintf("limit must be an integer between 0 and %d", maxLimit)}
	}
	return nil
}

// ValidateGroupsOptions validates GroupsOptions pre-I/O.
func ValidateGroupsOptions(opts GroupsOptions) (GroupsOptions, error) {
	legis, err := ValidateLegislature(opts.Legislature)
	if err != nil {
		return opts, err
	}
	opts.Legislature = legis
	q, err := ValidateFilterText(opts.Query, "query")
	if err != nil {
		return opts, err
	}
	opts.Query = q
	return opts, nil
}

// ValidateOrganigramaOptions validates OrganigramaOptions pre-I/O.
func ValidateOrganigramaOptions(opts OrganigramaOptions) (OrganigramaOptions, error) {
	if err := validateLimit(opts.Limit, 5000); err != nil {
		return opts, err
	}
	q, err := ValidateFilterText(opts.Query, "query")
	if err != nil {
		return opts, err
	}
	opts.Query = q
	ut, err := ValidateFilterText(opts.UnitType, "type")
	if err != nil {
		return opts, err
	}
	opts.UnitType = ut
	if opts.Level != nil && (*opts.Level < 0 || *opts.Level > 20) {
		return opts, &ValidationError{Message: "level must be an integer between 0 and 20"}
	}
	return opts, nil
}

// ValidateCommitteesOptions validates CommitteesOptions pre-I/O.
func ValidateCommitteesOptions(opts CommitteesOptions) (CommitteesOptions, error) {
	legis, err := ValidateLegislature(opts.Legislature)
	if err != nil {
		return opts, err
	}
	opts.Legislature = legis
	if err := validateLimit(opts.Limit, 5000); err != nil {
		return opts, err
	}
	q, err := ValidateFilterText(opts.Query, "query")
	if err != nil {
		return opts, err
	}
	opts.Query = q
	return opts, nil
}

// ValidateInitiativesOptions validates InitiativesOptions pre-I/O.
func ValidateInitiativesOptions(opts InitiativesOptions) (InitiativesOptions, error) {
	legis, err := ValidateLegislature(opts.Legislature)
	if err != nil {
		return opts, err
	}
	opts.Legislature = legis
	if err := validateLimit(opts.Limit, 5000); err != nil {
		return opts, err
	}
	q, err := ValidateFilterText(opts.Query, "query")
	if err != nil {
		return opts, err
	}
	opts.Query = q
	et, err := ValidateFilterText(opts.ExpedientType, "type")
	if err != nil {
		return opts, err
	}
	opts.ExpedientType = et
	return opts, nil
}

// ValidateSenatorsOptions validates SenatorsOptions pre-I/O.
func ValidateSenatorsOptions(opts SenatorsOptions) (SenatorsOptions, error) {
	legis, err := ValidateOptionalLegislature(opts.Legislature)
	if err != nil {
		return opts, err
	}
	opts.Legislature = legis
	if err := validateLimit(opts.Limit, 5000); err != nil {
		return opts, err
	}
	if opts.Group, err = ValidateFilterText(opts.Group, "group"); err != nil {
		return opts, err
	}
	if opts.Party, err = ValidateFilterText(opts.Party, "party"); err != nil {
		return opts, err
	}
	if opts.Query, err = ValidateFilterText(opts.Query, "query"); err != nil {
		return opts, err
	}
	return opts, nil
}

// ValidateSessionsOptions validates SessionsOptions pre-I/O.
func ValidateSessionsOptions(opts SessionsOptions) (SessionsOptions, error) {
	legis, err := ValidateLegislature(opts.Legislature)
	if err != nil {
		return opts, err
	}
	opts.Legislature = legis
	if err := validateLimit(opts.Limit, 5000); err != nil {
		return opts, err
	}
	if opts.Query, err = ValidateFilterText(opts.Query, "query"); err != nil {
		return opts, err
	}
	if opts.From, opts.Until, err = validateDateRange(opts.From, opts.Until); err != nil {
		return opts, err
	}
	return opts, nil
}

// ValidateAgendaOptions validates AgendaOptions pre-I/O.
func ValidateAgendaOptions(opts AgendaOptions) (AgendaOptions, error) {
	if err := validateLimit(opts.Limit, 5000); err != nil {
		return opts, err
	}
	var err error
	if opts.Query, err = ValidateFilterText(opts.Query, "query"); err != nil {
		return opts, err
	}
	if opts.Senator, err = ValidateFilterText(opts.Senator, "senator"); err != nil {
		return opts, err
	}
	if opts.From, opts.Until, err = validateDateRange(opts.From, opts.Until); err != nil {
		return opts, err
	}
	return opts, nil
}

// ValidateHemicicloOptions validates HemicicloOptions pre-I/O.
func ValidateHemicicloOptions(opts HemicicloOptions) (HemicicloOptions, error) {
	if err := validateLimit(opts.Limit, 5000); err != nil {
		return opts, err
	}
	var err error
	if opts.Party, err = ValidateFilterText(opts.Party, "party"); err != nil {
		return opts, err
	}
	if opts.Community, err = ValidateFilterText(opts.Community, "community"); err != nil {
		return opts, err
	}
	if opts.Constituency, err = ValidateFilterText(opts.Constituency, "constituency"); err != nil {
		return opts, err
	}
	if opts.Query, err = ValidateFilterText(opts.Query, "query"); err != nil {
		return opts, err
	}
	return opts, nil
}

// ParseLegislatureNumber parses a canonical Arabic (1..20, no leading zeros) or Roman (I..XX)
// legislature identifier. Returns (0, false) for absent, padded, or unrecognized labels.
func ParseLegislatureNumber(raw string) (int, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false
	}
	if n, err := ParseStrictBase10Int(s); err == nil && n >= MinLegislature && n <= MaxLegislature {
		return n, true
	}
	for n := MinLegislature; n <= MaxLegislature; n++ {
		if strings.EqualFold(s, romanLegislature(n)) {
			return n, true
		}
	}
	return 0, false
}

// LegislatureMatches reports whether a raw XML legislature string (e.g. "15", "XV", "15 ")
// matches the requested legislature number (1..20).
func LegislatureMatches(raw string, target int) bool {
	if target < MinLegislature || target > MaxLegislature {
		return false
	}
	n, ok := ParseLegislatureNumber(raw)
	return ok && n == target
}

var romanNumerals = [...]string{
	"", "I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X",
	"XI", "XII", "XIII", "XIV", "XV", "XVI", "XVII", "XVIII", "XIX", "XX",
}

func romanLegislature(n int) string {
	if n >= 1 && n < len(romanNumerals) {
		return romanNumerals[n]
	}
	return ""
}

// FoldLatinSearch normalizes common Spanish/Latin precomposed and decomposed diacritics
// (stripping combining marks and invisible Unicode format/BiDi/zero-width runes) to ASCII
// lowercase for accent-insensitive filtering.
func FoldLatinSearch(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range strings.ToLower(s) {
		if (r >= 0x0300 && r <= 0x036f) || unicode.Is(unicode.Mn, r) || unicode.Is(unicode.Cf, r) {
			continue
		}
		if r == 0x2028 || r == 0x2029 {
			b.WriteByte(' ')
			continue
		}
		switch r {
		case 'á', 'à', 'ä', 'â', 'ã', 'å':
			b.WriteByte('a')
		case 'é', 'è', 'ë', 'ê':
			b.WriteByte('e')
		case 'í', 'ì', 'ï', 'î':
			b.WriteByte('i')
		case 'ó', 'ò', 'ö', 'ô', 'õ':
			b.WriteByte('o')
		case 'ú', 'ù', 'ü', 'û':
			b.WriteByte('u')
		case 'ñ':
			b.WriteByte('n')
		case 'ç':
			b.WriteByte('c')
		case 'ý', 'ÿ':
			b.WriteByte('y')
		default:
			if unicode.IsSpace(r) {
				b.WriteByte(' ')
			} else {
				b.WriteRune(r)
			}
		}
	}
	return strings.TrimSpace(b.String())
}

// ParseStrictBase10Int parses a strict base-10 integer (rejecting octal leading zeros,
// hex prefixes, underscores, and leading '+'). Error messages never echo raw input.
func ParseStrictBase10Int(raw string) (int, error) {
	if !utf8.ValidString(raw) {
		return 0, fmt.Errorf("invalid base-10 integer")
	}
	s := strings.TrimSpace(raw)
	if len(s) == 0 || len(s) > 20 {
		return 0, fmt.Errorf("invalid base-10 integer")
	}
	i := 0
	if s[0] == '-' {
		i = 1
		if i >= len(s) {
			return 0, fmt.Errorf("invalid base-10 integer")
		}
	}
	if s[i] == '0' && len(s) > i+1 {
		return 0, fmt.Errorf("leading zeros are not allowed in integer")
	}
	for j := i; j < len(s); j++ {
		if s[j] < '0' || s[j] > '9' {
			return 0, fmt.Errorf("invalid base-10 integer")
		}
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v < math.MinInt || v > math.MaxInt {
		return 0, fmt.Errorf("integer out of range")
	}
	return int(v), nil
}

// ParseExactJSONInt64 validates strict RFC 8259 JSON number grammar and parses an exact
// int64 without float64 precision loss, underflow-to-zero, or overflow wrap.
func ParseExactJSONInt64(trimmed []byte) (int64, error) {
	if len(trimmed) == 0 || len(trimmed) > 64 {
		return 0, fmt.Errorf("invalid integer token")
	}
	if !isStrictJSONNumber(trimmed) {
		return 0, fmt.Errorf("expected valid JSON number")
	}
	if !bytes.ContainsAny(trimmed, ".eE") {
		v, err := strconv.ParseInt(string(trimmed), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("integer out of range")
		}
		return v, nil
	}
	s := string(trimmed)
	if idx := strings.IndexAny(s, "eE"); idx >= 0 {
		exp, err := strconv.Atoi(s[idx+1:])
		if err != nil || exp > 30 || exp < -30 {
			return 0, fmt.Errorf("integer exponent out of supported range")
		}
	}
	rat, ok := new(big.Rat).SetString(s)
	if !ok {
		return 0, fmt.Errorf("invalid numeric token")
	}
	if !rat.IsInt() {
		return 0, fmt.Errorf("number is not an integer")
	}
	num := rat.Num()
	if !num.IsInt64() {
		return 0, fmt.Errorf("integer out of range")
	}
	return num.Int64(), nil
}

func isStrictJSONNumber(b []byte) bool {
	i := 0
	n := len(b)
	if i < n && b[i] == '-' {
		i++
	}
	if i >= n {
		return false
	}
	if b[i] == '0' {
		i++
	} else if b[i] >= '1' && b[i] <= '9' {
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	} else {
		return false
	}
	if i < n && b[i] == '.' {
		i++
		if i >= n || b[i] < '0' || b[i] > '9' {
			return false
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	if i < n && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < n && (b[i] == '+' || b[i] == '-') {
			i++
		}
		if i >= n || b[i] < '0' || b[i] > '9' {
			return false
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	return i == n
}

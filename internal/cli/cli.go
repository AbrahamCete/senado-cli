package cli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/AbrahamCete/senado-cli/internal/senado"
)

const defaultCommandTimeout = 90 * time.Second

// App encapsulates CLI dependencies for testable execution.
type App struct {
	Version string
	Client  *senado.Client
	Stdin   io.Reader
	Stdout  io.Writer
	Stderr  io.Writer
	RunMCP  func(ctx context.Context, client *senado.Client, in io.Reader, out io.Writer) error
}

// Run executes the CLI command and returns a stable exit code (0/1/2/3).
func (a *App) Run(ctx context.Context, args []string) int {
	if a.Client == nil {
		a.Client = senado.NewClient()
	}
	if a.Version == "" {
		a.Version = "dev"
	}

	if len(args) == 0 {
		if err := writeUsage(ctx, a.Stdout); err != nil {
			return writeError(ctx, a.Stderr, false, err)
		}
		return ExitOK
	}

	for _, arg := range args {
		if !utf8.ValidString(arg) {
			return writeError(ctx, a.Stderr, EffectiveHumanFlag(args), &senado.ValidationError{Message: "command arguments must be valid UTF-8"})
		}
	}

	cmd := args[0]
	rest := args[1:]

	switch cmd {
	case "-h", "--help":
		if len(rest) > 0 {
			return writeError(ctx, a.Stderr, EffectiveHumanFlag(rest), &senado.ValidationError{Message: fmt.Sprintf("unexpected argument for %s", cmd)})
		}
		if err := writeUsage(ctx, a.Stdout); err != nil {
			return writeError(ctx, a.Stderr, false, err)
		}
		return ExitOK
	case "help":
		return a.runHelp(ctx, rest)
	case "version", "--version":
		return a.runVersion(ctx, rest)
	case "sessions":
		return a.runSessions(ctx, rest)
	case "committees":
		return a.runCommittees(ctx, rest)
	case "initiatives":
		return a.runInitiatives(ctx, rest)
	case "senators":
		return a.runSenators(ctx, rest)
	case "groups":
		return a.runGroups(ctx, rest)
	case "agenda":
		return a.runAgenda(ctx, rest)
	case "hemiciclo":
		return a.runHemiciclo(ctx, rest)
	case "organigrama":
		return a.runOrganigrama(ctx, rest)
	case "mcp":
		return a.runMCP(ctx, rest)
	default:
		return writeError(ctx, a.Stderr, EffectiveHumanFlag(args), &senado.ValidationError{Message: "unknown command (run 'senado help' for usage)"})
	}
}

func (a *App) runHelp(ctx context.Context, args []string) int {
	if len(args) == 0 {
		if err := writeUsage(ctx, a.Stdout); err != nil {
			return writeError(ctx, a.Stderr, false, err)
		}
		return ExitOK
	}
	if len(args) > 1 {
		return writeError(ctx, a.Stderr, EffectiveHumanFlag(args), &senado.ValidationError{Message: "help accepts at most one command name"})
	}
	if strings.HasPrefix(args[0], "-") {
		return writeError(ctx, a.Stderr, EffectiveHumanFlag(args), &senado.ValidationError{Message: "unknown flag for help"})
	}
	text, ok := commandHelpText(args[0])
	if !ok {
		return writeError(ctx, a.Stderr, false, &senado.ValidationError{Message: "unknown help topic"})
	}
	if err := writeContext(ctx, a.Stdout, []byte(text)); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runVersion(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("version")
	var human bool
	fs.BoolVar(&human, "human", false, "human-readable output")
	pos, err := parseFlags(fs, args, map[string]bool{"--human": true, "-human": true}, nil, nil)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if len(pos) > 0 {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "version does not accept positional arguments"})
	}
	if human {
		line := fmt.Sprintf("senado-cli %s\n", sanitizeText(a.Version))
		if err := writeContext(ctx, a.Stdout, []byte(line)); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, map[string]string{"name": "senado-cli", "version": a.Version}); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runMCP(ctx context.Context, args []string) int {
	if len(args) > 0 {
		return writeError(ctx, a.Stderr, EffectiveHumanFlag(args), &senado.ValidationError{Message: "mcp does not accept arguments"})
	}
	if a.RunMCP == nil {
		return writeError(ctx, a.Stderr, false, fmt.Errorf("MCP server runner is not configured"))
	}
	if err := a.RunMCP(ctx, a.Client, a.Stdin, a.Stdout); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runSessions(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("sessions")
	var (
		legisRaw string
		query    string
		from     string
		until    string
		limitRaw string
		human    bool
		timeout  time.Duration
	)
	fs.StringVar(&legisRaw, "legis", strconv.Itoa(senado.DefaultLegislature), "legislature number (1..20)")
	fs.StringVar(&query, "query", "", "accent-insensitive title/date filter")
	fs.StringVar(&from, "from", "", "start date filter (YYYY-MM-DD)")
	fs.StringVar(&until, "until", "", "end date filter (YYYY-MM-DD)")
	fs.StringVar(&limitRaw, "limit", "20", "maximum sessions to return (0 for all)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--legis": true, "-legis": true,
		"--query": true, "-query": true,
		"--from": true, "-from": true,
		"--until": true, "-until": true,
		"--limit": true, "-limit": true,
		"--timeout": true, "-timeout": true,
	}
	nonEmpty := map[string]bool{"legis": true, "query": true, "from": true, "until": true, "limit": true, "timeout": true}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nonEmpty)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "sessions does not accept positional arguments"})
	}
	legis, err := senado.ParseStrictBase10Int(legisRaw)
	if err != nil || legis < senado.MinLegislature || legis > senado.MaxLegislature {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: fmt.Sprintf("invalid --legis: must be a base-10 integer between %d and %d", senado.MinLegislature, senado.MaxLegislature)})
	}
	limit, err := senado.ParseStrictBase10Int(limitRaw)
	if err != nil {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "invalid --limit: must be a base-10 integer between 0 and 5000"})
	}

	opts := senado.SessionsOptions{
		Legislature: legis,
		Query:       query,
		From:        from,
		Until:       until,
		Limit:       limit,
	}
	if _, err := senado.ValidateSessionsOptions(opts); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Sessions(reqCtx, opts)
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderSessionsHuman(ctx, a.Stdout, res); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runCommittees(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("committees")
	var (
		legisRaw string
		query    string
		limitRaw string
		human    bool
		timeout  time.Duration
	)
	fs.StringVar(&legisRaw, "legis", strconv.Itoa(senado.DefaultLegislature), "legislature number (1..20)")
	fs.StringVar(&query, "query", "", "accent-insensitive name/code filter")
	fs.StringVar(&limitRaw, "limit", "100", "maximum committees to return (0 for all)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--legis": true, "-legis": true,
		"--query": true, "-query": true,
		"--limit": true, "-limit": true,
		"--timeout": true, "-timeout": true,
	}
	nonEmpty := map[string]bool{"legis": true, "query": true, "limit": true, "timeout": true}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nonEmpty)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "committees does not accept positional arguments"})
	}
	legis, err := senado.ParseStrictBase10Int(legisRaw)
	if err != nil || legis < senado.MinLegislature || legis > senado.MaxLegislature {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: fmt.Sprintf("invalid --legis: must be a base-10 integer between %d and %d", senado.MinLegislature, senado.MaxLegislature)})
	}
	limit, err := senado.ParseStrictBase10Int(limitRaw)
	if err != nil {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "invalid --limit: must be a base-10 integer between 0 and 5000"})
	}

	opts := senado.CommitteesOptions{
		Legislature: legis,
		Query:       query,
		Limit:       limit,
	}
	if _, err := senado.ValidateCommitteesOptions(opts); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Committees(reqCtx, opts)
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderCommitteesHuman(ctx, a.Stdout, res); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runInitiatives(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("initiatives")
	var (
		legisRaw string
		query    string
		expType  string
		limitRaw string
		human    bool
		timeout  time.Duration
	)
	fs.StringVar(&legisRaw, "legis", strconv.Itoa(senado.DefaultLegislature), "legislature number (1..20)")
	fs.StringVar(&query, "query", "", "accent-insensitive title/number filter")
	fs.StringVar(&expType, "type", "", "expedient type code filter (e.g. 621)")
	fs.StringVar(&limitRaw, "limit", "20", "maximum initiatives to return (0 for all)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--legis": true, "-legis": true,
		"--query": true, "-query": true,
		"--type": true, "-type": true,
		"--limit": true, "-limit": true,
		"--timeout": true, "-timeout": true,
	}
	nonEmpty := map[string]bool{"legis": true, "query": true, "type": true, "limit": true, "timeout": true}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nonEmpty)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "initiatives does not accept positional arguments"})
	}
	legis, err := senado.ParseStrictBase10Int(legisRaw)
	if err != nil || legis < senado.MinLegislature || legis > senado.MaxLegislature {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: fmt.Sprintf("invalid --legis: must be a base-10 integer between %d and %d", senado.MinLegislature, senado.MaxLegislature)})
	}
	limit, err := senado.ParseStrictBase10Int(limitRaw)
	if err != nil {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "invalid --limit: must be a base-10 integer between 0 and 5000"})
	}

	opts := senado.InitiativesOptions{
		Legislature:   legis,
		Query:         query,
		ExpedientType: expType,
		Limit:         limit,
	}
	if _, err := senado.ValidateInitiativesOptions(opts); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Initiatives(reqCtx, opts)
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderInitiativesHuman(ctx, a.Stdout, res); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runSenators(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("senators")
	var (
		legisRaw string
		group    string
		party    string
		query    string
		limitRaw string
		human    bool
		timeout  time.Duration
	)
	fs.StringVar(&legisRaw, "legis", "", "optional legislature filter (1..20; omit for all since 1977)")
	fs.StringVar(&group, "group", "", "optional parliamentary group filter (code, acronym, or name)")
	fs.StringVar(&party, "party", "", "optional party/group filter")
	fs.StringVar(&query, "query", "", "optional accent-insensitive name/origin/group filter")
	fs.StringVar(&limitRaw, "limit", "50", "maximum senators to return (0 for all)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--legis": true, "-legis": true,
		"--group": true, "-group": true,
		"--party": true, "-party": true,
		"--query": true, "-query": true,
		"--limit": true, "-limit": true,
		"--timeout": true, "-timeout": true,
	}
	nonEmpty := map[string]bool{"legis": true, "group": true, "party": true, "query": true, "limit": true, "timeout": true}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nonEmpty)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "senators does not accept positional arguments"})
	}
	legis := 0
	if legisRaw != "" {
		l, err := senado.ParseStrictBase10Int(legisRaw)
		if err != nil || l < senado.MinLegislature || l > senado.MaxLegislature {
			return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: fmt.Sprintf("invalid --legis: must be a base-10 integer between %d and %d", senado.MinLegislature, senado.MaxLegislature)})
		}
		legis = l
	}
	limit, err := senado.ParseStrictBase10Int(limitRaw)
	if err != nil {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "invalid --limit: must be a base-10 integer between 0 and 5000"})
	}

	opts := senado.SenatorsOptions{
		Legislature: legis,
		Group:       group,
		Party:       party,
		Query:       query,
		Limit:       limit,
	}
	if _, err := senado.ValidateSenatorsOptions(opts); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Senators(reqCtx, opts)
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderSenatorsHuman(ctx, a.Stdout, res); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runGroups(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("groups")
	var (
		legisRaw string
		query    string
		human    bool
		timeout  time.Duration
	)
	fs.StringVar(&legisRaw, "legis", strconv.Itoa(senado.DefaultLegislature), "legislature number (1..20)")
	fs.StringVar(&query, "query", "", "optional accent-insensitive group or party filter")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--legis": true, "-legis": true,
		"--query": true, "-query": true,
		"--timeout": true, "-timeout": true,
	}
	nonEmpty := map[string]bool{"legis": true, "query": true, "timeout": true}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nonEmpty)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "groups does not accept positional arguments"})
	}
	legis, err := senado.ParseStrictBase10Int(legisRaw)
	if err != nil || legis < senado.MinLegislature || legis > senado.MaxLegislature {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: fmt.Sprintf("invalid --legis: must be a base-10 integer between %d and %d", senado.MinLegislature, senado.MaxLegislature)})
	}

	opts := senado.GroupsOptions{
		Legislature: legis,
		Query:       query,
	}
	if _, err := senado.ValidateGroupsOptions(opts); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Groups(reqCtx, opts)
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderGroupsHuman(ctx, a.Stdout, res); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runAgenda(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("agenda")
	var (
		query    string
		senator  string
		from     string
		until    string
		limitRaw string
		human    bool
		timeout  time.Duration
	)
	fs.StringVar(&query, "query", "", "optional accent-insensitive activity/location filter")
	fs.StringVar(&senator, "senator", "", "optional senator name filter")
	fs.StringVar(&from, "from", "", "start date filter (YYYY-MM-DD)")
	fs.StringVar(&until, "until", "", "end date filter (YYYY-MM-DD)")
	fs.StringVar(&limitRaw, "limit", "50", "maximum entries to return (0 for all)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--query": true, "-query": true,
		"--senator": true, "-senator": true,
		"--from": true, "-from": true,
		"--until": true, "-until": true,
		"--limit": true, "-limit": true,
		"--timeout": true, "-timeout": true,
	}
	nonEmpty := map[string]bool{"query": true, "senator": true, "from": true, "until": true, "limit": true, "timeout": true}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nonEmpty)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "agenda does not accept positional arguments"})
	}
	limit, err := senado.ParseStrictBase10Int(limitRaw)
	if err != nil {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "invalid --limit: must be a base-10 integer between 0 and 5000"})
	}

	opts := senado.AgendaOptions{
		Query:   query,
		Senator: senator,
		From:    from,
		Until:   until,
		Limit:   limit,
	}
	if _, err := senado.ValidateAgendaOptions(opts); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Agenda(reqCtx, opts)
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderAgendaHuman(ctx, a.Stdout, res); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runHemiciclo(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("hemiciclo")
	var (
		party        string
		community    string
		constituency string
		query        string
		limitRaw     string
		human        bool
		timeout      time.Duration
	)
	fs.StringVar(&party, "party", "", "optional political party filter")
	fs.StringVar(&community, "community", "", "optional autonomous community filter")
	fs.StringVar(&constituency, "constituency", "", "optional constituency filter")
	fs.StringVar(&query, "query", "", "optional accent-insensitive senator/party/seat filter")
	fs.StringVar(&limitRaw, "limit", "0", "maximum seats to return (0 for all)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--party": true, "-party": true,
		"--community": true, "-community": true,
		"--constituency": true, "-constituency": true,
		"--query": true, "-query": true,
		"--limit": true, "-limit": true,
		"--timeout": true, "-timeout": true,
	}
	nonEmpty := map[string]bool{"party": true, "community": true, "constituency": true, "query": true, "limit": true, "timeout": true}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nonEmpty)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "hemiciclo does not accept positional arguments"})
	}
	limit, err := senado.ParseStrictBase10Int(limitRaw)
	if err != nil {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "invalid --limit: must be a base-10 integer between 0 and 5000"})
	}

	opts := senado.HemicicloOptions{
		Party:        party,
		Community:    community,
		Constituency: constituency,
		Query:        query,
		Limit:        limit,
	}
	if _, err := senado.ValidateHemicicloOptions(opts); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Hemiciclo(reqCtx, opts)
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderHemicicloHuman(ctx, a.Stdout, res); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runOrganigrama(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("organigrama")
	var (
		query    string
		unitType string
		levelRaw string
		limitRaw string
		human    bool
		timeout  time.Duration
	)
	fs.StringVar(&query, "query", "", "optional accent-insensitive unit/head/code filter")
	fs.StringVar(&unitType, "type", "", "optional unit type filter")
	fs.StringVar(&levelRaw, "level", "", "optional hierarchy level filter (0..20)")
	fs.StringVar(&limitRaw, "limit", "100", "maximum units to return (0 for all)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--query": true, "-query": true,
		"--type": true, "-type": true,
		"--level": true, "-level": true,
		"--limit": true, "-limit": true,
		"--timeout": true, "-timeout": true,
	}
	nonEmpty := map[string]bool{"query": true, "type": true, "level": true, "limit": true, "timeout": true}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nonEmpty)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "organigrama does not accept positional arguments"})
	}
	var levelPtr *int
	if levelRaw != "" {
		lv, err := senado.ParseStrictBase10Int(levelRaw)
		if err != nil || lv < 0 || lv > 20 {
			return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "invalid --level: must be a base-10 integer between 0 and 20"})
		}
		levelPtr = &lv
	}
	limit, err := senado.ParseStrictBase10Int(limitRaw)
	if err != nil {
		return writeError(ctx, a.Stderr, human, &senado.ValidationError{Message: "invalid --limit: must be a base-10 integer between 0 and 5000"})
	}

	opts := senado.OrganigramaOptions{
		Query:    query,
		UnitType: unitType,
		Level:    levelPtr,
		Limit:    limit,
	}
	if _, err := senado.ValidateOrganigramaOptions(opts); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Organigrama(reqCtx, opts)
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderOrganigramaHuman(ctx, a.Stdout, res); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func newFlagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	return fs
}

// EffectiveHumanFlag mirrors Go's flag bool parsing (strconv.ParseBool, respecting "--")
// so parse-error and early-env-error formatting match success formatting identically.
func EffectiveHumanFlag(args []string) bool {
	human := false
	for _, tok := range args {
		if tok == "--" {
			break
		}
		if tok == "--human" || tok == "-human" {
			human = true
			continue
		}
		if strings.HasPrefix(tok, "--human=") || strings.HasPrefix(tok, "-human=") {
			idx := strings.IndexByte(tok, '=')
			if v, err := strconv.ParseBool(tok[idx+1:]); err == nil {
				human = v
			}
		}
	}
	return human
}

func flagBaseName(tok string) string {
	return strings.TrimLeft(tok, "-")
}

// parseFlags allows flags and positional arguments in any order, strictly enforces "--",
// rejects repeated scalar flags so a later value cannot conceal an invalid earlier one,
// rejects empty/whitespace values on every occurrence of nonEmptyFlags,
// and rejects option-looking tokens after value-taking flags.
func parseFlags(fs *flag.FlagSet, args []string, boolFlags, valFlags, nonEmptyFlags map[string]bool) ([]string, error) {
	var flagArgs []string
	var posArgs []string
	seenScalar := make(map[string]bool)

	for i := 0; i < len(args); i++ {
		tok := args[i]
		if tok == "--" {
			posArgs = append(posArgs, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(tok, "-") || tok == "-" {
			posArgs = append(posArgs, tok)
			continue
		}
		if tok == "-h" || tok == "--help" {
			return nil, &senado.ValidationError{Message: fmt.Sprintf("run 'senado help %s' for command usage", fs.Name())}
		}
		if eq := strings.IndexByte(tok, '='); eq >= 0 {
			namePart := tok[:eq]
			valPart := tok[eq+1:]
			if !boolFlags[namePart] && !valFlags[namePart] {
				return nil, &senado.ValidationError{Message: fmt.Sprintf("unknown flag %s", sanitizeFlagName(namePart))}
			}
			base := flagBaseName(namePart)
			if valFlags[namePart] {
				if seenScalar[base] {
					return nil, &senado.ValidationError{Message: fmt.Sprintf("flag --%s must not be specified more than once", base)}
				}
				seenScalar[base] = true
			}
			if nonEmptyFlags[base] && strings.TrimSpace(valPart) == "" {
				return nil, &senado.ValidationError{Message: fmt.Sprintf("--%s must not be empty", base)}
			}
			flagArgs = append(flagArgs, tok)
			continue
		}
		if boolFlags[tok] {
			flagArgs = append(flagArgs, tok)
			continue
		}
		if valFlags[tok] {
			base := flagBaseName(tok)
			if seenScalar[base] {
				return nil, &senado.ValidationError{Message: fmt.Sprintf("flag --%s must not be specified more than once", base)}
			}
			seenScalar[base] = true
			if i+1 >= len(args) {
				return nil, &senado.ValidationError{Message: fmt.Sprintf("flag %s requires a value", tok)}
			}
			next := args[i+1]
			if next == "--" || (strings.HasPrefix(next, "-") && next != "-") {
				return nil, &senado.ValidationError{Message: fmt.Sprintf("flag %s requires a value (pass %s=<value> for a literal leading dash)", tok, tok)}
			}
			if nonEmptyFlags[base] && strings.TrimSpace(next) == "" {
				return nil, &senado.ValidationError{Message: fmt.Sprintf("--%s must not be empty", base)}
			}
			flagArgs = append(flagArgs, tok, next)
			i++
			continue
		}
		return nil, &senado.ValidationError{Message: fmt.Sprintf("unknown flag %s", sanitizeFlagName(tok))}
	}

	if err := fs.Parse(flagArgs); err != nil {
		return nil, &senado.ValidationError{Message: "invalid flag value"}
	}
	posArgs = append(posArgs, fs.Args()...)
	return posArgs, nil
}

func sanitizeFlagName(tok string) string {
	s := sanitizeText(tok)
	r := []rune(s)
	if len(r) > 40 {
		return string(r[:40]) + "..."
	}
	return s
}

func writeUsage(ctx context.Context, w io.Writer) error {
	const usage = `senado — Spain Senate (Senado de España) Open Data CLI & read-only stdio MCP server

Usage:
  senado <command> [flags]

Commands:
  sessions                        List plenary sessions for a legislature (tipoFich=14)
  committees                      List parliamentary committees for a legislature (tipoFich=7)
  initiatives                     List legislative initiatives for a legislature (tipoFich=9)
  senators                        List historical senators since 1977 (tipoFich=10)
  groups                          List parliamentary groups & political parties (tipoFich=4)
  agenda                          List parliamentary agenda entries (tipoFich=19)
  hemiciclo                       List current hemiciclo seat composition (tipoFich=20)
  organigrama                     List Senate administrative organigrama (tipoFich=5)
  mcp                             Run read-only JSON-RPC 2.0 MCP server over stdio
  version                         Print CLI version
  help [command]                  Show general or per-command help

Common flags:
  --human                         Terminal-safe human output (default: JSON)
  --timeout <duration>            Request timeout (default: 90s)

Exit codes:
  0  Success
  1  Upstream, network, rate-limit (403/429), malformed XML, or stdout write error
  2  Invalid arguments, flags, or invalid SENADO_BASE_URL
  3  Requested upstream dataset not found (HTTP 404)
`
	return writeContext(ctx, w, []byte(usage))
}

func commandHelpText(cmd string) (string, bool) {
	switch cmd {
	case "sessions":
		return "Usage: senado sessions [--legis 15] [--query <q>] [--from YYYY-MM-DD] [--until YYYY-MM-DD] [--limit 20] [--human] [--timeout 90s]\n" +
			"Fetches plenary sessions for a legislature (1..20, default 15) from Senado Open Data (tipoFich=14, CC-BY 4.0).\n", true
	case "committees":
		return "Usage: senado committees [--legis 15] [--query <q>] [--limit 100] [--human] [--timeout 90s]\n" +
			"Fetches parliamentary committees for a legislature (1..20, default 15) from Senado Open Data (tipoFich=7, CC-BY 4.0).\n", true
	case "initiatives":
		return "Usage: senado initiatives [--legis 15] [--query <q>] [--type <code>] [--limit 20] [--human] [--timeout 90s]\n" +
			"Fetches legislative initiatives for a legislature (1..20, default 15) from Senado Open Data (tipoFich=9, CC-BY 4.0).\n", true
	case "senators":
		return "Usage: senado senators [--legis <1..20>] [--group <g>] [--party <p>] [--query <q>] [--limit 50] [--human] [--timeout 90s]\n" +
			"Fetches the historical register of all senators since 1977 (tipoFich=10, CC-BY 4.0) and applies optional client-side filters.\n", true
	case "groups":
		return "Usage: senado groups [--legis 15] [--query <q>] [--human] [--timeout 90s]\n" +
			"Fetches parliamentary groups and political parties for a legislature (1..20, default 15) from Senado Open Data (tipoFich=4, CC-BY 4.0).\n", true
	case "agenda":
		return "Usage: senado agenda [--query <q>] [--senator <name>] [--from YYYY-MM-DD] [--until YYYY-MM-DD] [--limit 50] [--human] [--timeout 90s]\n" +
			"Fetches parliamentary agenda entries from Senado Open Data (tipoFich=19, CC-BY 4.0).\n", true
	case "hemiciclo":
		return "Usage: senado hemiciclo [--party <p>] [--community <c>] [--constituency <c>] [--query <q>] [--limit 0] [--human] [--timeout 90s]\n" +
			"Fetches the current hemiciclo seat snapshot (tipoFich=20, CC-BY 4.0). Reports exact seat count verbatim without assuming 265 seats.\n", true
	case "organigrama":
		return "Usage: senado organigrama [--query <q>] [--type <t>] [--level <0..20>] [--limit 100] [--human] [--timeout 90s]\n" +
			"Fetches the Senate administrative organizational chart from Senado Open Data (tipoFich=5, CC-BY 4.0).\n", true
	case "mcp":
		return "Usage: senado mcp\nRun the strictly read-only JSON-RPC 2.0 MCP server over stdin/stdout.\n", true
	case "version":
		return "Usage: senado version [--human]\nPrint the CLI version.\n", true
	case "help":
		return "Usage: senado help [command]\nShow general usage or detailed help for one command (sessions, committees, initiatives, senators, groups, agenda, hemiciclo, organigrama, mcp, version, help).\n", true
	default:
		return "", false
	}
}

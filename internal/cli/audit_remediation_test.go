package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/AbrahamCete/senado-cli/internal/senado"
)

// M02: CLI default timeout accommodates 60s crawl-delay, and CrawlDelayError carries structured retry_after.
func TestAuditM02CLIDefaultTimeoutAndCrawlDelayRetryAfter(t *testing.T) {
	if defaultCommandTimeout <= 60*1e9 {
		t.Fatalf("defaultCommandTimeout (%v) must exceed 60s crawl-delay", defaultCommandTimeout)
	}
	var errBuf bytes.Buffer
	code := WriteError(context.Background(), &errBuf, false, &senado.CrawlDelayError{
		WaitSeconds: 58,
		Message:     "robots.txt crawl-delay wait (58s) exceeds remaining request timeout",
	})
	if code != ExitUpstream {
		t.Fatalf("expected exit 1, got %d", code)
	}
	var env cliErrorEnvelope
	if err := json.Unmarshal(errBuf.Bytes(), &env); err != nil {
		t.Fatalf("unmarshal error JSON: %v", err)
	}
	if env.Error.Code != "timeout" || env.Error.RetryAfter != "58" {
		t.Fatalf("expected code=timeout retry_after=58, got %+v", env.Error)
	}
}

// M08: Human senators output must not display numeric shifted grupoSiglas as GROUP and must surface shifted/party notes.
func TestAuditM08SenatorsHumanShiftedColumnsAndPartyNote(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`<?xml version="1.0"?><senadores1977><senador>` +
			`<nombre>María</nombre><apellidos>García</apellidos><legislatura>15</legislatura>` +
			`<procedLugar>Designado: Asamblea de Madrid</procedLugar>` +
			`<grupoCod>Designado: Asamblea de Madrid</grupoCod><grupoSiglas>800</grupoSiglas><grupoNombre>GPS</grupoNombre>` +
			`</senador></senadores1977>`))
	}))
	defer srv.Close()

	c := senado.NewClient(senado.WithBaseURL(srv.URL), senado.WithMinInterval(0), senado.WithRetryDelay(0))
	var out, errBuf bytes.Buffer
	app := &App{Version: "v0.1.0", Client: c, Stdout: &out, Stderr: &errBuf}
	if code := app.Run(context.Background(), []string{"senators", "--party", "GPS", "--human"}); code != ExitOK {
		t.Fatalf("senators human exit=%d stderr=%s", code, errBuf.String())
	}
	text := out.String()
	if strings.Contains(text, " 800 ") {
		t.Fatalf("human output displayed raw numeric shifted grupoSiglas 800 as GROUP:\n%s", text)
	}
	if !strings.Contains(text, "GPS") {
		t.Fatalf("expected GPS in human GROUP column:\n%s", text)
	}
	if !strings.Contains(strings.ToLower(text), "shifted") {
		t.Fatalf("expected shifted-columns note in human output:\n%s", text)
	}
	if !strings.Contains(text, "--party") {
		t.Fatalf("expected --party fallback note in human output:\n%s", text)
	}
}

// M10: Missing <listaPartidosPoliticos> renders "-" (unknown) in human groups output, not "0"; present-empty renders "0".
func TestAuditM10GroupsHumanMissingVsEmptyParties(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`<?xml version="1.0"?><GruposYpartidos>` +
			`<Grupo><datosCabecera><codigo>1</codigo><siglas>ABS</siglas><nombre>Absent List</nombre></datosCabecera></Grupo>` +
			`<Grupo><datosCabecera><codigo>2</codigo><siglas>EMP</siglas><nombre>Empty List</nombre></datosCabecera><listaPartidosPoliticos/></Grupo>` +
			`</GruposYpartidos>`))
	}))
	defer srv.Close()

	c := senado.NewClient(senado.WithBaseURL(srv.URL), senado.WithMinInterval(0), senado.WithRetryDelay(0))
	var out, errBuf bytes.Buffer
	app := &App{Version: "v0.1.0", Client: c, Stdout: &out, Stderr: &errBuf}
	if code := app.Run(context.Background(), []string{"groups", "--human"}); code != ExitOK {
		t.Fatalf("groups human exit=%d stderr=%s", code, errBuf.String())
	}
	lines := strings.Split(out.String(), "\n")
	var absLine, empLine string
	for _, l := range lines {
		if strings.HasPrefix(l, "ABS") {
			absLine = l
		}
		if strings.HasPrefix(l, "EMP") {
			empLine = l
		}
	}
	absFields := strings.Fields(absLine)
	empFields := strings.Fields(empLine)
	if len(absFields) < 4 || absFields[2] != "-" {
		t.Fatalf("expected absent party list row to render '-' for PARTIES (col 2), got: %q", absLine)
	}
	if len(empFields) < 4 || empFields[2] != "0" {
		t.Fatalf("expected present-empty party list row to render '0' for PARTIES (col 2), got: %q", empLine)
	}
}

// M16: Attribution (Source + CC-BY 4.0 URI + license notice) travels on ALL 8 empty human outputs too.
func TestAuditM16AttributionPresentOnAllEmptyHumanOutputs(t *testing.T) {
	srv := newCLITestServer(t)
	defer srv.Close()
	c := senado.NewClient(senado.WithBaseURL(srv.URL), senado.WithMinInterval(0), senado.WithRetryDelay(0))

	cmds := [][]string{
		{"sessions", "--legis", "15", "--query", "zzzznomatch", "--human"},
		{"committees", "--legis", "15", "--query", "zzzznomatch", "--human"},
		{"initiatives", "--legis", "15", "--query", "zzzznomatch", "--human"},
		{"senators", "--legis", "15", "--query", "zzzznomatch", "--human"},
		{"groups", "--legis", "15", "--query", "zzzznomatch", "--human"},
		{"agenda", "--query", "zzzznomatch", "--human"},
		{"hemiciclo", "--query", "zzzznomatch", "--human"},
		{"organigrama", "--query", "zzzznomatch", "--human"},
	}

	for _, args := range cmds {
		t.Run(args[0], func(t *testing.T) {
			var out, errBuf bytes.Buffer
			app := &App{Version: "v0.1.0", Client: c, Stdout: &out, Stderr: &errBuf}
			if code := app.Run(context.Background(), args); code != ExitOK {
				t.Fatalf("cmd %v exit=%d stderr=%s", args, code, errBuf.String())
			}
			txt := out.String()
			if !strings.Contains(txt, "Source:") || !strings.Contains(txt, senado.LicenseURL) {
				t.Fatalf("empty human output for %s missing Source/CC-BY 4.0 URI:\n%s", args[0], txt)
			}
			if !strings.Contains(txt, "License:") {
				t.Fatalf("empty human output for %s missing License attribution line:\n%s", args[0], txt)
			}
		})
	}
}

// L08: Long unknown flag with multi-byte UTF-8 rune at the 40-byte boundary must not split runes.
func TestAuditL08UnknownFlagDiagnosticPreservesUTF8Runes(t *testing.T) {
	// "--" (2 bytes) + 37 'a' (37 bytes) + "ñ" (2 bytes, bytes 39..40) + "z" -> splits "ñ" if sliced by byte [:40].
	longFlag := "--" + strings.Repeat("a", 37) + "ñzzzz"

	for _, human := range []bool{false, true} {
		args := []string{"groups", longFlag}
		if human {
			args = append(args, "--human")
		}
		var out, errBuf bytes.Buffer
		app := &App{Version: "v0.1.0", Client: senado.NewClient(), Stdout: &out, Stderr: &errBuf}
		code := app.Run(context.Background(), args)
		if code != ExitUsage {
			t.Fatalf("human=%v expected exit 2, got %d", human, code)
		}
		msg := errBuf.String()
		if !utf8.ValidString(msg) || strings.ContainsRune(msg, utf8.RuneError) {
			t.Fatalf("human=%v unknown flag diagnostic corrupted UTF-8 rune: %q", human, msg)
		}
	}
}

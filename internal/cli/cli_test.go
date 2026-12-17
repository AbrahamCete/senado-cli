package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/AbrahamCete/senado-cli/internal/senado"
)

func newCLITestServer(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != senado.PathOpenData {
			http.NotFound(w, r)
			return
		}
		if r.URL.Query().Get("legis") == "20" {
			http.NotFound(w, r)
			return
		}
		switch r.URL.Query().Get("tipoFich") {
		case "4":
			_, _ = w.Write([]byte("<?xml version=\"1.0\"?><GruposYpartidos><Grupo><datosCabecera><codigo>801</codigo><nombre>Grupo Popular \u009b31mRED\u202e</nombre><siglas>GPP</siglas><total>144</total></datosCabecera></Grupo></GruposYpartidos>"))
		case "5":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><Organigrama><dependencia><nivel>1</nivel><codigo>SG01</codigo><nombreOficial>Secretaría General</nombreOficial><tipoDependencia>Dirección</tipoDependencia></dependencia></Organigrama>`))
		case "7":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><listaComisiones><legislatura>15</legislatura><comision><codigo>S01</codigo><nombreBreve>Exteriores</nombreBreve><nombre>Comisión de Asuntos Exteriores</nombre></comision></listaComisiones>`))
		case "9":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><listaIniciativasLegislativas><iniciativa><tipoExpediente>621</tipoExpediente><numeroExpediente>000001</numeroExpediente><titulo>Proyecto de Ley</titulo></iniciativa></listaIniciativasLegislativas>`))
		case "10":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><senadores1977><senador><nombre>Ana</nombre><apellidos>Ruiz</apellidos><legislatura>15</legislatura><grupoSiglas>GPP</grupoSiglas><grupoNombre>Popular</grupoNombre></senador></senadores1977>`))
		case "14":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><listaSesionesPlenarias><sesionPlenaria><sesionLegislatura>15</sesionLegislatura><sesionNumero>1</sesionNumero><sesionFechaInicio>17/08/2023</sesionFechaInicio><sesionHoraInicio>10:00</sesionHoraInicio><sesionTitulo>Sesión constitutiva</sesionTitulo></sesionPlenaria></listaSesionesPlenarias>`))
		case "19":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><agendas fecha_informe="15/01/2025"><agenda><nombre>Luis</nombre><apellidos>Gómez</apellidos><actividad>Comisión</actividad><fecha_pub>20/01/2025</fecha_pub><horaini>10:00</horaini></agenda></agendas>`))
		case "20":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><hemiciclo legislatura="15" fecha_informe="15/01/2025"><escaños><escaño><número>12</número><nombre>Elena</nombre><apellidos>Díaz</apellidos><partido_político>PP</partido_político><circunscripción>Madrid</circunscripción><comunidad_autónoma>Madrid</comunidad_autónoma></escaño></escaños></hemiciclo>`))
		default:
			http.NotFound(w, r)
		}
	}))
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("broken pipe") }

func TestCLIAllCommandsJSONAndHuman(t *testing.T) {
	srv := newCLITestServer(t)
	defer srv.Close()

	client := senado.NewClient(senado.WithBaseURL(srv.URL), senado.WithMinInterval(0), senado.WithRetryDelay(0))

	commands := [][]string{
		{"sessions", "--legis", "15"},
		{"committees", "--legis", "15"},
		{"initiatives", "--legis", "15"},
		{"senators", "--legis", "15"},
		{"groups", "--legis", "15"},
		{"agenda"},
		{"hemiciclo"},
		{"organigrama"},
		{"version"},
	}

	for _, args := range commands {
		t.Run("json/"+args[0], func(t *testing.T) {
			var out, errBuf bytes.Buffer
			app := &App{Version: "v0.1.0", Client: client, Stdout: &out, Stderr: &errBuf}
			code := app.Run(context.Background(), args)
			if code != ExitOK {
				t.Fatalf("cmd %v exit=%d stderr=%s", args, code, errBuf.String())
			}
			var decoded map[string]any
			if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
				t.Fatalf("cmd %v invalid JSON: %v\n%s", args, err, out.String())
			}
			// Verify wire display controls are escaped in JSON output.
			if strings.Contains(out.String(), "\u202e") {
				t.Fatalf("raw BiDi rune leaked into JSON output: %q", out.String())
			}
		})

		t.Run("human/"+args[0], func(t *testing.T) {
			var out, errBuf bytes.Buffer
			app := &App{Version: "v0.1.0", Client: client, Stdout: &out, Stderr: &errBuf}
			hArgs := append(append([]string(nil), args...), "--human")
			code := app.Run(context.Background(), hArgs)
			if code != ExitOK {
				t.Fatalf("cmd %v exit=%d stderr=%s", hArgs, code, errBuf.String())
			}
			if strings.Contains(out.String(), "\x1b") || strings.Contains(out.String(), "\u009b") || strings.Contains(out.String(), "\u202e") {
				t.Fatalf("unsanitized ANSI/C1/BiDi leaked into human output: %q", out.String())
			}
		})
	}
}

func TestCLIValidationAndExitCodes(t *testing.T) {
	srv := newCLITestServer(t)
	defer srv.Close()
	client := senado.NewClient(senado.WithBaseURL(srv.URL), senado.WithMinInterval(0), senado.WithRetryDelay(0))

	cases := []struct {
		name     string
		args     []string
		wantCode int
	}{
		{name: "no args prints usage", args: nil, wantCode: ExitOK},
		{name: "help topic valid", args: []string{"help", "sessions"}, wantCode: ExitOK},
		{name: "help topic invalid", args: []string{"help", "bogus"}, wantCode: ExitUsage},
		{name: "unknown command", args: []string{"bogus"}, wantCode: ExitUsage},
		{name: "repeated scalar flag rejected", args: []string{"groups", "--legis", "15", "--legis", "14"}, wantCode: ExitUsage},
		{name: "empty flag value rejected", args: []string{"groups", "--query="}, wantCode: ExitUsage},
		{name: "empty-folding filter rejected", args: []string{"groups", "--query", "\u0301"}, wantCode: ExitUsage},
		{name: "option-looking value rejected", args: []string{"groups", "--query", "--human"}, wantCode: ExitUsage},
		{name: "invalid UTF-8 arg rejected", args: []string{"groups", "\xff"}, wantCode: ExitUsage},
		{name: "legis out of range", args: []string{"sessions", "--legis", "99"}, wantCode: ExitUsage},
		{name: "leading zero legis rejected", args: []string{"sessions", "--legis", "015"}, wantCode: ExitUsage},
		{name: "invalid timeout", args: []string{"groups", "--timeout", "0s"}, wantCode: ExitUsage},
		{name: "positional rejected", args: []string{"groups", "extra"}, wantCode: ExitUsage},
		{name: "mcp extra arg rejected", args: []string{"mcp", "--human"}, wantCode: ExitUsage},
		{name: "upstream 404 exits 3", args: []string{"groups", "--legis", "20"}, wantCode: ExitNotFound},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out, errBuf bytes.Buffer
			app := &App{Version: "v0.1.0", Client: client, Stdout: &out, Stderr: &errBuf}
			got := app.Run(context.Background(), tc.args)
			if got != tc.wantCode {
				t.Fatalf("args %v: got exit %d, want %d (stdout=%s stderr=%s)", tc.args, got, tc.wantCode, out.String(), errBuf.String())
			}
		})
	}

	t.Run("stdout write failure exits 1", func(t *testing.T) {
		var errBuf bytes.Buffer
		app := &App{Version: "v0.1.0", Client: client, Stdout: failingWriter{}, Stderr: &errBuf}
		if code := app.Run(context.Background(), []string{"version"}); code != ExitUpstream {
			t.Fatalf("expected exit 1 on stdout error, got %d", code)
		}
	})

	t.Run("mcp runner invoked cleanly", func(t *testing.T) {
		called := false
		app := &App{
			Version: "v0.1.0",
			Client:  client,
			Stdin:   strings.NewReader(""),
			Stdout:  io.Discard,
			Stderr:  io.Discard,
			RunMCP: func(ctx context.Context, c *senado.Client, in io.Reader, out io.Writer) error {
				called = true
				return nil
			},
		}
		if code := app.Run(context.Background(), []string{"mcp"}); code != ExitOK || !called {
			t.Fatalf("expected mcp exit 0 and called=true, got code=%d called=%v", code, called)
		}
	})
}

func TestEffectiveHumanFlag(t *testing.T) {
	if !EffectiveHumanFlag([]string{"groups", "--human"}) {
		t.Fatal("expected true")
	}
	if EffectiveHumanFlag([]string{"groups", "--human", "--human=false"}) {
		t.Fatal("expected false override")
	}
	if EffectiveHumanFlag([]string{"groups", "--", "--human"}) {
		t.Fatal("expected -- to stop flag scanning")
	}
}

func TestSanitizeText(t *testing.T) {
	in := "Safe\x1b[31mRed\x1b[0m\x1b]0;OscTitle\x07\x1b]8;;https://evil\x1b\\Link\u009bC1\u202eBiDi\u2066Iso\u2028Line"
	got := sanitizeText(in)
	if strings.ContainsAny(got, "\x1b\x07\u009b\u202e\u2066\u2028") {
		t.Fatalf("sanitizeText left unsafe control/BiDi chars: %q", got)
	}
	if got != "SafeRedLinkC1BiDiIsoLine" {
		t.Fatalf("unexpected sanitized output: %q", got)
	}
}

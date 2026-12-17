package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AbrahamCete/senado-cli/internal/senado"
)

func initLine(id string) string {
	return `{"jsonrpc":"2.0","id":` + id + `,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test-client","version":"1.0"}}}` + "\n"
}

func parseResponses(t *testing.T, raw string) []rpcResponse {
	t.Helper()
	var out []rpcResponse
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var r rpcResponse
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("invalid JSON-RPC response line %q: %v", line, err)
		}
		out = append(out, r)
	}
	return out
}

func newMCPTestServer(t *testing.T, delay time.Duration, hits *atomic.Int32) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits != nil {
			hits.Add(1)
		}
		if delay > 0 {
			select {
			case <-time.After(delay):
			case <-r.Context().Done():
				return
			}
		}
		if r.URL.Path != senado.PathOpenData {
			http.NotFound(w, r)
			return
		}
		switch r.URL.Query().Get("tipoFich") {
		case "4":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><GruposYpartidos><Grupo><datosCabecera><codigo>801</codigo><nombre>Grupo Popular</nombre><siglas>GPP</siglas><total>144</total></datosCabecera></Grupo></GruposYpartidos>`))
		case "7":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><listaComisiones><legislatura>15</legislatura><comision><codigo>S01</codigo><nombreBreve>Exteriores</nombreBreve><nombre>Comisión de Asuntos Exteriores</nombre></comision></listaComisiones>`))
		case "9":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><listaIniciativasLegislativas><iniciativa><tipoExpediente>621</tipoExpediente><numeroExpediente>000001</numeroExpediente><titulo>Proyecto de Ley</titulo></iniciativa></listaIniciativasLegislativas>`))
		case "10":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><senadores1977><senador><nombre>Ana</nombre><apellidos>Ruiz</apellidos><legislatura>15</legislatura><grupoCod>Designado: Madrid</grupoCod><grupoSiglas>800</grupoSiglas><grupoNombre>GPS</grupoNombre></senador></senadores1977>`))
		case "14":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><listaSesionesPlenarias><sesionPlenaria><sesionLegislatura>15</sesionLegislatura><sesionNumero>1</sesionNumero><sesionFechaInicio>17/08/2023</sesionFechaInicio><sesionTitulo>Sesión 1</sesionTitulo></sesionPlenaria></listaSesionesPlenarias>`))
		case "19":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><agendas fecha_informe="15/01/2025"><agenda><nombre>Luis</nombre><apellidos>Gómez</apellidos><actividad>Comisión</actividad><fecha_pub>20/01/2025</fecha_pub></agenda></agendas>`))
		default:
			http.NotFound(w, r)
		}
	}))
}

type gatedWriter struct {
	mu      sync.Mutex
	buf     bytes.Buffer
	blocked bool
	release chan struct{}
}

func newGatedWriter() *gatedWriter {
	return &gatedWriter{blocked: true, release: make(chan struct{})}
}

func (g *gatedWriter) Write(p []byte) (int, error) {
	g.mu.Lock()
	b := g.blocked
	ch := g.release
	g.mu.Unlock()
	if b {
		<-ch
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.buf.Write(p)
}

func (g *gatedWriter) Unblock() {
	g.mu.Lock()
	if g.blocked {
		g.blocked = false
		close(g.release)
	}
	g.mu.Unlock()
}

func (g *gatedWriter) String() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.buf.String()
}

func TestMCPLifecycleAndSixReadOnlyTools(t *testing.T) {
	var hits atomic.Int32
	srv := newMCPTestServer(t, 0, &hits)
	defer srv.Close()

	input := strings.Join([]string{
		initLine("1"),
		`{"jsonrpc":"2.0","id":2,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"senado_list_sessions","arguments":{"legis":15}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"senado_list_committees","arguments":{"legis":15}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"senado_list_initiatives","arguments":{"legis":15}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"senado_list_senators","arguments":{"legis":15,"group":"GPS"}}}`,
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"senado_list_groups","arguments":{"legis":15}}}`,
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"senado_list_agenda","arguments":{"senator":"Gomez"}}}`,
		// Repeat call to groups must hit in-process cache (no 7th HTTP GET).
		`{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"senado_list_groups","arguments":{"legis":15,"query":"GPP"}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	client := senado.NewClient(senado.WithBaseURL(srv.URL), senado.WithMinInterval(0), senado.WithRetryDelay(0), senado.WithCacheTTL(10*time.Minute))
	if err := ServeStdio(context.Background(), client, "v0.1.0", strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio: %v", err)
	}
	resps := parseResponses(t, out.String())
	if len(resps) != 10 {
		t.Fatalf("expected 10 responses, got %d:\n%s", len(resps), out.String())
	}

	// Verify 6 read-only tools and exact annotations.
	listBytes, _ := json.Marshal(resps[2].Result)
	var listRes struct {
		Tools []toolDefinition `json:"tools"`
	}
	if err := json.Unmarshal(listBytes, &listRes); err != nil {
		t.Fatalf("unmarshal tools/list: %v", err)
	}
	if len(listRes.Tools) != 6 {
		t.Fatalf("expected 6 tools, got %d", len(listRes.Tools))
	}
	for _, td := range listRes.Tools {
		if !td.Annotations.ReadOnlyHint || td.Annotations.DestructiveHint || !td.Annotations.IdempotentHint || !td.Annotations.OpenWorldHint {
			t.Fatalf("tool %s has incorrect read-only annotations: %+v", td.Name, td.Annotations)
		}
	}

	// Verify every tool call succeeded (no RPC error, no isError).
	for _, r := range resps {
		if r.Error != nil {
			t.Fatalf("unexpected RPC error on id %s: %+v", string(r.ID), r.Error)
		}
	}
	if hits.Load() != 6 {
		t.Fatalf("expected 6 upstream HTTP GETs (7th call cached), got %d", hits.Load())
	}
}

func TestMCPHardeningEnvelopesSurrogatesDepthAndIDs(t *testing.T) {
	var hits atomic.Int32
	srv := newMCPTestServer(t, 0, &hits)
	defer srv.Close()

	deep := strings.Repeat(`{"a":`, 70) + `1` + strings.Repeat(`}`, 70)

	input := strings.Join([]string{
		// Hybrid request/response envelopes rejected (-32600)
		`{"jsonrpc":"2.0","id":1,"method":"ping","result":{}}`,
		`{"jsonrpc":"2.0","id":2,"method":"ping","error":{"code":-32000,"message":"x"}}`,
		// Unpaired UTF-16 surrogate escapes rejected (-32700)
		`{"jsonrpc":"2.0","id":3,"method":"ping","params":{"_meta":{"x":"\uD800"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"ping","params":{"_meta":{"x":"\uDC00"}}}`,
		// Depth > 64 rejected (-32600)
		`{"jsonrpc":"2.0","id":5,"method":"ping","params":` + deep + `}`,
		// Duplicate keys rejected (-32600)
		`{"jsonrpc":"2.0","id":6,"method":"ping","params":{"_meta":{"a":1,"a":2}}}`,
		// id: null rejected (-32600)
		`{"jsonrpc":"2.0","id":null,"method":"ping"}`,
		// Valid string "null" ID must work without colliding with id: null
		`{"jsonrpc":"2.0","id":"null","method":"ping"}`,
		// Initialize + valid surrogate pair accepted + pre-I/O invalid args rejected with 0 upstream hits
		initLine("10"),
		`{"jsonrpc":"2.0","id":11,"method":"tools/list","params":{"cursor":"fabricated"}}`,
		`{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"senado_list_groups","arguments":{"legis":99}}}`,
		`{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"senado_list_groups","arguments":{"query":"\u0301"}}}`,
		`{"jsonrpc":"2.0","id":14,"method":"tools/call","params":{"name":"senado_list_groups","arguments":{"unknown":1}}}`,
		`{"jsonrpc":"2.0","id":15,"method":"tools/call","params":{"name":"senado_list_groups","arguments":{"query":null}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	client := senado.NewClient(senado.WithBaseURL(srv.URL), senado.WithMinInterval(0), senado.WithRetryDelay(0))
	if err := ServeStdio(context.Background(), client, "v0.1.0", strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio: %v", err)
	}
	resps := parseResponses(t, out.String())
	if len(resps) != 14 {
		t.Fatalf("expected 14 responses, got %d:\n%s", len(resps), out.String())
	}
	// Check error codes on rejections:
	if resps[0].Error == nil || resps[0].Error.Code != -32600 {
		t.Fatalf("hybrid result envelope expected -32600, got %+v", resps[0])
	}
	if resps[1].Error == nil || resps[1].Error.Code != -32600 {
		t.Fatalf("hybrid error envelope expected -32600, got %+v", resps[1])
	}
	if resps[2].Error == nil || resps[2].Error.Code != -32700 {
		t.Fatalf("unpaired high surrogate expected -32700, got %+v", resps[2])
	}
	if resps[3].Error == nil || resps[3].Error.Code != -32700 {
		t.Fatalf("unpaired low surrogate expected -32700, got %+v", resps[3])
	}
	if resps[4].Error == nil || resps[4].Error.Code != -32600 {
		t.Fatalf("depth-64 overflow expected -32600, got %+v", resps[4])
	}
	if resps[5].Error == nil || resps[5].Error.Code != -32600 {
		t.Fatalf("duplicate key expected -32600, got %+v", resps[5])
	}
	if resps[6].Error == nil || resps[6].Error.Code != -32600 {
		t.Fatalf("id:null expected -32600, got %+v", resps[6])
	}
	if resps[7].Error != nil || string(resps[7].ID) != `"null"` {
		t.Fatalf(`string id "null" expected success, got %+v`, resps[7])
	}
	if resps[9].Error == nil || resps[9].Error.Code != -32602 {
		t.Fatalf("fabricated cursor expected -32602, got %+v", resps[9])
	}
	if hits.Load() != 0 {
		t.Fatalf("expected 0 upstream HTTP hits on pre-I/O invalid arguments, got %d", hits.Load())
	}
}

func TestMCPUnwrittenIDCollisionAndBackpressureAndCancellation(t *testing.T) {
	t.Run("unwritten ID collision 200 vs 200.0 rejected without second GET", func(t *testing.T) {
		var hits atomic.Int32
		srv := newMCPTestServer(t, 0, &hits)
		defer srv.Close()

		pr, pw := io.Pipe()
		gw := newGatedWriter()
		client := senado.NewClient(senado.WithBaseURL(srv.URL), senado.WithMinInterval(0), senado.WithRetryDelay(0), senado.WithCacheTTL(0))
		done := make(chan error, 1)
		go func() {
			done <- serveStdio(context.Background(), client, "v0.1.0", pr, gw, serveOptions{
				toolTimeout:          1 * time.Second,
				eofDrainTimeout:      1 * time.Second,
				writeShutdownTimeout: 200 * time.Millisecond,
			})
		}()

		_, _ = io.WriteString(pw, initLine("1"))
		time.Sleep(30 * time.Millisecond)
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":200,"method":"tools/call","params":{"name":"senado_list_groups","arguments":{}}}`+"\n")
		time.Sleep(80 * time.Millisecond)
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":200.0,"method":"tools/call","params":{"name":"senado_list_groups","arguments":{}}}`+"\n")
		time.Sleep(80 * time.Millisecond)

		gw.Unblock()
		_ = pw.Close()
		if err := <-done; err != nil {
			t.Fatalf("serveStdio: %v", err)
		}
		if hits.Load() != 1 {
			t.Fatalf("expected only 1 HTTP GET, got %d", hits.Load())
		}
		sawDup := false
		for _, r := range parseResponses(t, gw.String()) {
			if string(r.ID) == "200.0" && r.Error != nil && r.Error.Code == -32600 {
				sawDup = true
			}
		}
		if !sawDup {
			t.Fatalf("expected -32600 duplicate rejection for 200.0, got:\n%s", gw.String())
		}
	})

	t.Run("queue saturation does not deadlock EOF drain", func(t *testing.T) {
		srv := newMCPTestServer(t, 0, nil)
		defer srv.Close()

		var sb strings.Builder
		sb.WriteString(initLine("1"))
		for i := 2; i <= 75; i++ {
			sb.WriteString(`{"jsonrpc":"2.0","id":` + strconv.Itoa(i) + `,"method":"tools/list"}` + "\n")
		}
		gw := newGatedWriter()
		defer gw.Unblock()

		client := senado.NewClient(senado.WithBaseURL(srv.URL), senado.WithMinInterval(0), senado.WithRetryDelay(0))
		done := make(chan error, 1)
		go func() {
			done <- serveStdio(context.Background(), client, "v0.1.0", strings.NewReader(sb.String()), gw, serveOptions{
				toolTimeout:          200 * time.Millisecond,
				eofDrainTimeout:      200 * time.Millisecond,
				writeShutdownTimeout: 100 * time.Millisecond,
			})
		}()

		select {
		case err := <-done:
			if err == nil {
				t.Fatal("expected explicit error on stalled stdout, got nil")
			}
		case <-time.After(1500 * time.Millisecond):
			t.Fatal("serveStdio deadlocked when stdout queue saturated")
		}
	})

	t.Run("client cancellation suppresses reply while deadline timeout replies explicitly", func(t *testing.T) {
		srv := newMCPTestServer(t, 300*time.Millisecond, nil)
		defer srv.Close()

		pr, pw := io.Pipe()
		var out bytes.Buffer
		client := senado.NewClient(senado.WithBaseURL(srv.URL), senado.WithMinInterval(0), senado.WithRetryDelay(0), senado.WithCacheTTL(0))
		done := make(chan error, 1)
		go func() {
			done <- serveStdio(context.Background(), client, "v0.1.0", pr, &out, serveOptions{
				toolTimeout:     120 * time.Millisecond,
				eofDrainTimeout: 1 * time.Second,
			})
		}()

		_, _ = io.WriteString(pw, initLine("1"))
		// Call 2 will be explicitly cancelled by client -> must suppress reply
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"senado_list_groups","arguments":{}}}`+"\n")
		time.Sleep(20 * time.Millisecond)
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":2,"reason":"user abort"}}`+"\n")
		// Call 3 will time out after 120ms -> must emit explicit timeout tool error
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"senado_list_sessions","arguments":{}}}`+"\n")
		time.Sleep(220 * time.Millisecond)
		_ = pw.Close()

		if err := <-done; err != nil {
			t.Fatalf("serveStdio: %v", err)
		}
		resps := parseResponses(t, out.String())
		saw2 := false
		saw3Timeout := false
		for _, r := range resps {
			if string(r.ID) == "2" {
				saw2 = true
			}
			if string(r.ID) == "3" {
				b, _ := json.Marshal(r.Result)
				if strings.Contains(string(b), `"isError":true`) && strings.Contains(string(b), `timeout`) {
					saw3Timeout = true
				}
			}
		}
		if saw2 {
			t.Fatalf("cancelled request id=2 should have suppressed reply, got:\n%s", out.String())
		}
		if !saw3Timeout {
			t.Fatalf("timed-out request id=3 expected explicit timeout error, got:\n%s", out.String())
		}
	})

	t.Run("wire frames escape C1 and BiDi and cap oversized response frames", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("<?xml version=\"1.0\"?><GruposYpartidos><Grupo><datosCabecera><codigo>1</codigo><nombre>Bad\u009b\u202e" + strings.Repeat("X", 2000) + "</nombre><siglas>G</siglas></datosCabecera></Grupo></GruposYpartidos>"))
		}))
		defer srv.Close()

		input := initLine("1") +
			"{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"bad\u009b\u202emethod\"}\n" +
			`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"senado_list_groups","arguments":{}}}` + "\n"
		var out bytes.Buffer
		client := senado.NewClient(senado.WithBaseURL(srv.URL), senado.WithMinInterval(0), senado.WithRetryDelay(0))
		if err := serveStdio(context.Background(), client, "v0.1.0", strings.NewReader(input), &out, serveOptions{
			maxResponseFrame: 512,
		}); err != nil {
			t.Fatalf("serveStdio: %v", err)
		}
		raw := out.String()
		if strings.Contains(raw, "\u009b") || strings.Contains(raw, "\u202e") {
			t.Fatalf("wire output contained unescaped C1/BiDi: %q", raw)
		}
		if !strings.Contains(raw, "response_too_large") {
			t.Fatalf("expected response_too_large fallback when frame > maxResponseFrame, got: %s", raw)
		}
	})
}

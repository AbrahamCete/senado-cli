package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AbrahamCete/senado-cli/internal/senado"
)

// H06: Escaped IDs (ASCII, DEL, C1, BiDi) must never bypass maxResponseFrame or silently drop tool replies.
func TestAuditH06BoundedWireIDsAndFinalFrameCap(t *testing.T) {
	var hits atomic.Int32
	srv := newMCPTestServer(t, 0, &hits)
	defer srv.Close()

	// Oversized ASCII, DEL, C1, and BiDi IDs all fitting inside 2 MiB input frame.
	delID := strings.Repeat("\x7f", 10000)  // expands 6x (\u007f)
	c1ID := strings.Repeat("\u009b", 10000) // expands 3x (\u009b)
	bidiID := strings.Repeat("\u202e", 10000)
	asciiID := strings.Repeat("a", 10000)

	idJSON := func(s string) string {
		b, _ := json.Marshal(s)
		return string(b)
	}

	input := strings.Join([]string{
		initLine("1"),
		`{"jsonrpc":"2.0","id":` + idJSON(asciiID) + `,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":` + idJSON(delID) + `,"method":"tools/call","params":{"name":"senado_list_groups","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":` + idJSON(c1ID) + `,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":` + idJSON(bidiID) + `,"method":"tools/call","params":{"name":"senado_list_groups","arguments":{}}}`,
		// Continued session use must still succeed.
		`{"jsonrpc":"2.0","id":99,"method":"ping"}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	client := senado.NewClient(senado.WithBaseURL(srv.URL), senado.WithMinInterval(0), senado.WithRetryDelay(0))
	if err := serveStdio(context.Background(), client, "v0.1.0", strings.NewReader(input), &out, serveOptions{
		maxResponseFrame: 2048,
		maxQueuedBytes:   8192,
	}); err != nil {
		t.Fatalf("serveStdio failed: %v", err)
	}

	if hits.Load() != 0 {
		t.Fatalf("oversized invalid IDs must cause 0 upstream GETs, got %d", hits.Load())
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 6 {
		t.Fatalf("expected 6 response frames, got %d:\n%s", len(lines), out.String())
	}
	for i, line := range lines {
		if len(line)+1 > 2048 {
			t.Fatalf("response frame %d exceeded 2048-byte cap: len=%d", i, len(line)+1)
		}
		if strings.ContainsAny(line, "\x7f\u009b\u202e") {
			t.Fatalf("response frame %d contained unescaped display control", i)
		}
	}
	resps := parseResponses(t, out.String())
	for i := 1; i <= 4; i++ {
		if resps[i].Error == nil || resps[i].Error.Code != -32600 || string(resps[i].ID) != "null" {
			t.Fatalf("oversized ID response %d expected id:null -32600 error, got %+v", i, resps[i])
		}
	}
	if resps[5].Error != nil || string(resps[5].ID) != "99" {
		t.Fatalf("continued session ping 99 expected success, got %+v", resps[5])
	}
}

func TestAuditH06ExactAndPlusOneResponseFrameBoundary(t *testing.T) {
	// Test exact vs +1 frame boundary on a real ping/tool response.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`<?xml version="1.0"?><GruposYpartidos><Grupo><datosCabecera><codigo>1</codigo><nombre>` + strings.Repeat("X", 600) + `</nombre><siglas>G</siglas></datosCabecera></Grupo></GruposYpartidos>`))
	}))
	defer srv.Close()

	// Measure normal tool response size first with a generous limit.
	measure := func(maxResp int) (string, error) {
		input := initLine("1") + `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"senado_list_groups","arguments":{}}}` + "\n"
		var out bytes.Buffer
		c := senado.NewClient(senado.WithBaseURL(srv.URL), senado.WithMinInterval(0), senado.WithRetryDelay(0), senado.WithCacheTTL(0))
		err := serveStdio(context.Background(), c, "v0.1.0", strings.NewReader(input), &out, serveOptions{
			maxResponseFrame: maxResp,
		})
		return out.String(), err
	}

	fullOut, err := measure(defaultMaxResponseFrame)
	if err != nil {
		t.Fatalf("measure full: %v", err)
	}
	fullLines := strings.Split(strings.TrimSpace(fullOut), "\n")
	if len(fullLines) != 2 {
		t.Fatalf("expected 2 lines, got %d", len(fullLines))
	}
	exactLen := len(fullLines[1]) + 1 // including newline

	// Exact limit passes full tool payload.
	exactOut, err := measure(exactLen)
	if err != nil {
		t.Fatalf("exact limit failed: %v", err)
	}
	if strings.Contains(exactOut, "response_too_large") {
		t.Fatalf("exact limit (%d bytes) should succeed without fallback", exactLen)
	}

	// Exact - 1 triggers bounded response_too_large fallback <= exactLen-1.
	overOut, err := measure(exactLen - 1)
	if err != nil {
		t.Fatalf("over limit failed: %v", err)
	}
	overLines := strings.Split(strings.TrimSpace(overOut), "\n")
	if len(overLines) != 2 || len(overLines[1])+1 > exactLen-1 {
		t.Fatalf("fallback exceeded cap %d: len=%d", exactLen-1, len(overLines[1])+1)
	}
	if !strings.Contains(overLines[1], "response_too_large") {
		t.Fatalf("expected response_too_large fallback at exact-1, got: %s", overLines[1])
	}
}

// M02: Default MCP tool timeout accommodates crawl-delay cooldown and surfaces structured retry_after on fast-fail.
func TestAuditM02MCPDefaultToolTimeoutAndCrawlDelayRetryAfter(t *testing.T) {
	if defaultToolTimeout <= 60*time.Second {
		t.Fatalf("defaultToolTimeout (%v) must exceed 60s crawl-delay", defaultToolTimeout)
	}

	srv := newMCPTestServer(t, 0, nil)
	defer srv.Close()

	// Use 60s pacer with a short 200ms MCP toolTimeout to prove structured retry_after fast-fail.
	client := senado.NewClient(senado.WithBaseURL(srv.URL))
	input := strings.Join([]string{
		initLine("1"),
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"senado_list_groups","arguments":{"legis":15}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"senado_list_committees","arguments":{"legis":15}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := serveStdio(context.Background(), client, "v0.1.0", strings.NewReader(input), &out, serveOptions{
		toolTimeout:     1 * time.Second,
		eofDrainTimeout: 2 * time.Second,
	}); err != nil {
		t.Fatalf("serveStdio: %v", err)
	}

	resps := parseResponses(t, out.String())
	if len(resps) != 3 {
		t.Fatalf("expected 3 responses, got %d:\n%s", len(resps), out.String())
	}
	// One of the two cold calls hits the shared 60s pacer fast-fail and must carry structured retry_after.
	foundRetryAfter := false
	for _, r := range resps[1:] {
		b, _ := json.Marshal(r.Result)
		var tr toolCallResult
		if err := json.Unmarshal(b, &tr); err == nil && tr.IsError && len(tr.Content) > 0 {
			if strings.Contains(tr.Content[0].Text, `"code":"timeout"`) && strings.Contains(tr.Content[0].Text, `"retry_after":"`) {
				foundRetryAfter = true
			}
		}
	}
	if !foundRetryAfter {
		t.Fatalf("expected structured timeout with retry_after on second cold call under short deadline, got:\n%s", out.String())
	}
}

// M12: Duplicate in-flight ID collision must echo id:null and keep original reservation (numeric and escaped string aliases).
func TestAuditM12CollisionReturnsNullIDForEscapedStringAlias(t *testing.T) {
	var hits atomic.Int32
	srv := newMCPTestServer(t, 80*time.Millisecond, &hits)
	defer srv.Close()

	pr, pw := io.Pipe()
	var out bytes.Buffer
	client := senado.NewClient(senado.WithBaseURL(srv.URL), senado.WithMinInterval(0), senado.WithRetryDelay(0), senado.WithCacheTTL(0))
	done := make(chan error, 1)
	go func() {
		done <- serveStdio(context.Background(), client, "v0.1.0", pr, &out, serveOptions{
			toolTimeout:     2 * time.Second,
			eofDrainTimeout: 2 * time.Second,
		})
	}()

	_, _ = io.WriteString(pw, initLine("1"))
	time.Sleep(20 * time.Millisecond)
	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":"abc","method":"tools/call","params":{"name":"senado_list_groups","arguments":{}}}`+"\n")
	time.Sleep(20 * time.Millisecond)
	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":"\u0061bc","method":"tools/call","params":{"name":"senado_list_groups","arguments":{}}}`+"\n")
	time.Sleep(150 * time.Millisecond)
	_ = pw.Close()

	if err := <-done; err != nil {
		t.Fatalf("serveStdio: %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 GET on escaped string ID collision, got %d", hits.Load())
	}
	var sawNullErr, sawOriginalOK bool
	for _, r := range parseResponses(t, out.String()) {
		if string(r.ID) == "null" && r.Error != nil && r.Error.Code == -32600 {
			sawNullErr = true
		}
		if string(r.ID) == `"abc"` && r.Error == nil {
			sawOriginalOK = true
		}
	}
	if !sawNullErr || !sawOriginalOK {
		t.Fatalf("expected id:null -32600 collision AND original \"abc\" success, got:\n%s", out.String())
	}
}

// M13: EOF drain timeout abandoning an accepted tool call must return a non-nil error (not silent exit 0).
func TestAuditM13EOFDrainAbandonmentReturnsError(t *testing.T) {
	srv := newMCPTestServer(t, 400*time.Millisecond, nil)
	defer srv.Close()

	input := initLine("1") +
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"senado_list_groups","arguments":{}}}` + "\n"
	var out bytes.Buffer
	client := senado.NewClient(senado.WithBaseURL(srv.URL), senado.WithMinInterval(0), senado.WithRetryDelay(0), senado.WithCacheTTL(0))
	err := serveStdio(context.Background(), client, "v0.1.0", strings.NewReader(input), &out, serveOptions{
		toolTimeout:          2 * time.Second,
		eofDrainTimeout:      80 * time.Millisecond,
		writeShutdownTimeout: 100 * time.Millisecond,
	})
	if err == nil {
		t.Fatalf("expected non-nil error when EOF drain abandons accepted tool call, got nil (out=%s)", out.String())
	}
}

// M14: Depth 64 accepted, depth 65 rejected even when 65th container is empty {} or [].
func TestAuditM14Depth65EmptyContainersRejectedPreIO(t *testing.T) {
	var hits atomic.Int32
	srv := newMCPTestServer(t, 0, &hits)
	defer srv.Close()

	// Envelope root = depth 1, params = depth 2, _meta value starts at depth 3.
	// 61 wrappers + innermost {} => 2 + 61 + 1 = 64 containers (must accept).
	// 62 wrappers + innermost {} or [] => 2 + 62 + 1 = 65 containers (must reject pre-I/O).
	wrapNested := func(inner string, levels int) string {
		return strings.Repeat(`{"x":`, levels) + inner + strings.Repeat(`}`, levels)
	}

	depth64Meta := wrapNested(`{}`, 61) // 1(root)+1(params)+61+1({}) = 64
	depth65Obj := wrapNested(`{}`, 62)  // 65
	depth65Arr := wrapNested(`[]`, 62)  // 65

	input := strings.Join([]string{
		initLine("1"),
		`{"jsonrpc":"2.0","id":2,"method":"ping","params":{"_meta":` + depth64Meta + `}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"senado_list_groups","_meta":` + depth65Obj + `}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"senado_list_groups","_meta":` + depth65Arr + `}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	client := senado.NewClient(senado.WithBaseURL(srv.URL), senado.WithMinInterval(0), senado.WithRetryDelay(0))
	if err := ServeStdio(context.Background(), client, "v0.1.0", strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio: %v", err)
	}
	if hits.Load() != 0 {
		t.Fatalf("depth 65 empty containers must cause 0 upstream GETs, got %d", hits.Load())
	}
	resps := parseResponses(t, out.String())
	if len(resps) != 4 {
		t.Fatalf("expected 4 responses, got %d", len(resps))
	}
	if resps[1].Error != nil {
		t.Fatalf("depth 64 empty object should be accepted, got %+v", resps[1])
	}
	if resps[2].Error == nil || resps[2].Error.Code != -32600 {
		t.Fatalf("depth 65 empty object should be rejected -32600, got %+v", resps[2])
	}
	if resps[3].Error == nil || resps[3].Error.Code != -32600 {
		t.Fatalf("depth 65 empty array should be rejected -32600, got %+v", resps[3])
	}
}

// M15: Input frame limit must be 2 MiB (matching S5).
func TestAuditM15InputFrameLimitIs2MiB(t *testing.T) {
	if maxFrameBytes != 2<<20 {
		t.Fatalf("maxFrameBytes is %d, expected 2 MiB (%d)", maxFrameBytes, 2<<20)
	}

	// Build a ping frame > 2 MiB followed by a valid ping.
	oversized := `{"jsonrpc":"2.0","id":1,"method":"ping","params":{"_meta":{"pad":"` + strings.Repeat("a", (2<<20)+100) + `"}}}` + "\n"
	valid := `{"jsonrpc":"2.0","id":2,"method":"ping"}` + "\n"

	var out bytes.Buffer
	if err := ServeStdio(context.Background(), senado.NewClient(), "v0.1.0", strings.NewReader(oversized+valid), &out); err != nil {
		t.Fatalf("ServeStdio: %v", err)
	}
	resps := parseResponses(t, out.String())
	if len(resps) != 2 {
		t.Fatalf("expected 2 responses, got %d", len(resps))
	}
	if resps[0].Error == nil || resps[0].Error.Code != -32600 {
		t.Fatalf("expected -32600 for >2 MiB input frame, got %+v", resps[0])
	}
	if resps[1].Error != nil || string(resps[1].ID) != "2" {
		t.Fatalf("expected subsequent ping to succeed, got %+v", resps[1])
	}
}

// L04: MCP error responses must omit unavailable HTTP status_code (0) and empty retry_after.
func TestAuditL04OmitUnavailableHTTPMetadata(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("legis") {
		case "15":
			// Invalid XML -> no HTTP error status!
			_, _ = w.Write([]byte(`<notvalid`))
		case "14":
			w.Header().Set("Retry-After", "60")
			w.WriteHeader(http.StatusTooManyRequests)
		}
	}))
	defer srv.Close()

	input := strings.Join([]string{
		initLine("1"),
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"senado_list_groups","arguments":{"legis":15}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"senado_list_groups","arguments":{"legis":14}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	client := senado.NewClient(senado.WithBaseURL(srv.URL), senado.WithMinInterval(0), senado.WithRetryDelay(0), senado.WithCacheTTL(0))
	if err := ServeStdio(context.Background(), client, "v0.1.0", strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio: %v", err)
	}

	byID := map[string]rpcResponse{}
	for _, r := range parseResponses(t, out.String()) {
		byID[string(r.ID)] = r
	}

	b2, _ := json.Marshal(byID["2"].Result)
	if strings.Contains(string(b2), "status_code") || strings.Contains(string(b2), "retry_after") {
		t.Fatalf("XML parse error must omit status_code and retry_after, got: %s", string(b2))
	}

	b3, _ := json.Marshal(byID["3"].Result)
	if !strings.Contains(string(b3), `\"status_code\":429`) || !strings.Contains(string(b3), `\"retry_after\":\"60\"`) {
		t.Fatalf("HTTP 429 error should include status_code 429 and retry_after 60, got: %s", string(b3))
	}
}

// L06: Misplaced top-level call fields (e.g. arguments alongside params) must be rejected pre-I/O with 0 GETs.
func TestAuditL06RejectMisplacedTopLevelCallFields(t *testing.T) {
	var hits atomic.Int32
	srv := newMCPTestServer(t, 0, &hits)
	defer srv.Close()

	input := strings.Join([]string{
		initLine("1"),
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"senado_list_groups"},"arguments":{"legis":14}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"senado_list_groups"},"arguments":{"legis":21}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	client := senado.NewClient(senado.WithBaseURL(srv.URL), senado.WithMinInterval(0), senado.WithRetryDelay(0))
	if err := ServeStdio(context.Background(), client, "v0.1.0", strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio: %v", err)
	}
	if hits.Load() != 0 {
		t.Fatalf("misplaced top-level arguments must cause 0 upstream GETs, got %d", hits.Load())
	}
	resps := parseResponses(t, out.String())
	if len(resps) != 3 || resps[1].Error == nil || resps[1].Error.Code != -32600 || resps[2].Error == nil || resps[2].Error.Code != -32600 {
		t.Fatalf("expected -32600 for misplaced top-level arguments, got:\n%s", out.String())
	}
}

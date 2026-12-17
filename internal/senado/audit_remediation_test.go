package senado

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// H01: Transparent HTTP keep-alive replay must not bypass pacing or retry budget.
func TestAuditH01NoTransparentHTTPReplay(t *testing.T) {
	var (
		mu       sync.Mutex
		arrivals []time.Time
		reqCount int
	)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			reqCount++
			n := reqCount
			arrivals = append(arrivals, time.Now())
			mu.Unlock()

			switch n {
			case 1:
				// First request succeeds (groups) to warm any connection pool.
				w.Header().Set("Content-Type", "text/xml; charset=UTF-8")
				_, _ = w.Write([]byte(sampleGroupsXML))
			case 2:
				// Second request (committees): hijack and close connection before headers.
				if hj, ok := w.(http.Hijacker); ok {
					conn, _, herr := hj.Hijack()
					if herr == nil {
						_ = conn.Close()
						return
					}
				}
				w.WriteHeader(http.StatusServiceUnavailable)
			default:
				// Retry attempt: return 503 with Retry-After: 0.
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		}),
	}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	interval := 150 * time.Millisecond
	c := NewClient(
		WithBaseURL("http://"+ln.Addr().String()),
		WithMinInterval(interval),
		WithRetryDelay(0),
		WithCacheTTL(0),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := c.Groups(ctx, GroupsOptions{Legislature: 15}); err != nil {
		t.Fatalf("warmup Groups failed: %v", err)
	}
	_, err = c.Committees(ctx, CommitteesOptions{Legislature: 15})
	if err == nil {
		t.Fatal("expected Committees to fail after disconnect + 503")
	}

	mu.Lock()
	got := append([]time.Time(nil), arrivals...)
	mu.Unlock()

	// Expect exactly 1 Groups + at most 2 Committees = 3 total arrivals (NOT 4).
	if len(got) != 3 {
		t.Fatalf("expected 3 total server arrivals (1 warmup + 2 committees attempts), got %d", len(got))
	}
	for i := 1; i < len(got); i++ {
		gap := got[i].Sub(got[i-1])
		if gap < interval-20*time.Millisecond {
			t.Fatalf("arrival gap %d->%d was %v, below minimum interval %v", i-1, i, gap, interval)
		}
	}
}

// H01 (TLS/HTTP2): Hardened transport cleanly negotiates HTTP/1.1 against an HTTP/2-capable TLS server
// without leaking cloned h2 ALPN protocols.
func TestAuditH01HardenedTransportNegotiatesHTTP1AgainstHTTP2Server(t *testing.T) {
	var seenProto string
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenProto = r.Proto
		w.Header().Set("Content-Type", "text/xml; charset=UTF-8")
		_, _ = w.Write([]byte(sampleGroupsXML))
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	// Clone httptest's TLS client (which has h2 ALPN enabled by default) to ensure hardenTransport clears h2 cleanly.
	hc := srv.Client()
	c := NewClient(
		WithBaseURL(srv.URL),
		WithHTTPClient(hc),
		WithMinInterval(0),
		WithRetryDelay(0),
		WithCacheTTL(0),
	)
	res, err := c.Groups(context.Background(), GroupsOptions{Legislature: 15})
	if err != nil {
		t.Fatalf("Groups over HTTP/2-capable TLS server failed: %v", err)
	}
	if res.Count != 2 {
		t.Fatalf("expected 2 groups, got %d", res.Count)
	}
	if seenProto != "HTTP/1.1" {
		t.Fatalf("expected HTTP/1.1 negotiation on hardened transport, got %q", seenProto)
	}
}

// H02: Origin gate must serialize physical sends and space from completion, even with delayed GotConn.
func TestAuditH02OriginGateSpacesDelayedWritesAndRedirects(t *testing.T) {
	var (
		mu       sync.Mutex
		arrivals []time.Time
		hits     int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits++
		n := hits
		arrivals = append(arrivals, time.Now())
		mu.Unlock()

		if r.URL.Query().Get("tipoFich") == "7" && n == 2 {
			w.Header().Set("Location", PathOpenData+"?legis=15&tipoFich=7")
			w.WriteHeader(http.StatusFound)
			return
		}
		w.Header().Set("Content-Type", "text/xml; charset=UTF-8")
		if r.URL.Query().Get("tipoFich") == "4" {
			_, _ = w.Write([]byte(sampleGroupsXML))
		} else {
			_, _ = w.Write([]byte(sampleCommitteesXML))
		}
	}))
	defer srv.Close()

	interval := 180 * time.Millisecond
	c := NewClient(
		WithBaseURL(srv.URL),
		WithMinInterval(interval),
		WithRetryDelay(0),
		WithCacheTTL(0),
	)

	// Inject a 120ms delay in GotConn on the first request before write.
	var firstDelayed atomic.Bool
	trace := &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) {
			if firstDelayed.CompareAndSwap(false, true) {
				time.Sleep(120 * time.Millisecond)
			}
		},
	}

	ctx, cancel := context.WithTimeout(httptrace.WithClientTrace(context.Background(), trace), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, err := c.Groups(ctx, GroupsOptions{Legislature: 15})
		errs <- err
	}()
	time.Sleep(20 * time.Millisecond)
	go func() {
		defer wg.Done()
		_, err := c.Committees(ctx, CommitteesOptions{Legislature: 15})
		errs <- err
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent paced call failed: %v", err)
		}
	}

	mu.Lock()
	got := append([]time.Time(nil), arrivals...)
	mu.Unlock()

	// 1 groups + 1 committees redirect + 1 committees final = 3 arrivals.
	if len(got) != 3 {
		t.Fatalf("expected 3 arrivals, got %d", len(got))
	}
	for i := 1; i < len(got); i++ {
		gap := got[i].Sub(got[i-1])
		if gap < interval-20*time.Millisecond {
			t.Fatalf("server arrival gap %d->%d was %v, below %v", i-1, i, gap, interval)
		}
	}
}

// M01: Default origin pacing is shared across independent NewClient instances in one process.
func TestAuditM01SharedDefaultOriginPacerAcrossClients(t *testing.T) {
	var hits atomic.Int32
	srv := newMockSenadoServer(t, &hits, nil)
	defer srv.Close()

	c1 := NewClient(WithBaseURL(srv.URL))
	c2 := NewClient(WithBaseURL(srv.URL))

	ctx1, cancel1 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel1()
	if _, err := c1.Groups(ctx1, GroupsOptions{Legislature: 15}); err != nil {
		t.Fatalf("client 1 failed: %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 hit from client 1, got %d", hits.Load())
	}

	// Second default client in the same process must share the 60s gate and fail fast on 1s deadline.
	ctx2, cancel2 := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel2()
	_, err := c2.Committees(ctx2, CommitteesOptions{Legislature: 15})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected client 2 to hit shared origin pacer DeadlineExceeded, got %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 0 extra HTTP hits from client 2, got total %d", hits.Load())
	}
	var cdErr *CrawlDelayError
	if !errors.As(err, &cdErr) || cdErr.WaitSeconds < 50 {
		t.Fatalf("expected structured CrawlDelayError with WaitSeconds >= 50, got %T: %v", err, err)
	}
}

// M02: Default client HTTP timeout accommodates a 60s crawl-delay retry, while fast-fail returns structured wait.
func TestAuditM02DefaultTimeoutAccommodatesCooldownAndStructuredFastFail(t *testing.T) {
	if defaultHTTPTimeout <= defaultMinInterval {
		t.Fatalf("defaultHTTPTimeout (%v) must exceed defaultMinInterval (%v) to accommodate cooldown/retry", defaultHTTPTimeout, defaultMinInterval)
	}
}

// M03: In-flight coalescing shares outcomes (oversized valid XML, HTTP 500, malformed XML) without extra GETs.
func TestAuditM03InflightCoalescingSharesUncacheableAndErrorOutcomes(t *testing.T) {
	t.Run("HTTP 500 coalesced across 4 concurrent callers and later retried", func(t *testing.T) {
		var hits atomic.Int32
		gate := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := hits.Add(1)
			if n == 1 {
				<-gate
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			_, _ = w.Write([]byte(sampleGroupsXML))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(10*time.Minute))
		var wg sync.WaitGroup
		errCh := make(chan error, 4)
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := c.Groups(context.Background(), GroupsOptions{Legislature: 15})
				errCh <- err
			}()
		}
		time.Sleep(60 * time.Millisecond)
		close(gate)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			if err == nil {
				t.Fatal("expected HTTP 500 error for coalesced callers")
			}
		}
		if hits.Load() != 1 {
			t.Fatalf("expected 1 coalesced HTTP GET for 4 simultaneous callers on HTTP 500, got %d", hits.Load())
		}

		// Subsequent independent call must retry cleanly and succeed.
		res, err := c.Groups(context.Background(), GroupsOptions{Legislature: 15})
		if err != nil || res.Count != 2 || hits.Load() != 2 {
			t.Fatalf("expected recovery after failed coalesced fetch: res=%+v err=%v hits=%d", res, err, hits.Load())
		}
	})

	t.Run("oversized valid XML (> cacheMaxBytes) coalesced across 4 concurrent callers", func(t *testing.T) {
		var hits atomic.Int32
		gate := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hits.Add(1) == 1 {
				<-gate
			}
			_, _ = w.Write([]byte(sampleGroupsXML))
		}))
		defer srv.Close()

		// Set cache maxBytes smaller than sampleGroupsXML so it cannot be cached persistently.
		c := NewClient(
			WithBaseURL(srv.URL),
			WithMinInterval(0),
			WithRetryDelay(0),
			WithCacheTTL(10*time.Minute),
			WithCacheLimits(16, 64),
		)
		var wg sync.WaitGroup
		errCh := make(chan error, 4)
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				res, err := c.Groups(context.Background(), GroupsOptions{Legislature: 15})
				if err == nil && res.Count != 2 {
					err = fmt.Errorf("unexpected count %d", res.Count)
				}
				errCh <- err
			}()
		}
		time.Sleep(60 * time.Millisecond)
		close(gate)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			if err != nil {
				t.Fatalf("coalesced oversized XML call failed: %v", err)
			}
		}
		if hits.Load() != 1 {
			t.Fatalf("expected 1 coalesced GET for uncacheable oversized valid XML, got %d", hits.Load())
		}
	})

	t.Run("malformed XML coalesced across 4 concurrent callers and canceled waiter does not disturb leader", func(t *testing.T) {
		var hits atomic.Int32
		started := make(chan struct{})
		gate := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hits.Add(1) == 1 {
				close(started)
				<-gate
				_, _ = w.Write([]byte(`<GruposYpartidos><error>Down</error></GruposYpartidos>`))
				return
			}
			_, _ = w.Write([]byte(sampleGroupsXML))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(10*time.Minute))
		waiterCtx, waiterCancel := context.WithCancel(context.Background())

		var wg sync.WaitGroup
		errCh := make(chan error, 4)
		// Start leader first so waiterCtx is deterministically a waiter, not the leader.
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := c.Groups(context.Background(), GroupsOptions{Legislature: 15})
			errCh <- err
		}()
		<-started
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := c.Groups(context.Background(), GroupsOptions{Legislature: 15})
				errCh <- err
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := c.Groups(waiterCtx, GroupsOptions{Legislature: 15})
			errCh <- err
		}()
		time.Sleep(40 * time.Millisecond)
		waiterCancel()
		time.Sleep(20 * time.Millisecond)
		close(gate)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			if err == nil {
				t.Fatal("expected error for malformed XML / canceled waiter")
			}
		}
		if hits.Load() != 1 {
			t.Fatalf("expected 1 coalesced GET for malformed XML, got %d", hits.Load())
		}

		// Later independent call must recover.
		res, err := c.Groups(context.Background(), GroupsOptions{Legislature: 15})
		if err != nil || res.Count != 2 || hits.Load() != 2 {
			t.Fatalf("expected recovery after malformed XML: res=%+v err=%v hits=%d", res, err, hits.Load())
		}
	})

	t.Run("abandoned leader lets non-canceled waiter succeed", func(t *testing.T) {
		var hits atomic.Int32
		firstStarted := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := hits.Add(1)
			if n == 1 {
				close(firstStarted)
				<-r.Context().Done()
				return
			}
			_, _ = w.Write([]byte(sampleGroupsXML))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(10*time.Minute))
		leaderCtx, leaderCancel := context.WithCancel(context.Background())

		var wg sync.WaitGroup
		wg.Add(2)
		var waiterRes *GroupsResult
		var waiterErr error
		go func() {
			defer wg.Done()
			_, _ = c.Groups(leaderCtx, GroupsOptions{Legislature: 15})
		}()
		<-firstStarted
		go func() {
			defer wg.Done()
			waiterRes, waiterErr = c.Groups(context.Background(), GroupsOptions{Legislature: 15})
		}()
		time.Sleep(40 * time.Millisecond)
		leaderCancel()
		wg.Wait()

		if waiterErr != nil || waiterRes == nil || waiterRes.Count != 2 {
			t.Fatalf("waiter should recover when leader is canceled: res=%+v err=%v", waiterRes, waiterErr)
		}
	})
}

// M04: A canceled owner must never populate the cache.
type cancelOnCloseRoundTripper struct {
	base   http.RoundTripper
	cancel context.CancelFunc
}

type cancelOnCloseBody struct {
	inner  io.ReadCloser
	cancel context.CancelFunc
}

func (b *cancelOnCloseBody) Read(p []byte) (int, error) { return b.inner.Read(p) }
func (b *cancelOnCloseBody) Close() error {
	err := b.inner.Close()
	b.cancel()
	return err
}

func (rt *cancelOnCloseRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := rt.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	resp.Body = &cancelOnCloseBody{inner: resp.Body, cancel: rt.cancel}
	return resp, nil
}

func TestAuditM04CanceledOwnerDoesNotPopulateCache(t *testing.T) {
	var hits atomic.Int32
	srv := newMockSenadoServer(t, &hits, nil)
	defer srv.Close()

	ctx1, cancel1 := context.WithCancel(context.Background())
	var cancelOnce sync.Once
	rt := &cancelOnCloseRoundTripper{
		base:   http.DefaultTransport,
		cancel: func() { cancelOnce.Do(cancel1) },
	}

	c := NewClient(
		WithBaseURL(srv.URL),
		WithHTTPClient(&http.Client{Transport: rt}),
		WithMinInterval(0),
		WithRetryDelay(0),
		WithCacheTTL(10*time.Minute),
	)

	_, err := c.Groups(ctx1, GroupsOptions{Legislature: 15})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from canceled owner, got %v", err)
	}

	// Next call must NOT get a cache hit from the canceled owner.
	res, err := c.Groups(context.Background(), GroupsOptions{Legislature: 15})
	if err != nil {
		t.Fatalf("second call failed: %v", err)
	}
	if res.Cached || hits.Load() != 2 {
		t.Fatalf("canceled owner populated cache! cached=%v hits=%d", res.Cached, hits.Load())
	}
}

// H03: Upstream error nodes, incompatible record layouts, namespaces, and container text must fail and never cache.
func TestAuditH03RejectUpstreamErrorNodesAndIncompatibleLayouts(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name string
		fn   func([]byte) error
		xml  string
	}{
		{"groups error node", func(b []byte) error { _, e := ParseGroupsXML(ctx, b); return e }, `<?xml version="1.0"?><GruposYpartidos><error>Service unavailable</error></GruposYpartidos>`},
		{"groups mixed record and error", func(b []byte) error { _, e := ParseGroupsXML(ctx, b); return e }, `<?xml version="1.0"?><GruposYpartidos><Grupo><datosCabecera><codigo>801</codigo><nombre>GPP</nombre></datosCabecera></Grupo><error>Partial failure</error></GruposYpartidos>`},
		{"groups lowercase grupo", func(b []byte) error { _, e := ParseGroupsXML(ctx, b); return e }, `<?xml version="1.0"?><GruposYpartidos><grupo><nombre>X</nombre></grupo></GruposYpartidos>`},
		{"groups unexpected namespace", func(b []byte) error { _, e := ParseGroupsXML(ctx, b); return e }, `<?xml version="1.0"?><GruposYpartidos xmlns:x="urn:x"><x:Grupo/></GruposYpartidos>`},
		{"groups maintenance text", func(b []byte) error { _, e := ParseGroupsXML(ctx, b); return e }, `<?xml version="1.0"?><GruposYpartidos>Maintenance in progress</GruposYpartidos>`},
		{"organigrama error node", func(b []byte) error { _, e := ParseOrganigramaXML(ctx, b); return e }, `<?xml version="1.0"?><Organigrama><error>Down</error></Organigrama>`},
		{"committees error node", func(b []byte) error { _, e := ParseCommitteesXML(ctx, b); return e }, `<?xml version="1.0"?><listaComisiones><error>Down</error></listaComisiones>`},
		{"initiatives error node", func(b []byte) error { _, e := ParseInitiativesXML(ctx, b); return e }, `<?xml version="1.0"?><listaIniciativasLegislativas><error>Down</error></listaIniciativasLegislativas>`},
		{"senators error node", func(b []byte) error { _, e := ParseSenatorsXML(ctx, b); return e }, `<?xml version="1.0"?><senadores1977><error>Down</error></senadores1977>`},
		{"sessions error node", func(b []byte) error { _, e := ParseSessionsXML(ctx, b); return e }, `<?xml version="1.0"?><listaSesionesPlenarias><error>Down</error></listaSesionesPlenarias>`},
		{"agenda error node", func(b []byte) error { _, e := ParseAgendaXML(ctx, b); return e }, `<?xml version="1.0"?><agendas><error>Down</error></agendas>`},
		{"hemiciclo error inside escaños", func(b []byte) error { _, e := ParseHemicicloXML(ctx, b); return e }, `<?xml version="1.0"?><hemiciclo><escaños><error>Service unavailable</error></escaños></hemiciclo>`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.fn([]byte(tc.xml)); err == nil {
				t.Fatalf("expected UpstreamError for %s", tc.name)
			}
		})
	}

	// Verify harmless additive scalar metadata with valid records is still accepted.
	t.Run("harmless additive scalar metadata allowed", func(t *testing.T) {
		xmlData := `<?xml version="1.0"?><GruposYpartidos><fechaGeneracion>2025-01-01</fechaGeneracion><Grupo><datosCabecera><codigo>801</codigo><nombre>GPP</nombre></datosCabecera></Grupo></GruposYpartidos>`
		res, err := ParseGroupsXML(ctx, []byte(xmlData))
		if err != nil || len(res.Groups) != 1 {
			t.Fatalf("harmless scalar metadata should be accepted, got res=%+v err=%v", res, err)
		}
	})

	// Verify valid empty root is accepted.
	t.Run("valid empty root accepted", func(t *testing.T) {
		res, err := ParseGroupsXML(ctx, []byte(`<?xml version="1.0"?><GruposYpartidos></GruposYpartidos>`))
		if err != nil || len(res.Groups) != 0 {
			t.Fatalf("valid empty root should succeed, got res=%+v err=%v", res, err)
		}
	})
}

// H04: Legislative-term contradictions must be rejected before cache admission.
func TestAuditH04RejectLegislatureContradictions(t *testing.T) {
	t.Run("committees declaring XIV when 15 requested rejected and not cached", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hits.Add(1) == 1 {
				_, _ = w.Write([]byte(`<?xml version="1.0"?><listaComisiones><legislatura>XIV</legislatura><comision><codigo>C1</codigo><nombre>Test</nombre></comision></listaComisiones>`))
				return
			}
			_, _ = w.Write([]byte(sampleCommitteesXML))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(10*time.Minute))
		if _, err := c.Committees(context.Background(), CommitteesOptions{Legislature: 15}); err == nil {
			t.Fatal("expected UpstreamError for committees legislature XIV vs requested 15")
		}
		res, err := c.Committees(context.Background(), CommitteesOptions{Legislature: 15})
		if err != nil || res.Cached || hits.Load() != 2 {
			t.Fatalf("expected recovery without caching contradictory feed: res=%+v err=%v hits=%d", res, err, hits.Load())
		}
	})

	t.Run("sessions mixing XV and 14 when 15 requested rejected", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`<?xml version="1.0"?><listaSesionesPlenarias>` +
				`<sesionPlenaria><sesionLegislatura>XV</sesionLegislatura><sesionTitulo>S1</sesionTitulo></sesionPlenaria>` +
				`<sesionPlenaria><sesionLegislatura>14</sesionLegislatura><sesionTitulo>S2</sesionTitulo></sesionPlenaria>` +
				`</listaSesionesPlenarias>`))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(10*time.Minute))
		if _, err := c.Sessions(context.Background(), SessionsOptions{Legislature: 15}); err == nil {
			t.Fatal("expected UpstreamError for mixed sessions XV and 14")
		}
	})
}

// H05: Nonempty partial hemiciclo seats must be retained and not trigger false <200 transition warning.
func TestAuditH05PartialHemicicloSeatRetained(t *testing.T) {
	var sb strings.Builder
	sb.WriteString(`<?xml version="1.0" encoding="UTF-8"?><hemiciclo legislatura="15" fecha_informe="15/01/2025"><escaños>`)
	for i := 1; i <= 199; i++ {
		fmt.Fprintf(&sb, `<escaño><número>%03d</número><nombre>Sen%d</nombre><apellidos>Test</apellidos><partido_político>PP</partido_político><legislatura>15</legislatura><circunscripción>Madrid</circunscripción></escaño>`, i, i)
	}
	// 200th seat has constituency, community, legislature, appointment date but no number/name/party.
	sb.WriteString(`<escaño><legislatura>15</legislatura><circunscripción>Ávila</circunscripción><comunidad_autónoma>Castilla y León</comunidad_autónoma><fecha_designación>17/08/2023</fecha_designación></escaño>`)
	sb.WriteString(`</escaños></hemiciclo>`)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(sb.String()))
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(0))
	res, err := c.Hemiciclo(context.Background(), HemicicloOptions{})
	if err != nil {
		t.Fatalf("Hemiciclo failed: %v", err)
	}
	if res.TotalInDataset != 200 || res.Count != 200 {
		t.Fatalf("expected 200 retained seats, got total=%d count=%d", res.TotalInDataset, res.Count)
	}
	for _, n := range res.Notes {
		if strings.Contains(n, "fewer than 200") {
			t.Fatalf("false <200 transition note emitted on 200 nonempty records: %q", n)
		}
	}

	filtered, err := c.Hemiciclo(context.Background(), HemicicloOptions{Constituency: "avila"})
	if err != nil {
		t.Fatalf("Hemiciclo filtered failed: %v", err)
	}
	if filtered.Count != 1 || filtered.Seats[0].Constituency != "Ávila" {
		t.Fatalf("expected 1 match for --constituency avila, got %+v", filtered)
	}
}

// M05: XML prolog/epilog well-formedness & attribute uniqueness.
func TestAuditM05XMLWellFormednessAndDuplicateAttrs(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name string
		fn   func([]byte) error
		xml  string
	}{
		{"arbitrary prolog directive", func(b []byte) error { _, e := ParseGroupsXML(ctx, b); return e }, `<?xml version="1.0"?><!FOO bar><GruposYpartidos/>`},
		{"two xml declarations", func(b []byte) error { _, e := ParseGroupsXML(ctx, b); return e }, `<?xml version="1.0"?><?xml version="1.0"?><GruposYpartidos/>`},
		{"xml declaration after root", func(b []byte) error { _, e := ParseGroupsXML(ctx, b); return e }, `<?xml version="1.0"?><GruposYpartidos/><?xml version="1.0"?>`},
		{"post-root whitespace CDATA", func(b []byte) error { _, e := ParseGroupsXML(ctx, b); return e }, `<?xml version="1.0"?><GruposYpartidos/><![CDATA[   ]]>`},
		{"duplicate fecha_informe attribute", func(b []byte) error { _, e := ParseAgendaXML(ctx, b); return e }, `<?xml version="1.0"?><agendas fecha_informe="15/01/2025" fecha_informe="16/01/2025"/>`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.fn([]byte(tc.xml)); err == nil {
				t.Fatalf("expected malformed XML error for %s", tc.name)
			}
		})
	}
}

// M06: Nested elements inside scalar fields and conflicting duplicate scalars must be rejected.
func TestAuditM06NestedAndDuplicateScalarsRejected(t *testing.T) {
	ctx := context.Background()
	t.Run("nested element inside scalar total rejected", func(t *testing.T) {
		xmlData := `<?xml version="1.0"?><GruposYpartidos><Grupo><datosCabecera><codigo>801</codigo><nombre>GPP</nombre><total>1<unknown>0</unknown>2</total></datosCabecera></Grupo></GruposYpartidos>`
		if _, err := ParseGroupsXML(ctx, []byte(xmlData)); err == nil {
			t.Fatal("expected error for nested element inside <total>")
		}
	})
	t.Run("conflicting duplicate sibling total rejected", func(t *testing.T) {
		xmlData := `<?xml version="1.0"?><GruposYpartidos><Grupo><datosCabecera><codigo>801</codigo><nombre>GPP</nombre><total>12</total><total>16</total></datosCabecera></Grupo></GruposYpartidos>`
		if _, err := ParseGroupsXML(ctx, []byte(xmlData)); err == nil {
			t.Fatal("expected error for conflicting duplicate <total> 12 vs 16")
		}
	})
	t.Run("split CDATA and comment inside scalar still allowed", func(t *testing.T) {
		xmlData := `<?xml version="1.0"?><GruposYpartidos><Grupo><datosCabecera><codigo>801</codigo><nombre>GPP</nombre><total><![CDATA[1]]><!-- ok -->44</total></datosCabecera></Grupo></GruposYpartidos>`
		res, err := ParseGroupsXML(ctx, []byte(xmlData))
		if err != nil || len(res.Groups) != 1 || res.Groups[0].TotalSenators == nil || *res.Groups[0].TotalSenators != 144 {
			t.Fatalf("split CDATA/comment should work: res=%+v err=%v", res, err)
		}
	})
}

// M07: Invalid date suffixes and invalid timestamps must not match date filters.
func TestAuditM07StrictDateValidationAndFiltering(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("tipoFich") {
		case "14":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><listaSesionesPlenarias>` +
				`<sesionPlenaria><sesionTitulo>Valid</sesionTitulo><sesionFechaInicio>02/01/2025</sesionFechaInicio></sesionPlenaria>` +
				`<sesionPlenaria><sesionTitulo>ISOGarbage</sesionTitulo><sesionFechaInicio>2025-01-02garbage</sesionFechaInicio></sesionPlenaria>` +
				`<sesionPlenaria><sesionTitulo>ESGarbage</sesionTitulo><sesionFechaInicio>02/01/2025garbage</sesionFechaInicio></sesionPlenaria>` +
				`<sesionPlenaria><sesionTitulo>BadTime</sesionTitulo><sesionFechaInicio>02/01/2025 30:99:88</sesionFechaInicio></sesionPlenaria>` +
				`</listaSesionesPlenarias>`))
		case "19":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><agendas>` +
				`<agenda><actividad>Valid</actividad><fecha_pub>02/01/2025 10:30:00</fecha_pub></agenda>` +
				`<agenda><actividad>BadTime</actividad><fecha_pub>02/01/2025 30:99:88</fecha_pub></agenda>` +
				`<agenda><actividad>ISOGarbage</actividad><fecha_pub>2025-01-02garbage</fecha_pub></agenda>` +
				`</agendas>`))
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(0))
	sess, err := c.Sessions(context.Background(), SessionsOptions{Legislature: 15, From: "2025-01-01", Until: "2025-01-03"})
	if err != nil {
		t.Fatalf("Sessions: %v", err)
	}
	if sess.Count != 1 || sess.Sessions[0].Title != "Valid" {
		t.Fatalf("expected only Valid session to match date filter, got %+v", sess.Sessions)
	}
	if len(sess.Warnings) == 0 {
		t.Fatal("expected warnings for invalid dates")
	}

	ag, err := c.Agenda(context.Background(), AgendaOptions{From: "2025-01-01", Until: "2025-01-03"})
	if err != nil {
		t.Fatalf("Agenda: %v", err)
	}
	if ag.Count != 1 || ag.Entries[0].Activity != "Valid" {
		t.Fatalf("expected only Valid agenda entry to match date filter, got %+v", ag.Entries)
	}
}

// M08: Shifted historical senator columns must not contaminate --group/--party; party field order must not matter.
func TestAuditM08ShiftedSenatorColumnsAndPartyFieldOrder(t *testing.T) {
	xmlData := `<?xml version="1.0"?><senadores1977>` +
		`<senador><nombre>María</nombre><apellidos>García</apellidos><legislatura>15</legislatura><procedLugar>Designado: Asamblea de Madrid</procedLugar><grupoCod>Designado: Asamblea de Madrid</grupoCod><grupoSiglas>800</grupoSiglas><grupoNombre>GPS</grupoNombre></senador>` +
		`<senador><nombre>Order1</nombre><apellidos>Test</apellidos><legislatura>15</legislatura><partidoNombre>Partido Beta</partidoNombre><partidoSiglas>XYZ</partidoSiglas></senador>` +
		`<senador><nombre>Order2</nombre><apellidos>Test</apellidos><legislatura>15</legislatura><partidoSiglas>XYZ</partidoSiglas><partidoNombre>Partido Beta</partidoNombre></senador>` +
		`<senador><grupoCod>999</grupoCod></senador>` +
		`</senadores1977>`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(xmlData))
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(0))

	// All 4 records including grupoCod-only row must be retained.
	all, err := c.Senators(context.Background(), SenatorsOptions{})
	if err != nil {
		t.Fatalf("Senators all: %v", err)
	}
	if all.TotalInDataset != 4 {
		t.Fatalf("expected 4 retained senator records (including grupoCod-only), got %d", all.TotalInDataset)
	}

	// --group Madrid and --party Asamblea must NOT match shifted appointment text in grupoCod.
	grpMadrid, err := c.Senators(context.Background(), SenatorsOptions{Group: "Madrid"})
	if err != nil || grpMadrid.Count != 0 {
		t.Fatalf("--group Madrid should not match shifted appointment text: count=%d err=%v", grpMadrid.Count, err)
	}
	partyAsamblea, err := c.Senators(context.Background(), SenatorsOptions{Party: "Asamblea"})
	if err != nil || partyAsamblea.Count != 0 {
		t.Fatalf("--party Asamblea should not match shifted appointment text: count=%d err=%v", partyAsamblea.Count, err)
	}

	// --group GPS still matches the shifted row.
	grpGPS, err := c.Senators(context.Background(), SenatorsOptions{Group: "GPS"})
	if err != nil || grpGPS.Count != 1 {
		t.Fatalf("--group GPS should match shifted row: count=%d err=%v", grpGPS.Count, err)
	}

	// --party XYZ matches both Order1 and Order2 regardless of XML tag order.
	partyXYZ, err := c.Senators(context.Background(), SenatorsOptions{Party: "XYZ"})
	if err != nil || partyXYZ.Count != 2 {
		t.Fatalf("--party XYZ should match both tag orders: count=%d err=%v", partyXYZ.Count, err)
	}
}

// M09: Indeterminate historical terms must warn on mixed datasets and error when no term can be evaluated.
func TestAuditM09IndeterminateHistoricalTerms(t *testing.T) {
	t.Run("all indeterminate returns UpstreamError", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`<?xml version="1.0"?><senadores1977><senador><nombre>A</nombre><legislatura>015</legislatura></senador><senador><nombre>B</nombre></senador></senadores1977>`))
		}))
		defer srv.Close()
		c := NewClient(WithBaseURL(srv.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(0))
		if _, err := c.Senators(context.Background(), SenatorsOptions{Legislature: 15}); err == nil {
			t.Fatal("expected UpstreamError when no senator term is parseable")
		}
	})

	t.Run("mixed dataset warns about excluded indeterminate rows", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`<?xml version="1.0"?><senadores1977><senador><nombre>Valid</nombre><legislatura>15</legislatura></senador><senador><nombre>Padded</nombre><legislatura>015</legislatura></senador></senadores1977>`))
		}))
		defer srv.Close()
		c := NewClient(WithBaseURL(srv.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(0))
		res, err := c.Senators(context.Background(), SenatorsOptions{Legislature: 15})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Count != 1 || len(res.Warnings) == 0 {
			t.Fatalf("expected 1 match and warning for indeterminate row, got count=%d warnings=%v", res.Count, res.Warnings)
		}
	})
}

// M10: Absent fields must be omitted (not empty strings), and absent vs present-empty party lists preserved.
func TestAuditM10AbsentFieldsAndEmptyPartyListDistinction(t *testing.T) {
	ctx := context.Background()
	xmlData := `<?xml version="1.0"?><GruposYpartidos>` +
		`<Grupo><datosCabecera><codigo>801</codigo></datosCabecera></Grupo>` +
		`<Grupo><datosCabecera><codigo>802</codigo></datosCabecera><listaPartidosPoliticos/></Grupo>` +
		`</GruposYpartidos>`
	res, err := ParseGroupsXML(ctx, []byte(xmlData))
	if err != nil || len(res.Groups) != 2 {
		t.Fatalf("ParseGroupsXML: res=%+v err=%v", res, err)
	}
	b0, _ := json.Marshal(res.Groups[0])
	b1, _ := json.Marshal(res.Groups[1])
	if strings.Contains(string(b0), `"name"`) || strings.Contains(string(b0), `"parties"`) {
		t.Fatalf("group with absent name and absent party list should omit both: %s", string(b0))
	}
	if !strings.Contains(string(b1), `"parties":[]`) {
		t.Fatalf("group with present empty <listaPartidosPoliticos/> should emit \"parties\":[]: %s", string(b1))
	}
}

// M11: Blank-line notes must not blow up allocations and raw subitem budget must hold before dedup/filtering.
func TestAuditM11BoundedAllocationsAndRawSubItemBudget(t *testing.T) {
	t.Run("1 MiB blank-line notes stays tightly bounded in allocations", func(t *testing.T) {
		blankLines := strings.Repeat("\n", 512*1024)
		allocs := testing.AllocsPerRun(5, func() {
			if got := cleanMultiline(blankLines); got != "" {
				t.Fatalf("expected empty output, got %q", got)
			}
		})
		if allocs > 5 {
			t.Fatalf("cleanMultiline allocated %v times on 512 KiB blank lines (expected <= 5)", allocs)
		}
	})

	t.Run("501 empty parties exceed raw subitem budget", func(t *testing.T) {
		var sb strings.Builder
		sb.WriteString(`<?xml version="1.0"?><GruposYpartidos><Grupo><datosCabecera><codigo>1</codigo><nombre>G</nombre></datosCabecera><listaPartidosPoliticos>`)
		for i := 0; i < 501; i++ {
			sb.WriteString(`<partido/>`)
		}
		sb.WriteString(`</listaPartidosPoliticos></Grupo></GruposYpartidos>`)
		if _, err := ParseGroupsXML(context.Background(), []byte(sb.String())); err == nil {
			t.Fatal("expected 501 empty <partido/> elements to exceed raw subitem budget")
		}
	})

	t.Run("501 identical vote URLs exceed raw subitem budget", func(t *testing.T) {
		var sb strings.Builder
		sb.WriteString(`<?xml version="1.0"?><listaIniciativasLegislativas><iniciativa><titulo>T</titulo><votaciones>`)
		for i := 0; i < 501; i++ {
			sb.WriteString(`<fichUrlVotaciones>/web/v/1.xml</fichUrlVotaciones>`)
		}
		sb.WriteString(`</votaciones></iniciativa></listaIniciativasLegislativas>`)
		if _, err := ParseInitiativesXML(context.Background(), []byte(sb.String())); err == nil {
			t.Fatal("expected 501 duplicate vote URLs to exceed raw subitem budget")
		}
	})
}

// L01: Single leading UTF-8 BOM accepted; conflicting HTTP charset rejected.
func TestAuditL01UTF8BOMAndHTTPCharsetValidation(t *testing.T) {
	ctx := context.Background()
	bomXML := append([]byte{0xEF, 0xBB, 0xBF}, []byte(sampleGroupsXML)...)
	res, err := ParseGroupsXML(ctx, bomXML)
	if err != nil || len(res.Groups) != 2 {
		t.Fatalf("valid UTF-8 BOM before XML decl should succeed: res=%+v err=%v", res, err)
	}

	doubleBOM := append([]byte{0xEF, 0xBB, 0xBF}, bomXML...)
	if _, err := ParseGroupsXML(ctx, doubleBOM); err == nil {
		t.Fatal("double UTF-8 BOM should be rejected")
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/xml; charset=ISO-8859-1")
		_, _ = w.Write([]byte(sampleGroupsXML))
	}))
	defer srv.Close()
	c := NewClient(WithBaseURL(srv.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(0))
	if _, err := c.Groups(ctx, GroupsOptions{Legislature: 15}); err == nil {
		t.Fatal("expected HTTP ISO-8859-1 charset declaration to be rejected")
	}
}

// L02: Permanent TLS certificate failures must not be retried.
func TestAuditL02NoRetryOnPermanentTLSFailure(t *testing.T) {
	var accepts atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(sampleGroupsXML))
	}))
	srv.Config.ConnState = func(c net.Conn, st http.ConnState) {
		if st == http.StateNew {
			accepts.Add(1)
		}
	}
	srv.StartTLS()
	defer srv.Close()

	// Default client does NOT trust self-signed httptest TLS cert.
	c := NewClient(WithBaseURL(srv.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(0))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := c.Groups(ctx, GroupsOptions{Legislature: 15})
	if err == nil {
		t.Fatal("expected TLS verification error on self-signed cert")
	}
	if accepts.Load() != 1 {
		t.Fatalf("permanent TLS failure should not be retried: expected 1 TCP accept, got %d", accepts.Load())
	}
}

// L03: SENADO_BASE_URL override must reject non-origin paths.
func TestAuditL03LoopbackBaseURLRejectsPaths(t *testing.T) {
	bad := []string{
		"http://127.0.0.1:8080/prefix",
		"http://127.0.0.1:8080/../prefix",
		"http://127.0.0.1:8080/a%2fb",
		"http://127.0.0.1:8080/%00",
	}
	for _, raw := range bad {
		if got, err := ValidateLoopbackBaseURL(raw); err == nil {
			t.Fatalf("expected non-origin path %q to be rejected, got %q", raw, got)
		}
	}
}

// L07: BiDi-only/zero-width-only filters rejected; comma filter must not synthetically match nameless records.
func TestAuditL07FiltersBiDiZeroWidthAndSyntheticComma(t *testing.T) {
	for _, bad := range []string{"\u202e", "\u200e", "\u200b", "\u200d", "\ufeff", "\u2066\u2069"} {
		if _, err := ValidateFilterText(bad, "query"); err == nil {
			t.Fatalf("expected invisible/BiDi filter %q to be rejected", bad)
		}
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("tipoFich") {
		case "10":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><senadores1977><senador><legislatura>15</legislatura></senador><senador><nombre>María</nombre><apellidos>García</apellidos><legislatura>15</legislatura></senador></senadores1977>`))
		case "19":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><agendas><agenda><actividad>Session</actividad></agenda><agenda><nombre>Laura</nombre><apellidos>Sánchez</apellidos><actividad>Meeting</actividad></agenda></agendas>`))
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(0))
	sen, err := c.Senators(context.Background(), SenatorsOptions{Query: ","})
	if err != nil {
		t.Fatalf("Senators query comma: %v", err)
	}
	if sen.Count != 1 || sen.Senators[0].FirstName != "María" {
		t.Fatalf("expected only named senator (not nameless record) to match comma query, got %+v", sen.Senators)
	}

	ag, err := c.Agenda(context.Background(), AgendaOptions{Senator: ","})
	if err != nil {
		t.Fatalf("Agenda senator comma: %v", err)
	}
	if ag.Count != 1 || ag.Entries[0].FirstName != "Laura" {
		t.Fatalf("expected only named agenda entry to match comma senator filter, got %+v", ag.Entries)
	}
}

// L09: Scheme-less party domain validation rejects malformed dotted strings.
func TestAuditL09PartyDomainValidation(t *testing.T) {
	if u, ok := normalizePartyURL("www.pp.es"); !ok || u != "www.pp.es" {
		t.Fatalf("expected valid bare domain www.pp.es, got %q ok=%v", u, ok)
	}
	for _, bad := range []string{"bad..host#.", "bad..host", "-bad.es", "host.es/path#frag", "host.es.", ".host.es", "bad_host.es"} {
		if u, ok := normalizePartyURL(bad); ok {
			t.Fatalf("expected invalid party URL %q to be rejected, got %q", bad, u)
		}
	}
}

// L10: Recognized committee class tag takes priority over unknown clase* tag regardless of order.
func TestAuditL10CommitteeClassPriority(t *testing.T) {
	ctx := context.Background()
	xml1 := `<?xml version="1.0"?><listaComisiones><comision><codigo>C1</codigo><nombre>N</nombre><claseAntigua>Old</claseAntigua><claseComision>Actual</claseComision></comision></listaComisiones>`
	res1, err := ParseCommitteesXML(ctx, []byte(xml1))
	if err != nil || len(res1.Committees) != 1 || res1.Committees[0].Class != "Actual" {
		t.Fatalf("expected Actual over Old regardless of order, got %+v err=%v", res1, err)
	}

	xml2 := `<?xml version="1.0"?><listaComisiones><comision><codigo>C1</codigo><nombre>N</nombre><claseAntigua>OnlyUnknown</claseAntigua></comision></listaComisiones>`
	res2, err := ParseCommitteesXML(ctx, []byte(xml2))
	if err != nil || len(res2.Committees) != 1 || res2.Committees[0].Class != "OnlyUnknown" {
		t.Fatalf("expected fallback to unknown clase* when no known tag present, got %+v err=%v", res2, err)
	}
}

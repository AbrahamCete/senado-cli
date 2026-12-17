package senado

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	defaultHTTPTimeout           = 90 * time.Second // Accommodates one 60s robots.txt crawl-delay cooldown/retry plus transfer
	defaultResponseHeaderTimeout = 25 * time.Second // Per-attempt server response header timeout
	defaultMinInterval           = 60 * time.Second // www.senado.es robots.txt Crawl-delay: 60
	defaultRetryDelay            = 3 * time.Second
	defaultCacheTTL              = 10 * time.Minute
	defaultCacheMaxItems         = 16
	defaultCacheMaxBytes         = 8 << 20 // 8 MiB cumulative cached XML budget
	maxRetryAfterSecs            = 5
	maxRetryAfterDelay           = time.Duration(maxRetryAfterSecs) * time.Second
	maxRedirects                 = 4
	maxResponseBytes             = 16 << 20 // 16 MiB bounded body cap
	hemicicloLowSeatLimit        = 200
	userAgent                    = "senado-cli/0.1 (+https://github.com/AbrahamCete/senado-cli)"
)

type nonRetryableError struct {
	err error
}

func (e *nonRetryableError) Error() string { return e.err.Error() }
func (e *nonRetryableError) Unwrap() error { return e.err }

// ClientOption configures a Client.
type ClientOption func(*Client)

// WithBaseURL overrides the upstream origin (loopback-only when coming from SENADO_BASE_URL).
func WithBaseURL(raw string) ClientOption {
	return func(c *Client) {
		trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
		if canonical, err := ValidateLoopbackBaseURL(trimmed); err == nil {
			c.baseURL = canonical
			c.loopbackOnly = true
			return
		}
		c.baseURL = trimmed
	}
}

// WithHTTPClient injects a custom *http.Client (tests/custom transport).
func WithHTTPClient(hc *http.Client) ClientOption {
	return func(c *Client) {
		if hc != nil {
			c.httpClient = hc
		}
	}
}

// WithRetryDelay overrides transient retry backoff (0 disables extra retry delay in tests).
func WithRetryDelay(d time.Duration) ClientOption {
	return func(c *Client) {
		if d >= 0 {
			c.retryDelay = d
		}
	}
}

// WithMinInterval overrides the per-origin minimum interval between outbound HTTP attempts.
// Defaults to 60s per www.senado.es robots.txt Crawl-delay: 60. Set to 0 only in offline unit tests.
func WithMinInterval(d time.Duration) ClientOption {
	return func(c *Client) {
		if d >= 0 {
			c.minInterval = d
			c.customMinInterval = true
		}
	}
}

// WithCacheTTL overrides the in-process read-through XML cache TTL (0 disables caching).
func WithCacheTTL(d time.Duration) ClientOption {
	return func(c *Client) {
		if d >= 0 {
			c.cacheTTL = d
		}
	}
}

// WithCacheLimits overrides maximum cache entry count and total byte cap.
func WithCacheLimits(maxEntries, maxBytes int) ClientOption {
	return func(c *Client) {
		if maxEntries > 0 {
			c.cacheMaxItems = maxEntries
		}
		if maxBytes > 0 {
			c.cacheMaxBytes = maxBytes
		}
	}
}

// WithNowFunc overrides the current clock for deterministic tests.
func WithNowFunc(fn func() time.Time) ClientOption {
	return func(c *Client) {
		if fn != nil {
			c.nowFunc = fn
			c.customClock = true
		}
	}
}

// WithSleepFunc overrides context-aware sleeping for deterministic pacing tests.
func WithSleepFunc(fn func(context.Context, time.Duration) error) ClientOption {
	return func(c *Client) {
		if fn != nil {
			c.sleepFunc = fn
			c.customSleep = true
		}
	}
}

func defaultSleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// --- Process-Shared Per-Origin Gate & Pacing RoundTripper (H01, H02, M01) ---

type originSlot struct {
	turn          chan struct{}
	lastCompleted time.Time
}

type originPacer struct {
	mu          sync.Mutex
	origins     map[string]*originSlot
	minInterval time.Duration
	nowFunc     func() time.Time
	sleepFunc   func(context.Context, time.Duration) error
}

func newOriginPacer(minInterval time.Duration, nowFunc func() time.Time, sleepFunc func(context.Context, time.Duration) error) *originPacer {
	return &originPacer{
		origins:     make(map[string]*originSlot),
		minInterval: minInterval,
		nowFunc:     nowFunc,
		sleepFunc:   sleepFunc,
	}
}

// defaultSharedPacer enforces the default 60s Crawl-delay across all default-configured
// clients in one process (M01), while clients with explicit test clocks/intervals stay isolated.
var defaultSharedPacer = newOriginPacer(defaultMinInterval, time.Now, defaultSleepCtx)

func (p *originPacer) slotFor(key string) *originSlot {
	p.mu.Lock()
	defer p.mu.Unlock()
	s, ok := p.origins[key]
	if !ok {
		s = &originSlot{turn: make(chan struct{}, 1)}
		p.origins[key] = s
	}
	return s
}

// do serializes the physical HTTP exchange fn per canonical origin and bases the next
// admission on actual exchange completion rather than pre-send reservation (H02).
func (p *originPacer) do(ctx context.Context, originKey string, notBefore time.Time, fn func() (*http.Response, error)) (*http.Response, error) {
	if p == nil || (p.minInterval <= 0 && notBefore.IsZero()) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return fn()
	}

	slot := p.slotFor(originKey)
	select {
	case slot.turn <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-slot.turn }()

	now := p.nowFunc()
	var target time.Time
	if !slot.lastCompleted.IsZero() && p.minInterval > 0 {
		target = slot.lastCompleted.Add(p.minInterval)
	}
	if !notBefore.IsZero() && notBefore.After(target) {
		target = notBefore
	}
	if !target.IsZero() && now.Before(target) {
		wait := target.Sub(now)
		waitSecs := int(math.Ceil(wait.Seconds()))
		if waitSecs < 1 {
			waitSecs = 1
		}
		if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= wait {
			return nil, &nonRetryableError{err: &CrawlDelayError{
				WaitSeconds: waitSecs,
				Message:     fmt.Sprintf("robots.txt crawl-delay wait (%ds) exceeds remaining request timeout", waitSecs),
			}}
		}
		if err := p.sleepFunc(ctx, wait); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	resp, err := fn()
	// Conservatively timestamp at completion of the physical exchange so dial/TLS/write
	// latency on the previous request can never compress the gap before the next request.
	slot.lastCompleted = p.nowFunc()
	return resp, err
}

type ctxNotBeforeKey struct{}

func withNotBefore(ctx context.Context, t time.Time) context.Context {
	if t.IsZero() {
		return ctx
	}
	return context.WithValue(ctx, ctxNotBeforeKey{}, t)
}

func notBeforeFromContext(ctx context.Context) time.Time {
	if t, ok := ctx.Value(ctxNotBeforeKey{}).(time.Time); ok {
		return t
	}
	return time.Time{}
}

type pacingRoundTripper struct {
	base  http.RoundTripper
	pacer *originPacer
}

func (prt *pacingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	base := prt.base
	if base == nil {
		base = http.DefaultTransport
	}
	originKey := originKeyFromURL(req.URL)
	notBefore := notBeforeFromContext(req.Context())
	return prt.pacer.do(req.Context(), originKey, notBefore, func() (*http.Response, error) {
		return base.RoundTrip(req)
	})
}

// --- Bounded In-Process Read-Through XML Cache & Singleflight Coalescing (M03, M04) ---

type cacheEntry struct {
	body      []byte
	fetchedAt time.Time
	expiresAt time.Time
	lastUsed  time.Time
}

type inflightCall struct {
	done      chan struct{}
	body      []byte
	fetchedAt time.Time
	err       error
	cached    bool
	abandoned bool
}

type xmlCache struct {
	mu         sync.Mutex
	ttl        time.Duration
	maxItems   int
	maxBytes   int
	totalBytes int
	nowFunc    func() time.Time
	entries    map[string]*cacheEntry
	inflight   map[string]*inflightCall
}

func newXMLCache(ttl time.Duration, maxItems, maxBytes int, nowFunc func() time.Time) *xmlCache {
	return &xmlCache{
		ttl:      ttl,
		maxItems: maxItems,
		maxBytes: maxBytes,
		nowFunc:  nowFunc,
		entries:  make(map[string]*cacheEntry),
		inflight: make(map[string]*inflightCall),
	}
}

func (xc *xmlCache) enabled() bool {
	return xc != nil && xc.ttl > 0 && xc.maxItems > 0 && xc.maxBytes > 0
}

type fetchOutcome struct {
	body      []byte
	fetchedAt time.Time
	cached    bool
	err       error
}

// acquireOrWait returns:
//   - isLeader=false with outcome populated when satisfied from persistent cache or a coalesced in-flight leader;
//   - isLeader=true with a finish callback when this caller must execute the upstream fetch.
//
// Waiters receive the leader's completed body or classified error directly even when the
// response is not admitted to persistent TTL cache (e.g. >8 MiB valid XML, HTTP 500, malformed XML) (M03).
// If the leader is canceled/abandoned before completing, non-canceled waiters wake up and retry cleanly.
func (xc *xmlCache) acquireOrWait(ctx context.Context, key string) (isLeader bool, out fetchOutcome, finish func(body []byte, fetchedAt time.Time, err error, admitCache bool, abandoned bool)) {
	if !xc.enabled() {
		return true, fetchOutcome{}, func([]byte, time.Time, error, bool, bool) {}
	}
	for {
		if err := ctx.Err(); err != nil {
			return false, fetchOutcome{err: err}, nil
		}
		xc.mu.Lock()
		now := xc.nowFunc()
		if e, ok := xc.entries[key]; ok {
			if now.Before(e.expiresAt) {
				e.lastUsed = now
				body := e.body
				fetchedAt := e.fetchedAt
				xc.mu.Unlock()
				return false, fetchOutcome{body: body, fetchedAt: fetchedAt, cached: true}, nil
			}
			xc.totalBytes -= len(e.body)
			delete(xc.entries, key)
		}
		if call, busy := xc.inflight[key]; busy {
			xc.mu.Unlock()
			select {
			case <-call.done:
				if call.abandoned {
					// Leader was canceled; loop to check cache or become the new leader.
					continue
				}
				return false, fetchOutcome{
					body:      call.body,
					fetchedAt: call.fetchedAt,
					cached:    call.cached,
					err:       call.err,
				}, nil
			case <-ctx.Done():
				return false, fetchOutcome{err: ctx.Err()}, nil
			}
		}

		call := &inflightCall{done: make(chan struct{})}
		xc.inflight[key] = call
		xc.mu.Unlock()

		var once sync.Once
		finishFn := func(body []byte, fetchedAt time.Time, err error, admitCache bool, abandoned bool) {
			once.Do(func() {
				xc.mu.Lock()
				cached := false
				if !abandoned && err == nil && admitCache {
					cached = xc.putLocked(key, body, fetchedAt)
				}
				call.body = body
				call.fetchedAt = fetchedAt
				call.err = err
				call.cached = cached
				call.abandoned = abandoned
				if cur, ok := xc.inflight[key]; ok && cur == call {
					delete(xc.inflight, key)
				}
				close(call.done)
				xc.mu.Unlock()
			})
		}
		return true, fetchOutcome{}, finishFn
	}
}

func (xc *xmlCache) putLocked(key string, body []byte, fetchedAt time.Time) bool {
	if !xc.enabled() || len(body) == 0 || len(body) > xc.maxBytes {
		return false
	}
	now := xc.nowFunc()
	// Prune expired entries first.
	for k, e := range xc.entries {
		if !now.Before(e.expiresAt) {
			xc.totalBytes -= len(e.body)
			delete(xc.entries, k)
		}
	}
	if old, exists := xc.entries[key]; exists {
		xc.totalBytes -= len(old.body)
		delete(xc.entries, key)
	}
	// Evict least-recently-used entries until within entry and byte budgets.
	for len(xc.entries) >= xc.maxItems || xc.totalBytes+len(body) > xc.maxBytes {
		var victimKey string
		var oldest time.Time
		for k, e := range xc.entries {
			if victimKey == "" || e.lastUsed.Before(oldest) {
				victimKey = k
				oldest = e.lastUsed
			}
		}
		if victimKey == "" {
			break
		}
		xc.totalBytes -= len(xc.entries[victimKey].body)
		delete(xc.entries, victimKey)
	}

	copied := append([]byte(nil), body...)
	xc.entries[key] = &cacheEntry{
		body:      copied,
		fetchedAt: fetchedAt,
		expiresAt: now.Add(xc.ttl),
		lastUsed:  now,
	}
	xc.totalBytes += len(copied)
	return true
}

func originKeyFromURL(u *url.URL) string {
	if u == nil {
		return ""
	}
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Hostname()) + ":" + canonicalPort(u)
}

func equalFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

// ValidateLoopbackBaseURL strictly validates and canonicalizes a SENADO_BASE_URL override
// for local testing only. Accepts only origin-only loopback URLs (localhost, 127.0.0.1, or [::1],
// with no path other than optional trailing "/"), rejecting empty/whitespace, invalid UTF-8,
// non-loopback or unlisted loopback hosts, Unicode lookalikes, unbracketed IPv6 authorities,
// userinfo, paths, queries, fragments, IPv6 zone IDs, and empty ports, and lowercases scheme and host.
func ValidateLoopbackBaseURL(raw string) (string, error) {
	if !utf8.ValidString(raw) {
		return "", &ValidationError{Message: "SENADO_BASE_URL must be valid UTF-8"}
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", &ValidationError{Message: "SENADO_BASE_URL must not be empty"}
	}
	if HasControlChars(trimmed) {
		return "", &ValidationError{Message: "SENADO_BASE_URL must not contain control characters"}
	}
	if strings.Contains(trimmed, "#") {
		return "", &ValidationError{Message: "SENADO_BASE_URL must not contain a fragment"}
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", &ValidationError{Message: "SENADO_BASE_URL is not a valid URL"}
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", &ValidationError{Message: "SENADO_BASE_URL must use http or https"}
	}
	if u.User != nil {
		return "", &ValidationError{Message: "SENADO_BASE_URL must not include credentials"}
	}
	if u.RawQuery != "" || u.ForceQuery {
		return "", &ValidationError{Message: "SENADO_BASE_URL must not include query parameters"}
	}
	if u.Fragment != "" {
		return "", &ValidationError{Message: "SENADO_BASE_URL must not include a fragment"}
	}
	if u.RawPath != "" || (u.Path != "" && u.Path != "/") {
		return "", &ValidationError{Message: "SENADO_BASE_URL must be an origin without a path"}
	}
	if u.Host == "" {
		return "", &ValidationError{Message: "SENADO_BASE_URL must include a loopback host"}
	}
	if strings.HasSuffix(u.Host, ":") {
		return "", &ValidationError{Message: "SENADO_BASE_URL must not contain an empty port"}
	}
	if strings.Count(u.Host, ":") > 1 && !strings.HasPrefix(u.Host, "[") {
		return "", &ValidationError{Message: "SENADO_BASE_URL IPv6 addresses must be enclosed in brackets"}
	}
	host := u.Hostname()
	port := u.Port()
	if port != "" {
		p, err := ParseStrictBase10Int(port)
		if err != nil || p < 1 || p > 65535 {
			return "", &ValidationError{Message: "SENADO_BASE_URL has an invalid port"}
		}
	}
	if !isAllowedLoopbackHost(host) {
		return "", &ValidationError{Message: "SENADO_BASE_URL is restricted to loopback hosts (localhost, 127.0.0.1, ::1)"}
	}
	u.Scheme = scheme
	u.Path = ""
	u.RawPath = ""
	canonHost := strings.ToLower(host)
	if port != "" {
		u.Host = net.JoinHostPort(canonHost, port)
	} else if strings.Contains(canonHost, ":") {
		u.Host = "[" + canonHost + "]"
	} else {
		u.Host = canonHost
	}
	return strings.TrimRight(u.String(), "/"), nil
}

func isAllowedLoopbackHost(host string) bool {
	if equalFoldASCII(host, "localhost") {
		return true
	}
	return host == "127.0.0.1" || host == "::1"
}

// Client is a hardened read-only HTTP GET client for Spain's Senate Open Data XML portal.
type Client struct {
	baseURL           string
	loopbackOnly      bool
	httpClient        *http.Client
	minInterval       time.Duration
	retryDelay        time.Duration
	cacheTTL          time.Duration
	cacheMaxItems     int
	cacheMaxBytes     int
	nowFunc           func() time.Time
	sleepFunc         func(context.Context, time.Duration) error
	customMinInterval bool
	customClock       bool
	customSleep       bool
	pacer             *originPacer
	cache             *xmlCache
}

func hardenTransport(tr *http.Transport, loopbackOnly bool) *http.Transport {
	trCopy := tr.Clone()
	// Prevent transparent HTTP/1.1 keep-alive replays and HTTP/2 multiplexed replays
	// that would bypass origin pacing and the single-retry budget (H01).
	// Use Go 1.24+ http.Protocols (HTTP/1 only) and clear any cloned h2 NextProtos
	// so TLS ALPN never negotiates HTTP/2 without an HTTP/2 handler.
	trCopy.DisableKeepAlives = true
	trCopy.ForceAttemptHTTP2 = false
	trCopy.TLSNextProto = nil
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	trCopy.Protocols = &protocols
	if trCopy.TLSClientConfig != nil {
		trCopy.TLSClientConfig = trCopy.TLSClientConfig.Clone()
		trCopy.TLSClientConfig.NextProtos = nil
	}
	if trCopy.ResponseHeaderTimeout == 0 {
		trCopy.ResponseHeaderTimeout = defaultResponseHeaderTimeout
	}
	if loopbackOnly {
		trCopy.Proxy = nil
		trCopy.DialContext = makeLoopbackDialContext()
	}
	return trCopy
}

// NewClient constructs a hardened read-only Senado client with >= 60s per-origin pacing
// (www.senado.es robots.txt Crawl-delay: 60) and a bounded 10-minute read-through XML cache.
func NewClient(opts ...ClientOption) *Client {
	c := &Client{
		baseURL:       DefaultBaseURL,
		minInterval:   defaultMinInterval,
		retryDelay:    defaultRetryDelay,
		cacheTTL:      defaultCacheTTL,
		cacheMaxItems: defaultCacheMaxItems,
		cacheMaxBytes: defaultCacheMaxBytes,
		nowFunc:       time.Now,
		sleepFunc:     defaultSleepCtx,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if !c.customClock && !c.customSleep && c.minInterval == defaultMinInterval {
		c.pacer = defaultSharedPacer
	} else {
		c.pacer = newOriginPacer(c.minInterval, c.nowFunc, c.sleepFunc)
	}
	c.cache = newXMLCache(c.cacheTTL, c.cacheMaxItems, c.cacheMaxBytes, c.nowFunc)
	redirectChecker := makeRedirectChecker(c.baseURL)

	var baseRT http.RoundTripper
	if c.httpClient == nil {
		baseRT = hardenTransport(http.DefaultTransport.(*http.Transport), c.loopbackOnly)
		c.httpClient = &http.Client{
			Transport:     &pacingRoundTripper{base: baseRT, pacer: c.pacer},
			CheckRedirect: redirectChecker,
		}
	} else {
		cloned := *c.httpClient
		cloned.CheckRedirect = redirectChecker
		switch tr := cloned.Transport.(type) {
		case nil:
			baseRT = hardenTransport(http.DefaultTransport.(*http.Transport), c.loopbackOnly)
		case *http.Transport:
			baseRT = hardenTransport(tr, c.loopbackOnly)
		default:
			baseRT = tr
		}
		cloned.Transport = &pacingRoundTripper{base: baseRT, pacer: c.pacer}
		c.httpClient = &cloned
	}
	return c
}

func makeLoopbackDialContext() func(ctx context.Context, network, addr string) (net.Conn, error) {
	dialer := &net.Dialer{
		Timeout:   15 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, &nonRetryableError{err: &UpstreamError{Message: "loopback override blocked invalid dial address"}}
		}
		if !isAllowedLoopbackHost(host) {
			return nil, &nonRetryableError{err: &UpstreamError{Message: "loopback override blocked non-loopback dial target"}}
		}
		if ip := net.ParseIP(host); ip != nil {
			if !ip.IsLoopback() {
				return nil, &nonRetryableError{err: &UpstreamError{Message: "loopback override blocked non-loopback IP"}}
			}
			return dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		}
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil || len(ips) == 0 {
			return nil, &UpstreamError{Message: "failed to resolve loopback host"}
		}
		var firstErr error
		for _, ipAddr := range ips {
			if !ipAddr.IP.IsLoopback() {
				return nil, &nonRetryableError{err: &UpstreamError{Message: "loopback host resolved to non-loopback IP (blocked)"}}
			}
			conn, derr := dialer.DialContext(ctx, network, net.JoinHostPort(ipAddr.IP.String(), port))
			if derr == nil {
				return conn, nil
			}
			if firstErr == nil {
				firstErr = derr
			}
		}
		if firstErr != nil {
			return nil, firstErr
		}
		return nil, &nonRetryableError{err: &UpstreamError{Message: "no loopback address available"}}
	}
}

func canonicalPort(u *url.URL) string {
	if p := u.Port(); p != "" {
		return p
	}
	if equalFoldASCII(u.Scheme, "https") {
		return "443"
	}
	return "80"
}

func canonicalQuery(raw string) (string, bool) {
	vals, err := url.ParseQuery(raw)
	if err != nil {
		return "", false
	}
	return vals.Encode(), true
}

// makeRedirectChecker enforces strict RFC 6454 origin parity (scheme, host, port),
// canonical path parity, and canonical query parity (blocking redirects that alter tipoFich/legis
// or inject foreign parameters) without leaking raw redirect destination URLs.
// Per-hop crawl pacing is enforced automatically by pacingRoundTripper.RoundTrip.
func makeRedirectChecker(baseRaw string) func(req *http.Request, via []*http.Request) error {
	baseU, _ := url.Parse(baseRaw)
	return func(req *http.Request, via []*http.Request) error {
		if len(via) > maxRedirects {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream exceeded redirect limit"}}
		}
		orig := baseU
		if orig == nil && len(via) > 0 {
			orig = via[0].URL
		}
		if orig == nil || req.URL == nil || len(via) == 0 || via[0].URL == nil {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect target could not be verified"}}
		}
		if !equalFoldASCII(orig.Scheme, req.URL.Scheme) {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream attempted cross-scheme redirect (blocked)"}}
		}
		if !equalFoldASCII(orig.Hostname(), req.URL.Hostname()) || canonicalPort(orig) != canonicalPort(req.URL) {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream attempted cross-origin redirect (blocked)"}}
		}
		if req.URL.User != nil {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect contained credentials (blocked)"}}
		}
		if req.URL.Fragment != "" {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect contained unexpected fragment (blocked)"}}
		}
		origPath := via[0].URL.EscapedPath()
		targetEscaped := req.URL.EscapedPath()
		if req.URL.RawPath != "" ||
			strings.ContainsAny(targetEscaped, "\\") ||
			strings.Contains(strings.ToLower(targetEscaped), "%2f") ||
			strings.Contains(strings.ToLower(targetEscaped), "%5c") ||
			strings.Contains(targetEscaped, "..") ||
			targetEscaped != origPath {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream attempted redirect outside permitted service path (blocked)"}}
		}
		origQ, okOrig := canonicalQuery(via[0].URL.RawQuery)
		targetQ, okTarget := canonicalQuery(req.URL.RawQuery)
		if !okOrig || !okTarget || origQ != targetQ || req.URL.ForceQuery != via[0].URL.ForceQuery {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream attempted redirect with altered query parameters (blocked)"}}
		}
		return nil
	}
}

func (c *Client) datasetEndpoint(tipoFich int, legis int) (endpoint, cacheKey string) {
	q := url.Values{}
	q.Set("tipoFich", strconv.Itoa(tipoFich))
	if legis > 0 {
		q.Set("legis", strconv.Itoa(legis))
	}
	encoded := q.Encode()
	return c.baseURL + PathOpenData + "?" + encoded, encoded
}

// fetchDataset fetches raw XML for a dataset, using the bounded read-through cache when warm,
// coalescing simultaneous in-flight callers even on uncacheable or failed outcomes (M03),
// and ensuring canceled owners never populate the cache (M04).
func (c *Client) fetchDataset(ctx context.Context, tipoFich, legis int, routeLabel string, parseFn func([]byte) error) (time.Time, bool, error) {
	endpoint, cacheKey := c.datasetEndpoint(tipoFich, legis)

	isLeader, out, finish := c.cache.acquireOrWait(ctx, cacheKey)
	if !isLeader {
		if out.err != nil {
			return time.Time{}, false, out.err
		}
		if err := ctx.Err(); err != nil {
			return time.Time{}, false, err
		}
		if err := parseFn(out.body); err != nil {
			return time.Time{}, false, err
		}
		return out.fetchedAt, out.cached, nil
	}

	finished := false
	defer func() {
		if !finished {
			finish(nil, time.Time{}, context.Canceled, false, true)
		}
	}()

	body, err := c.getBytes(ctx, endpoint, "application/xml, text/xml", routeLabel)
	if err != nil {
		abandoned := errors.Is(err, context.Canceled) || ctx.Err() != nil
		finish(nil, time.Time{}, err, false, abandoned)
		finished = true
		return time.Time{}, false, err
	}
	fetchedAt := c.nowFunc().UTC()

	// Check cancellation before parsing (M04).
	if cerr := ctx.Err(); cerr != nil {
		finish(nil, time.Time{}, cerr, false, true)
		finished = true
		return time.Time{}, false, cerr
	}

	if err := parseFn(body); err != nil {
		abandoned := errors.Is(err, context.Canceled) || ctx.Err() != nil
		finish(nil, time.Time{}, err, false, abandoned)
		finished = true
		return time.Time{}, false, err
	}

	// Check cancellation right after parsing and before cache publication (M04).
	if cerr := ctx.Err(); cerr != nil {
		finish(nil, time.Time{}, cerr, false, true)
		finished = true
		return time.Time{}, false, cerr
	}

	finish(body, fetchedAt, nil, true, false)
	finished = true
	return fetchedAt, false, nil
}

func validateDeclaredLegislature(declared string, requested int, kind string) error {
	s := strings.TrimSpace(declared)
	if s == "" {
		return nil
	}
	n, ok := ParseLegislatureNumber(s)
	if !ok {
		return &UpstreamError{Message: fmt.Sprintf("%s XML declared unrecognized legislature %q for requested legislature %d", kind, s, requested)}
	}
	if n != requested {
		return &UpstreamError{Message: fmt.Sprintf("%s XML declared legislature %q, which contradicts requested legislature %d", kind, s, requested)}
	}
	return nil
}

func reversedFullName(first, last string) string {
	if first == "" || last == "" {
		return ""
	}
	return last + ", " + first
}

// --- Public Dataset Methods ---

// Groups fetches parliamentary groups and parties (tipoFich=4&legis=<L>).
func (c *Client) Groups(ctx context.Context, opts GroupsOptions) (*GroupsResult, error) {
	opts, err := ValidateGroupsOptions(opts)
	if err != nil {
		return nil, err
	}
	var parsed parsedGroups
	fetchedAt, cached, err := c.fetchDataset(ctx, TipoFichGroups, opts.Legislature, "senado_groups", func(b []byte) error {
		var perr error
		parsed, perr = ParseGroupsXML(ctx, b)
		if perr != nil {
			return perr
		}
		return validateDeclaredLegislature(parsed.LegislatureXML, opts.Legislature, "groups")
	})
	if err != nil {
		return nil, err
	}

	foldedQ := FoldLatinSearch(opts.Query)
	filtered := make([]ParliamentaryGroup, 0, len(parsed.Groups))
	for i, g := range parsed.Groups {
		if i&31 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if foldedQ != "" && !groupMatches(g, foldedQ) {
			continue
		}
		filtered = append(filtered, g)
	}

	return &GroupsResult{
		Legislature:    opts.Legislature,
		RetrievedAt:    fetchedAt.Format(time.RFC3339),
		Cached:         cached,
		Query:          opts.Query,
		TotalInDataset: len(parsed.Groups),
		Count:          len(filtered),
		Groups:         filtered,
		Notes:          []string{RobotsPolicyNote},
		Warnings:       parsed.Warnings,
		License:        LicenseAttribution,
		Source:         SourceGroups,
	}, nil
}

func groupMatches(g ParliamentaryGroup, foldedQ string) bool {
	if strings.Contains(FoldLatinSearch(g.Name), foldedQ) ||
		strings.Contains(FoldLatinSearch(g.Acronym), foldedQ) ||
		strings.Contains(FoldLatinSearch(g.Code), foldedQ) {
		return true
	}
	for _, p := range g.Parties {
		if strings.Contains(FoldLatinSearch(p.Name), foldedQ) ||
			strings.Contains(FoldLatinSearch(p.Acronym), foldedQ) ||
			strings.Contains(FoldLatinSearch(p.Code), foldedQ) {
			return true
		}
	}
	return false
}

// Organigrama fetches the Senate's organizational chart (tipoFich=5).
func (c *Client) Organigrama(ctx context.Context, opts OrganigramaOptions) (*OrganigramaResult, error) {
	opts, err := ValidateOrganigramaOptions(opts)
	if err != nil {
		return nil, err
	}
	var parsed parsedOrganigrama
	fetchedAt, cached, err := c.fetchDataset(ctx, TipoFichOrganigrama, 0, "senado_organigrama", func(b []byte) error {
		var perr error
		parsed, perr = ParseOrganigramaXML(ctx, b)
		return perr
	})
	if err != nil {
		return nil, err
	}

	foldedQ := FoldLatinSearch(opts.Query)
	foldedType := FoldLatinSearch(opts.UnitType)
	matched := make([]OrganigramaUnit, 0, len(parsed.Units))
	skippedMissingLevel := 0
	for i, u := range parsed.Units {
		if i&31 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if opts.Level != nil {
			if u.Level == nil {
				skippedMissingLevel++
				continue
			}
			if *u.Level != *opts.Level {
				continue
			}
		}
		if foldedType != "" && !strings.Contains(FoldLatinSearch(u.UnitType), foldedType) {
			continue
		}
		if foldedQ != "" &&
			!strings.Contains(FoldLatinSearch(u.Name), foldedQ) &&
			!strings.Contains(FoldLatinSearch(u.OfficialName), foldedQ) &&
			!strings.Contains(FoldLatinSearch(u.Head), foldedQ) &&
			!strings.Contains(FoldLatinSearch(u.Code), foldedQ) {
			continue
		}
		matched = append(matched, u)
	}

	warnings := append([]string(nil), parsed.Warnings...)
	if opts.Level != nil && skippedMissingLevel > 0 {
		if len(parsed.Units) > 0 && skippedMissingLevel == len(parsed.Units) {
			return nil, &UpstreamError{Message: "organigrama dataset contained no parseable <nivel> values to evaluate --level filter"}
		}
		warnings = append(warnings, fmt.Sprintf("skipped %d unit(s) with missing or unparseable <nivel> while filtering by --level", skippedMissingLevel))
	}

	totalMatching := len(matched)
	if opts.Limit > 0 && len(matched) > opts.Limit {
		matched = matched[:opts.Limit]
	}

	return &OrganigramaResult{
		RetrievedAt:    fetchedAt.Format(time.RFC3339),
		Cached:         cached,
		Query:          opts.Query,
		UnitType:       opts.UnitType,
		Level:          opts.Level,
		TotalInDataset: len(parsed.Units),
		TotalMatching:  totalMatching,
		Count:          len(matched),
		Units:          matched,
		Notes:          []string{RobotsPolicyNote},
		Warnings:       warnings,
		License:        LicenseAttribution,
		Source:         SourceOrganigrama,
	}, nil
}

// Committees fetches parliamentary committees (tipoFich=7&legis=<L>).
func (c *Client) Committees(ctx context.Context, opts CommitteesOptions) (*CommitteesResult, error) {
	opts, err := ValidateCommitteesOptions(opts)
	if err != nil {
		return nil, err
	}
	var parsed parsedCommittees
	fetchedAt, cached, err := c.fetchDataset(ctx, TipoFichCommittees, opts.Legislature, "senado_committees", func(b []byte) error {
		var perr error
		parsed, perr = ParseCommitteesXML(ctx, b)
		if perr != nil {
			return perr
		}
		return validateDeclaredLegislature(parsed.LegislatureXML, opts.Legislature, "committees")
	})
	if err != nil {
		return nil, err
	}

	foldedQ := FoldLatinSearch(opts.Query)
	matched := make([]Committee, 0, len(parsed.Committees))
	for i, cm := range parsed.Committees {
		if i&31 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if foldedQ != "" &&
			!strings.Contains(FoldLatinSearch(cm.Name), foldedQ) &&
			!strings.Contains(FoldLatinSearch(cm.ShortName), foldedQ) &&
			!strings.Contains(FoldLatinSearch(cm.Code), foldedQ) &&
			!strings.Contains(FoldLatinSearch(cm.Class), foldedQ) {
			continue
		}
		matched = append(matched, cm)
	}

	totalMatching := len(matched)
	if opts.Limit > 0 && len(matched) > opts.Limit {
		matched = matched[:opts.Limit]
	}

	return &CommitteesResult{
		Legislature:    opts.Legislature,
		LegislatureXML: parsed.LegislatureXML,
		RetrievedAt:    fetchedAt.Format(time.RFC3339),
		Cached:         cached,
		Query:          opts.Query,
		TotalInDataset: len(parsed.Committees),
		TotalMatching:  totalMatching,
		Count:          len(matched),
		Committees:     matched,
		Notes:          []string{RobotsPolicyNote},
		Warnings:       parsed.Warnings,
		License:        LicenseAttribution,
		Source:         SourceCommittees,
	}, nil
}

// Initiatives fetches legislative initiatives (tipoFich=9&legis=<L>).
func (c *Client) Initiatives(ctx context.Context, opts InitiativesOptions) (*InitiativesResult, error) {
	opts, err := ValidateInitiativesOptions(opts)
	if err != nil {
		return nil, err
	}
	var parsed parsedInitiatives
	fetchedAt, cached, err := c.fetchDataset(ctx, TipoFichInitiatives, opts.Legislature, "senado_initiatives", func(b []byte) error {
		var perr error
		parsed, perr = ParseInitiativesXML(ctx, b)
		if perr != nil {
			return perr
		}
		return validateDeclaredLegislature(parsed.LegislatureXML, opts.Legislature, "initiatives")
	})
	if err != nil {
		return nil, err
	}

	foldedQ := FoldLatinSearch(opts.Query)
	foldedType := FoldLatinSearch(opts.ExpedientType)
	matched := make([]Initiative, 0, len(parsed.Initiatives))
	for i, item := range parsed.Initiatives {
		if i&31 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if foldedType != "" && !strings.Contains(FoldLatinSearch(item.ExpedientType), foldedType) {
			continue
		}
		if foldedQ != "" &&
			!strings.Contains(FoldLatinSearch(item.Title), foldedQ) &&
			!strings.Contains(FoldLatinSearch(item.ExpedientNumber), foldedQ) &&
			!strings.Contains(FoldLatinSearch(item.ExpedientType), foldedQ) {
			continue
		}
		matched = append(matched, item)
	}

	totalMatching := len(matched)
	if opts.Limit > 0 && len(matched) > opts.Limit {
		matched = matched[:opts.Limit]
	}

	return &InitiativesResult{
		Legislature:    opts.Legislature,
		RetrievedAt:    fetchedAt.Format(time.RFC3339),
		Cached:         cached,
		Query:          opts.Query,
		ExpedientType:  opts.ExpedientType,
		TotalInDataset: len(parsed.Initiatives),
		TotalMatching:  totalMatching,
		Count:          len(matched),
		Initiatives:    matched,
		Notes:          []string{RobotsPolicyNote},
		Warnings:       parsed.Warnings,
		License:        LicenseAttribution,
		Source:         SourceInitiatives,
	}, nil
}

// Senators fetches all historical senators since 1977 (tipoFich=10) and applies optional client-side filters.
func (c *Client) Senators(ctx context.Context, opts SenatorsOptions) (*SenatorsResult, error) {
	opts, err := ValidateSenatorsOptions(opts)
	if err != nil {
		return nil, err
	}
	var parsed parsedSenators
	fetchedAt, cached, err := c.fetchDataset(ctx, TipoFichSenators, 0, "senado_senators", func(b []byte) error {
		var perr error
		parsed, perr = ParseSenatorsXML(ctx, b)
		return perr
	})
	if err != nil {
		return nil, err
	}

	foldedGroup := FoldLatinSearch(opts.Group)
	foldedParty := FoldLatinSearch(opts.Party)
	foldedQ := FoldLatinSearch(opts.Query)

	indeterminateLegis := 0
	matched := make([]Senator, 0, len(parsed.Senators))
	for i, s := range parsed.Senators {
		if i&31 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if opts.Legislature > 0 {
			term, ok := ParseLegislatureNumber(s.Legislature)
			if !ok {
				indeterminateLegis++
				continue
			}
			if term != opts.Legislature {
				continue
			}
		}
		if foldedGroup != "" && !senatorMatchesGroup(s, foldedGroup) {
			continue
		}
		if foldedParty != "" && !senatorMatchesParty(s, foldedParty) {
			continue
		}
		if foldedQ != "" && !senatorMatchesQuery(s, foldedQ) {
			continue
		}
		matched = append(matched, s)
	}

	warnings := append([]string(nil), parsed.Warnings...)
	if opts.Legislature > 0 && indeterminateLegis > 0 {
		if len(parsed.Senators) > 0 && indeterminateLegis == len(parsed.Senators) {
			return nil, &UpstreamError{Message: "senators dataset contained no parseable <legislatura> values to evaluate --legis filter"}
		}
		warnings = append(warnings, fmt.Sprintf("excluded %d senator record(s) with missing or unrecognized <legislatura> while filtering by --legis %d", indeterminateLegis, opts.Legislature))
	}

	totalMatching := len(matched)
	if opts.Limit > 0 && len(matched) > opts.Limit {
		matched = matched[:opts.Limit]
	}

	notes := []string{HistoricalSenatorsNote, RobotsPolicyNote}
	if opts.Party != "" {
		notes = append(notes, "The historical tipoFich=10 XML exposes parliamentary group fields rather than a dedicated political party element on most records; --party matches explicit party fields when present and falls back to reliable parliamentary group fields otherwise (use hemiciclo or groups for explicit current-legislature party breakdowns).")
	}

	var legPtr *int
	if opts.Legislature > 0 {
		l := opts.Legislature
		legPtr = &l
	}

	return &SenatorsResult{
		Legislature:    legPtr,
		Group:          opts.Group,
		Party:          opts.Party,
		Query:          opts.Query,
		RetrievedAt:    fetchedAt.Format(time.RFC3339),
		Cached:         cached,
		TotalInDataset: len(parsed.Senators),
		TotalMatching:  totalMatching,
		Count:          len(matched),
		Senators:       matched,
		Notes:          notes,
		Warnings:       warnings,
		License:        LicenseAttribution,
		Source:         SourceSenators,
	}, nil
}

func senatorMatchesGroup(s Senator, foldedGroup string) bool {
	if s.GroupColumnsShifted {
		// On shifted upstream records, grupoCod carries appointment text and grupoSiglas carries
		// the numeric group code while grupoNombre carries the group acronym; never match
		// appointment text as a parliamentary group (M08).
		if strings.Contains(FoldLatinSearch(s.GroupName), foldedGroup) {
			return true
		}
		if isDigitsOnly(s.GroupAcronym) && strings.Contains(FoldLatinSearch(s.GroupAcronym), foldedGroup) {
			return true
		}
		return false
	}
	return strings.Contains(FoldLatinSearch(s.GroupCode), foldedGroup) ||
		strings.Contains(FoldLatinSearch(s.GroupAcronym), foldedGroup) ||
		strings.Contains(FoldLatinSearch(s.GroupName), foldedGroup)
}

func senatorMatchesParty(s Senator, foldedParty string) bool {
	hasExplicitParty := s.Party != "" || s.PartyName != "" || s.PartyAcronym != ""
	if hasExplicitParty {
		return strings.Contains(FoldLatinSearch(s.Party), foldedParty) ||
			strings.Contains(FoldLatinSearch(s.PartyName), foldedParty) ||
			strings.Contains(FoldLatinSearch(s.PartyAcronym), foldedParty)
	}
	return senatorMatchesGroup(s, foldedParty)
}

func senatorMatchesQuery(s Senator, foldedQ string) bool {
	if strings.Contains(FoldLatinSearch(s.FullName), foldedQ) {
		return true
	}
	if rev := reversedFullName(s.FirstName, s.LastName); rev != "" && strings.Contains(FoldLatinSearch(rev), foldedQ) {
		return true
	}
	return strings.Contains(FoldLatinSearch(s.OriginPlace), foldedQ) ||
		strings.Contains(FoldLatinSearch(s.OriginLabel), foldedQ) ||
		senatorMatchesGroup(s, foldedQ) ||
		strings.Contains(FoldLatinSearch(s.Party), foldedQ) ||
		strings.Contains(FoldLatinSearch(s.PartyName), foldedQ) ||
		strings.Contains(FoldLatinSearch(s.PartyAcronym), foldedQ)
}

// Sessions fetches plenary sessions (tipoFich=14&legis=<L>).
func (c *Client) Sessions(ctx context.Context, opts SessionsOptions) (*SessionsResult, error) {
	opts, err := ValidateSessionsOptions(opts)
	if err != nil {
		return nil, err
	}
	var parsed parsedSessions
	fetchedAt, cached, err := c.fetchDataset(ctx, TipoFichSessions, opts.Legislature, "senado_sessions", func(b []byte) error {
		var perr error
		parsed, perr = ParseSessionsXML(ctx, b)
		if perr != nil {
			return perr
		}
		for _, s := range parsed.Sessions {
			if err := validateDeclaredLegislature(s.Legislature, opts.Legislature, "sessions"); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	foldedQ := FoldLatinSearch(opts.Query)
	hasDateFilter := opts.From != "" || opts.Until != ""
	skippedUnparseableDate := 0
	matched := make([]PlenarySession, 0, len(parsed.Sessions))

	for i, s := range parsed.Sessions {
		if i&31 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if hasDateFilter {
			iso := s.parsedISODate
			if iso == "" {
				skippedUnparseableDate++
				continue
			}
			if opts.From != "" && iso < opts.From {
				continue
			}
			if opts.Until != "" && iso > opts.Until {
				continue
			}
		}
		if foldedQ != "" &&
			!strings.Contains(FoldLatinSearch(s.Title), foldedQ) &&
			!strings.Contains(FoldLatinSearch(s.StartDate), foldedQ) {
			continue
		}
		matched = append(matched, s)
	}

	warnings := append([]string(nil), parsed.Warnings...)
	if hasDateFilter && skippedUnparseableDate > 0 {
		if len(parsed.Sessions) > 0 && skippedUnparseableDate == len(parsed.Sessions) {
			return nil, &UpstreamError{Message: "sessions dataset contained no parseable dates to evaluate date range filter"}
		}
		warnings = append(warnings, fmt.Sprintf("skipped %d session(s) with missing or unparseable start date while applying date filter", skippedUnparseableDate))
	}

	totalMatching := len(matched)
	if opts.Limit > 0 && len(matched) > opts.Limit {
		matched = matched[:opts.Limit]
	}

	return &SessionsResult{
		Legislature:    opts.Legislature,
		RetrievedAt:    fetchedAt.Format(time.RFC3339),
		Cached:         cached,
		Query:          opts.Query,
		From:           opts.From,
		Until:          opts.Until,
		TotalInDataset: len(parsed.Sessions),
		TotalMatching:  totalMatching,
		Count:          len(matched),
		Sessions:       matched,
		Notes:          []string{RobotsPolicyNote},
		Warnings:       warnings,
		License:        LicenseAttribution,
		Source:         SourceSessions,
	}, nil
}

// Agenda fetches the parliamentary agenda (tipoFich=19).
func (c *Client) Agenda(ctx context.Context, opts AgendaOptions) (*AgendaResult, error) {
	opts, err := ValidateAgendaOptions(opts)
	if err != nil {
		return nil, err
	}
	var parsed parsedAgenda
	fetchedAt, cached, err := c.fetchDataset(ctx, TipoFichAgenda, 0, "senado_agenda", func(b []byte) error {
		var perr error
		parsed, perr = ParseAgendaXML(ctx, b)
		return perr
	})
	if err != nil {
		return nil, err
	}

	foldedQ := FoldLatinSearch(opts.Query)
	foldedSenator := FoldLatinSearch(opts.Senator)
	hasDateFilter := opts.From != "" || opts.Until != ""
	skippedUnparseableDate := 0
	matched := make([]AgendaEntry, 0, len(parsed.Entries))

	for i, e := range parsed.Entries {
		if i&31 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if hasDateFilter {
			iso := e.parsedISODate
			if iso == "" {
				skippedUnparseableDate++
				continue
			}
			if opts.From != "" && iso < opts.From {
				continue
			}
			if opts.Until != "" && iso > opts.Until {
				continue
			}
		}
		if foldedSenator != "" {
			rev := reversedFullName(e.FirstName, e.LastName)
			if !strings.Contains(FoldLatinSearch(e.FullName), foldedSenator) &&
				(rev == "" || !strings.Contains(FoldLatinSearch(rev), foldedSenator)) {
				continue
			}
		}
		if foldedQ != "" &&
			!strings.Contains(FoldLatinSearch(e.Activity), foldedQ) &&
			!strings.Contains(FoldLatinSearch(e.Location), foldedQ) &&
			!strings.Contains(FoldLatinSearch(e.FullName), foldedQ) {
			continue
		}
		matched = append(matched, e)
	}

	warnings := append([]string(nil), parsed.Warnings...)
	if hasDateFilter && skippedUnparseableDate > 0 {
		if len(parsed.Entries) > 0 && skippedUnparseableDate == len(parsed.Entries) {
			return nil, &UpstreamError{Message: "agenda dataset contained no parseable dates to evaluate date range filter"}
		}
		warnings = append(warnings, fmt.Sprintf("skipped %d agenda entry(s) with missing or unparseable date while applying date filter", skippedUnparseableDate))
	}

	totalMatching := len(matched)
	if opts.Limit > 0 && len(matched) > opts.Limit {
		matched = matched[:opts.Limit]
	}

	return &AgendaResult{
		ReportDate:     parsed.ReportDate,
		RetrievedAt:    fetchedAt.Format(time.RFC3339),
		Cached:         cached,
		Query:          opts.Query,
		Senator:        opts.Senator,
		From:           opts.From,
		Until:          opts.Until,
		TotalInDataset: len(parsed.Entries),
		TotalMatching:  totalMatching,
		Count:          len(matched),
		Entries:        matched,
		Notes:          []string{RobotsPolicyNote},
		Warnings:       warnings,
		License:        LicenseAttribution,
		Source:         SourceAgenda,
	}, nil
}

// Hemiciclo fetches the current Senate hemiciclo seat composition (tipoFich=20).
func (c *Client) Hemiciclo(ctx context.Context, opts HemicicloOptions) (*HemicicloResult, error) {
	opts, err := ValidateHemicicloOptions(opts)
	if err != nil {
		return nil, err
	}
	var parsed parsedHemiciclo
	fetchedAt, cached, err := c.fetchDataset(ctx, TipoFichHemiciclo, 0, "senado_hemiciclo", func(b []byte) error {
		var perr error
		parsed, perr = ParseHemicicloXML(ctx, b)
		return perr
	})
	if err != nil {
		return nil, err
	}

	foldedParty := FoldLatinSearch(opts.Party)
	foldedComm := FoldLatinSearch(opts.Community)
	foldedConst := FoldLatinSearch(opts.Constituency)
	foldedQ := FoldLatinSearch(opts.Query)

	matched := make([]HemicicloSeat, 0, len(parsed.Seats))
	for i, s := range parsed.Seats {
		if i&31 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if foldedParty != "" && !strings.Contains(FoldLatinSearch(s.Party), foldedParty) {
			continue
		}
		if foldedComm != "" && !strings.Contains(FoldLatinSearch(s.AutonomousCommunity), foldedComm) {
			continue
		}
		if foldedConst != "" && !strings.Contains(FoldLatinSearch(s.Constituency), foldedConst) {
			continue
		}
		if foldedQ != "" &&
			!strings.Contains(FoldLatinSearch(s.FullName), foldedQ) &&
			!strings.Contains(FoldLatinSearch(s.Party), foldedQ) &&
			!strings.Contains(FoldLatinSearch(s.Constituency), foldedQ) &&
			!strings.Contains(FoldLatinSearch(s.AutonomousCommunity), foldedQ) &&
			!strings.Contains(FoldLatinSearch(s.SeatNumber), foldedQ) {
			continue
		}
		matched = append(matched, s)
	}

	totalMatching := len(matched)
	if opts.Limit > 0 && len(matched) > opts.Limit {
		matched = matched[:opts.Limit]
	}

	notes := []string{RobotsPolicyNote}
	if len(parsed.Seats) < hemicicloLowSeatLimit {
		if parsed.SkippedEmpty == 0 && parsed.IncompleteCount == 0 {
			notes = append(notes, fmt.Sprintf("This hemiciclo snapshot contains %d seat(s) (fewer than %d); this can occur during Cortes Generales dissolution, electoral transitions, or partial parliamentary renewals and is reported verbatim without assuming 265 seats.", len(parsed.Seats), hemicicloLowSeatLimit))
		} else {
			notes = append(notes, fmt.Sprintf("This hemiciclo snapshot retained %d non-blank seat record(s) from %d source <escaño> element(s) (skipped %d completely blank element(s); %d partially populated record(s) lacked seat number, senator name, and party; fewer than %d retained seats).", len(parsed.Seats), parsed.SourceRecords, parsed.SkippedEmpty, parsed.IncompleteCount, hemicicloLowSeatLimit))
		}
	}

	return &HemicicloResult{
		Legislature:    parsed.Legislature,
		ReportDate:     parsed.ReportDate,
		RetrievedAt:    fetchedAt.Format(time.RFC3339),
		Cached:         cached,
		Party:          opts.Party,
		Community:      opts.Community,
		Constituency:   opts.Constituency,
		Query:          opts.Query,
		TotalInDataset: len(parsed.Seats),
		TotalMatching:  totalMatching,
		Count:          len(matched),
		Seats:          matched,
		Notes:          notes,
		Warnings:       parsed.Warnings,
		License:        LicenseAttribution,
		Source:         SourceHemiciclo,
	}, nil
}

// --- Low-Level Hardened HTTP GET ---

func (c *Client) getBytes(ctx context.Context, endpoint, accept, routeLabel string) ([]byte, error) {
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultHTTPTimeout)
		defer cancel()
	}

	if _, err := url.Parse(endpoint); err != nil {
		return nil, &UpstreamError{Message: fmt.Sprintf("failed to parse endpoint for %s", routeLabel)}
	}

	var (
		lastErr   error
		notBefore time.Time
	)
	for attempt := 0; attempt < 2; attempt++ {
		if err := ctx.Err(); err != nil {
			if attempt > 0 && lastErr != nil && errors.Is(err, context.DeadlineExceeded) {
				return nil, lastErr
			}
			return nil, err
		}

		reqCtx := withNotBefore(ctx, notBefore)
		body, retryWait, err := c.doSingleGET(reqCtx, endpoint, accept, routeLabel)
		if err == nil {
			return body, nil
		}
		lastErr = err

		var nr *nonRetryableError
		if errors.As(err, &nr) {
			if attempt > 0 && lastErr != nil && errors.Is(nr.err, context.DeadlineExceeded) {
				return nil, nr.err
			}
			return nil, nr.err
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if attempt == 0 {
			if retryWait < 0 {
				return nil, err
			}
			delay := retryWait
			if delay == 0 {
				delay = c.retryDelay
			}
			if c.minInterval > delay {
				delay = c.minInterval
			}
			if delay > 0 {
				if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= delay {
					return nil, err
				}
				notBefore = c.nowFunc().Add(delay)
			}
		}
	}
	return nil, lastErr
}

func isPermanentTLSError(err error) bool {
	if err == nil {
		return false
	}
	var (
		unknownAuth x509.UnknownAuthorityError
		hostErr     x509.HostnameError
		certInvalid x509.CertificateInvalidError
		sysRoots    x509.SystemRootsError
		constraint  x509.ConstraintViolationError
		insecureAlg x509.InsecureAlgorithmError
		critExt     x509.UnhandledCriticalExtension
		verifyErr   *tls.CertificateVerificationError
		recHdrErr   tls.RecordHeaderError
		alertErr    tls.AlertError
	)
	return errors.As(err, &unknownAuth) ||
		errors.As(err, &hostErr) ||
		errors.As(err, &certInvalid) ||
		errors.As(err, &sysRoots) ||
		errors.As(err, &constraint) ||
		errors.As(err, &insecureAlg) ||
		errors.As(err, &critExt) ||
		errors.As(err, &verifyErr) ||
		errors.As(err, &recHdrErr) ||
		errors.As(err, &alertErr)
}

func validateHTTPContentTypeCharset(vals []string, routeLabel string) error {
	if len(vals) == 0 {
		return nil
	}
	var seenCharset string
	for _, raw := range vals {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		_, params, err := mime.ParseMediaType(trimmed)
		if err != nil {
			return &UpstreamError{Message: fmt.Sprintf("Senado de España returned malformed Content-Type header on %s", routeLabel)}
		}
		cs := strings.TrimSpace(strings.ToLower(params["charset"]))
		if cs == "" {
			continue
		}
		if cs != "utf-8" && cs != "utf8" {
			return &UpstreamError{Message: fmt.Sprintf("Senado de España response for %s declared unsupported HTTP charset (expected UTF-8)", routeLabel)}
		}
		if seenCharset != "" && seenCharset != "utf-8" {
			return &UpstreamError{Message: fmt.Sprintf("Senado de España response for %s declared conflicting HTTP charsets", routeLabel)}
		}
		seenCharset = "utf-8"
	}
	return nil
}

func (c *Client) doSingleGET(ctx context.Context, endpoint, accept, routeLabel string) ([]byte, time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("failed to build request for %s", routeLabel)}}
	}
	req.Header.Set("Accept", accept)
	req.Header.Set("User-Agent", userAgent)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, -1, ctx.Err()
		}
		var nr *nonRetryableError
		if errors.As(err, &nr) {
			return nil, -1, nr
		}
		if isPermanentTLSError(err) {
			return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("TLS verification or handshake failed fetching %s", routeLabel)}}
		}
		if isMalformedRedirectError(err) {
			return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("upstream returned malformed redirect target on %s", routeLabel)}}
		}
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return nil, 0, fmt.Errorf("upstream transport timeout on %s: %w", routeLabel, context.DeadlineExceeded)
		}
		return nil, 0, &UpstreamError{Message: fmt.Sprintf("network error fetching %s", routeLabel)}
	}
	defer resp.Body.Close()

	// Classify 403/429 immediately at headers without reading body or retrying.
	if resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusTooManyRequests {
		ra := normalizeRetryAfterValues(resp.Header.Values("Retry-After"))
		return nil, -1, &nonRetryableError{err: &UpstreamError{
			StatusCode: resp.StatusCode,
			Blocked:    true,
			RetryAfter: ra,
			Message:    fmt.Sprintf("Senado de España blocked or rate-limited %s (HTTP %d)", routeLabel, resp.StatusCode),
		}}
	}

	if resp.StatusCode == http.StatusNotFound {
		return nil, -1, &nonRetryableError{err: &NotFoundError{
			Message: fmt.Sprintf("Senado dataset %s not found (HTTP 404)", routeLabel),
		}}
	}

	// Only HTTP 503 (with valid bounded Retry-After or absent Retry-After) is retry-eligible among HTTP errors.
	if resp.StatusCode == http.StatusServiceUnavailable {
		vals := resp.Header.Values("Retry-After")
		normRA := normalizeRetryAfterValues(vals)
		wait, ok := parseBoundedRetryAfterValues(vals, c.nowFunc())
		if !ok {
			return nil, -1, &nonRetryableError{err: &UpstreamError{
				StatusCode: resp.StatusCode,
				RetryAfter: normRA,
				Message:    fmt.Sprintf("Senado de España service unavailable on %s (HTTP 503)", routeLabel),
			}}
		}
		return nil, wait, &UpstreamError{
			StatusCode: resp.StatusCode,
			RetryAfter: normRA,
			Message:    fmt.Sprintf("Senado de España service unavailable on %s (HTTP 503)", routeLabel),
		}
	}

	if resp.StatusCode != http.StatusOK {
		return nil, -1, &nonRetryableError{err: &UpstreamError{
			StatusCode: resp.StatusCode,
			Message:    fmt.Sprintf("Senado de España returned unexpected HTTP %d on %s", resp.StatusCode, routeLabel),
		}}
	}

	if err := validateHTTPContentTypeCharset(resp.Header.Values("Content-Type"), routeLabel); err != nil {
		return nil, -1, &nonRetryableError{err: err}
	}

	limited := io.LimitReader(resp.Body, maxResponseBytes+1)
	body, err := io.ReadAll(limited)
	if err != nil {
		if ctx.Err() != nil {
			return nil, -1, ctx.Err()
		}
		return nil, 0, &UpstreamError{Message: fmt.Sprintf("interrupted response reading %s", routeLabel)}
	}
	if len(body) > maxResponseBytes {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("Senado de España response for %s exceeded %d-byte safety limit", routeLabel, maxResponseBytes)}}
	}
	if !utf8.Valid(body) {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("Senado de España response for %s contained invalid UTF-8", routeLabel)}}
	}
	return body, 0, nil
}

func isMalformedRedirectError(err error) bool {
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr.Err != nil {
		msg := strings.ToLower(urlErr.Err.Error())
		if strings.Contains(msg, "location") || strings.Contains(msg, "invalid url escape") || strings.Contains(msg, "missing protocol scheme") || strings.Contains(msg, "invalid port") {
			return true
		}
	}
	return false
}

func normalizeRetryAfterValues(vals []string) string {
	if len(vals) == 0 {
		return ""
	}
	var canonical string
	for _, raw := range vals {
		norm := normalizeRetryAfterHeader(raw)
		if norm == "" {
			return ""
		}
		if canonical == "" {
			canonical = norm
		} else if canonical != norm {
			return ""
		}
	}
	return canonical
}

func normalizeRetryAfterHeader(raw string) string {
	val := strings.TrimSpace(raw)
	if val == "" || len(val) > 64 {
		return ""
	}
	if isDigitsOnly(val) {
		if len(val) > 10 {
			return ""
		}
		secs, err := strconv.ParseUint(val, 10, 64)
		if err != nil {
			return ""
		}
		return strconv.FormatUint(secs, 10)
	}
	if t, err := http.ParseTime(val); err == nil {
		return t.UTC().Format(http.TimeFormat)
	}
	return ""
}

func parseBoundedRetryAfterValues(vals []string, now time.Time) (time.Duration, bool) {
	if len(vals) == 0 {
		return 0, true
	}
	var (
		resolved time.Duration
		canon    string
		hasVal   bool
	)
	for _, raw := range vals {
		v := strings.TrimSpace(raw)
		if v == "" {
			return -1, false
		}
		norm := normalizeRetryAfterHeader(v)
		if norm == "" {
			return -1, false
		}
		d, ok := parseBoundedRetryAfter(v, now)
		if !ok {
			return -1, false
		}
		if !hasVal {
			resolved = d
			canon = norm
			hasVal = true
		} else if canon != norm {
			return -1, false
		}
	}
	return resolved, true
}

func parseBoundedRetryAfter(val string, now time.Time) (time.Duration, bool) {
	if val == "" {
		return 0, true
	}
	if len(val) > 64 {
		return -1, false
	}
	if isDigitsOnly(val) {
		secs, err := strconv.ParseUint(val, 10, 64)
		if err != nil || secs > maxRetryAfterSecs {
			return -1, false
		}
		return time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(val); err == nil {
		d := t.Sub(now)
		if d < 0 {
			return 0, true
		}
		if d > maxRetryAfterDelay {
			return -1, false
		}
		return d, true
	}
	return -1, false
}

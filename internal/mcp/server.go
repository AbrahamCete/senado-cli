package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/AbrahamCete/senado-cli/internal/senado"
)

const (
	defaultProtocolVersion       = "2025-06-18"
	maxFrameBytes                = 2 << 20 // 2 MiB per JSON-RPC input frame (S5)
	defaultMaxResponseFrame      = 2 << 20 // 2 MiB per serialized JSON-RPC output frame
	defaultMaxQueuedBytes        = 8 << 20 // 8 MiB cumulative queued output byte budget
	defaultMaxRequestIDWireBytes = 4096    // Bounded escaped wire ID cap reserving room for error envelope
	reservedErrorEnvelopeBytes   = 256
	maxConcurrentToolCalls       = 4
	maxInflightToolCalls         = 16
	defaultToolTimeout           = 90 * time.Second // Accommodates one 60s robots.txt crawl-delay cooldown/retry; cancellable via notifications/cancelled
	eofDrainTimeout              = 5 * time.Second
	defaultWriteStallTimeout     = 5 * time.Second
	defaultWriteShutdownTimeout  = 150 * time.Millisecond
	writerQueueCapacity          = maxInflightToolCalls + 16
	maxJSONValidationDepth       = 64
	maxErrorMessageRunes         = 512
)

var errWriteStalled = errors.New("stdout writer stalled: backpressure timeout")

var supportedProtocolVersions = map[string]bool{
	"2024-11-05": true,
	"2025-06-18": true,
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type toolAnnotations struct {
	ReadOnlyHint    bool `json:"readOnlyHint"`
	DestructiveHint bool `json:"destructiveHint"`
	IdempotentHint  bool `json:"idempotentHint"`
	OpenWorldHint   bool `json:"openWorldHint"`
}

type toolDefinition struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema map[string]any  `json:"inputSchema"`
	Annotations toolAnnotations `json:"annotations"`
}

type toolContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type toolCallResult struct {
	Content []toolContent `json:"content"`
	IsError bool          `json:"isError,omitempty"`
}

type readEvent struct {
	line     []byte
	tooLarge bool
	err      error
}

type inflightEntry struct {
	token          uint64
	cancel         context.CancelFunc
	clientCanceled *atomic.Bool
}

type queuedFrame struct {
	payload []byte
	idKey   string
	token   uint64
}

type serveOptions struct {
	toolTimeout          time.Duration
	eofDrainTimeout      time.Duration
	writeStallTimeout    time.Duration
	writeShutdownTimeout time.Duration
	maxResponseFrame     int
	maxQueuedBytes       int
}

func defaultServeOptions() serveOptions {
	return serveOptions{
		toolTimeout:          defaultToolTimeout,
		eofDrainTimeout:      eofDrainTimeout,
		writeStallTimeout:    defaultWriteStallTimeout,
		writeShutdownTimeout: defaultWriteShutdownTimeout,
		maxResponseFrame:     defaultMaxResponseFrame,
		maxQueuedBytes:       defaultMaxQueuedBytes,
	}
}

type byteQueueBudget struct {
	mu      sync.Mutex
	max     int
	used    int
	changed chan struct{}
}

func newByteQueueBudget(max int) *byteQueueBudget {
	return &byteQueueBudget{
		max:     max,
		changed: make(chan struct{}),
	}
}

func (b *byteQueueBudget) acquire(ctx context.Context, writerDone <-chan struct{}, stallC <-chan time.Time, n int) error {
	if n <= 0 || b.max <= 0 {
		return nil
	}
	if n > b.max {
		return errors.New("serialized frame exceeds output queue byte budget")
	}
	for {
		b.mu.Lock()
		if b.used+n <= b.max {
			b.used += n
			b.mu.Unlock()
			return nil
		}
		ch := b.changed
		b.mu.Unlock()

		select {
		case <-ch:
		case <-writerDone:
			return io.ErrClosedPipe
		case <-ctx.Done():
			return ctx.Err()
		case <-stallC:
			return errWriteStalled
		}
	}
}

func (b *byteQueueBudget) release(n int) {
	if n <= 0 || b.max <= 0 {
		return
	}
	b.mu.Lock()
	b.used -= n
	if b.used < 0 {
		b.used = 0
	}
	close(b.changed)
	b.changed = make(chan struct{})
	b.mu.Unlock()
}

// ServeStdio runs a strictly read-only MCP JSON-RPC 2.0 server over stdin/stdout.
func ServeStdio(ctx context.Context, client *senado.Client, version string, stdin io.Reader, stdout io.Writer) error {
	return serveStdio(ctx, client, version, stdin, stdout, defaultServeOptions())
}

func serveStdio(ctx context.Context, client *senado.Client, version string, stdin io.Reader, stdout io.Writer, opts serveOptions) error {
	if client == nil {
		client = senado.NewClient()
	}
	if version == "" {
		version = "dev"
	}
	if opts.toolTimeout <= 0 {
		opts.toolTimeout = defaultToolTimeout
	}
	if opts.eofDrainTimeout <= 0 {
		opts.eofDrainTimeout = eofDrainTimeout
	}
	if opts.writeStallTimeout <= 0 {
		opts.writeStallTimeout = opts.eofDrainTimeout
	}
	if opts.writeShutdownTimeout <= 0 {
		opts.writeShutdownTimeout = defaultWriteShutdownTimeout
	}
	if opts.maxResponseFrame <= 0 {
		opts.maxResponseFrame = defaultMaxResponseFrame
	}
	if opts.maxQueuedBytes <= 0 {
		opts.maxQueuedBytes = defaultMaxQueuedBytes
	}

	sessionCtx, sessionCancel := context.WithCancel(ctx)
	defer sessionCancel()

	var writeErrMu sync.Mutex
	var fatalWriteErr error
	setWriteErr := func(err error) {
		writeErrMu.Lock()
		if fatalWriteErr == nil {
			fatalWriteErr = err
		}
		writeErrMu.Unlock()
	}
	getWriteErr := func() error {
		writeErrMu.Lock()
		defer writeErrMu.Unlock()
		return fatalWriteErr
	}

	var inflightMu sync.Mutex
	inflight := map[string]inflightEntry{}
	activeToolCalls := 0
	var tokenSeq atomic.Uint64

	releaseID := func(idKey string, tok uint64) {
		if idKey == "" {
			return
		}
		inflightMu.Lock()
		if cur, exists := inflight[idKey]; exists && cur.token == tok {
			delete(inflight, idKey)
		}
		inflightMu.Unlock()
	}

	budget := newByteQueueBudget(opts.maxQueuedBytes)
	outCh := make(chan queuedFrame, writerQueueCapacity)
	writerStop := make(chan struct{})
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for {
			select {
			case frame, ok := <-outCh:
				if !ok {
					return
				}
				_, err := stdout.Write(frame.payload)
				budget.release(len(frame.payload))
				releaseID(frame.idKey, frame.token)
				if err != nil {
					setWriteErr(err)
					sessionCancel()
					return
				}
			case <-writerStop:
				return
			}
		}
	}()

	stdinEOF := make(chan struct{})
	events := make(chan readEvent, 1)
	go readFrames(sessionCtx, stdin, events, stdinEOF)

	marshalEscaped := func(resp rpcResponse) ([]byte, error) {
		if resp.Error != nil {
			resp.Error.Message = capErrorMessage(resp.Error.Message)
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(resp); err != nil {
			return nil, err
		}
		return escapeJSONDisplayControls(buf.Bytes()), nil
	}

	encodeFrame := func(resp rpcResponse, isToolCall bool) ([]byte, error) {
		payload, err := marshalEscaped(resp)
		if err != nil {
			return nil, err
		}
		if len(payload) <= opts.maxResponseFrame {
			return payload, nil
		}
		if isToolCall {
			fallback := toolJSONResponse(resp.ID, map[string]any{
				"error": map[string]any{
					"code":    "response_too_large",
					"message": fmt.Sprintf("tool response exceeded %d-byte frame limit", opts.maxResponseFrame),
				},
			}, true)
			if p2, err := marshalEscaped(fallback); err == nil && len(p2) <= opts.maxResponseFrame {
				return p2, nil
			}
		}
		// Non-tool oversized response (e.g. ping) or oversized tool fallback: try bounded JSON-RPC error with ID.
		errWithID := rpcResponse{
			JSONRPC: "2.0",
			ID:      resp.ID,
			Error:   &rpcError{Code: -32603, Message: fmt.Sprintf("response exceeded %d-byte frame limit", opts.maxResponseFrame)},
		}
		if p3, err := marshalEscaped(errWithID); err == nil && len(p3) <= opts.maxResponseFrame {
			return p3, nil
		}
		// ID itself could not be echoed within the cap: emit unambiguous bounded null-ID JSON-RPC error (H06).
		errNullID := rpcResponse{
			JSONRPC: "2.0",
			ID:      json.RawMessage("null"),
			Error:   &rpcError{Code: -32603, Message: fmt.Sprintf("response exceeded %d-byte frame limit", opts.maxResponseFrame)},
		}
		p4, err := marshalEscaped(errNullID)
		if err != nil {
			return nil, err
		}
		if len(p4) > opts.maxResponseFrame {
			return nil, errors.New("bounded error frame exceeds maximum response frame size")
		}
		return p4, nil
	}

	sendTracked := func(resp rpcResponse, isToolCall bool, idKey string, tok uint64) error {
		if err := getWriteErr(); err != nil {
			releaseID(idKey, tok)
			return err
		}
		payload, err := encodeFrame(resp, isToolCall)
		if err != nil {
			releaseID(idKey, tok)
			return err
		}

		stallTimer := time.NewTimer(opts.writeStallTimeout)
		defer stallTimer.Stop()

		if err := budget.acquire(sessionCtx, writerDone, stallTimer.C, len(payload)); err != nil {
			releaseID(idKey, tok)
			if errors.Is(err, errWriteStalled) {
				setWriteErr(err)
				sessionCancel()
				return err
			}
			if werr := getWriteErr(); werr != nil {
				return werr
			}
			return err
		}

		frame := queuedFrame{payload: payload, idKey: idKey, token: tok}
		select {
		case outCh <- frame:
			return nil
		case <-writerDone:
			budget.release(len(payload))
			releaseID(idKey, tok)
			if err := getWriteErr(); err != nil {
				return err
			}
			return io.ErrClosedPipe
		case <-sessionCtx.Done():
			budget.release(len(payload))
			releaseID(idKey, tok)
			if err := getWriteErr(); err != nil {
				return err
			}
			return sessionCtx.Err()
		case <-stallTimer.C:
			budget.release(len(payload))
			releaseID(idKey, tok)
			setWriteErr(errWriteStalled)
			sessionCancel()
			return errWriteStalled
		}
	}

	sendSync := func(resp rpcResponse, idKey string) error {
		if idKey == "" {
			return sendTracked(resp, false, "", 0)
		}
		tok := tokenSeq.Add(1)
		inflightMu.Lock()
		if _, dup := inflight[idKey]; dup {
			inflightMu.Unlock()
			return sendTracked(rpcResponse{
				JSONRPC: "2.0",
				ID:      json.RawMessage("null"),
				Error:   &rpcError{Code: -32600, Message: "invalid request: duplicate in-flight request id"},
			}, false, "", 0)
		}
		inflight[idKey] = inflightEntry{token: tok}
		inflightMu.Unlock()
		return sendTracked(resp, false, idKey, tok)
	}

	sem := make(chan struct{}, maxConcurrentToolCalls)
	var wg sync.WaitGroup
	initialized := false

	waitWorkers := func(deadline time.Time, immediateCancel bool) (allExited bool, drainTimedOut bool) {
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		waitGrace := func() bool {
			grace := time.NewTimer(opts.writeShutdownTimeout)
			defer grace.Stop()
			select {
			case <-done:
				return true
			case <-grace.C:
				return false
			}
		}
		if immediateCancel {
			sessionCancel()
			return waitGrace(), false
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			sessionCancel()
			return waitGrace(), true
		}
		timer := time.NewTimer(rem)
		defer timer.Stop()
		select {
		case <-done:
			return true, false
		case <-ctx.Done():
			sessionCancel()
			return waitGrace(), false
		case <-timer.C:
			sessionCancel()
			return waitGrace(), true
		}
	}

	shutdown := func(drain time.Duration) error {
		if getWriteErr() != nil {
			drain = 0
		}
		var (
			deadline      time.Time
			allExited     bool
			drainTimedOut bool
		)
		if drain > 0 {
			deadline = time.Now().Add(drain)
			allExited, drainTimedOut = waitWorkers(deadline, false)
		} else {
			deadline = time.Now().Add(opts.writeShutdownTimeout)
			allExited, drainTimedOut = waitWorkers(deadline, true)
		}

		var eofAbandonErr error
		if drain > 0 && drainTimedOut && ctx.Err() == nil && getWriteErr() == nil {
			eofAbandonErr = errors.New("EOF drain timed out: accepted tool call(s) were not delivered")
		}

		if allExited {
			close(outCh)
		}

		waitBudget := opts.writeShutdownTimeout
		if drain > 0 && sessionCtx.Err() == nil && getWriteErr() == nil {
			rem := time.Until(deadline)
			if rem < 0 {
				rem = 0
			}
			waitBudget = rem
		}

		finishWriter := func() error {
			if err := getWriteErr(); err != nil {
				return err
			}
			if eofAbandonErr != nil {
				return eofAbandonErr
			}
			return nil
		}

		if !allExited {
			close(writerStop)
			select {
			case <-writerDone:
			case <-time.After(opts.writeShutdownTimeout):
			}
			return finishWriter()
		}

		if waitBudget == 0 {
			select {
			case <-writerDone:
				return finishWriter()
			default:
				if err := finishWriter(); err != nil {
					return err
				}
				if drain > 0 {
					return errors.New("stdout writer timed out during EOF drain: undelivered output")
				}
				return nil
			}
		}

		timer := time.NewTimer(waitBudget)
		defer timer.Stop()
		select {
		case <-writerDone:
			return finishWriter()
		case <-ctx.Done():
			if drain > 0 {
				grace := time.NewTimer(opts.writeShutdownTimeout)
				defer grace.Stop()
				select {
				case <-writerDone:
				case <-grace.C:
				}
			}
			return finishWriter()
		case <-timer.C:
			if err := finishWriter(); err != nil {
				return err
			}
			if drain > 0 {
				return errors.New("stdout writer timed out during EOF drain: undelivered output")
			}
			return nil
		}
	}

	maxIDWire := defaultMaxRequestIDWireBytes
	if opts.maxResponseFrame > reservedErrorEnvelopeBytes {
		if avail := opts.maxResponseFrame - reservedErrorEnvelopeBytes; avail < maxIDWire {
			maxIDWire = avail
		}
	} else if half := opts.maxResponseFrame / 2; half < maxIDWire {
		maxIDWire = half
	}

	for {
		var ev readEvent
		var ok bool
		select {
		case <-sessionCtx.Done():
			return shutdown(0)
		case ev, ok = <-events:
			if !ok {
				return shutdown(opts.eofDrainTimeout)
			}
		}

		if ev.err != nil {
			if werr := shutdown(0); werr != nil {
				return werr
			}
			return ev.err
		}
		if ev.tooLarge {
			if err := sendTracked(rpcResponse{
				JSONRPC: "2.0",
				ID:      json.RawMessage("null"),
				Error:   &rpcError{Code: -32600, Message: fmt.Sprintf("invalid request: frame exceeds %d-byte limit", maxFrameBytes)},
			}, false, "", 0); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		trimmed := trimJSONWhitespace(ev.line)
		if len(trimmed) == 0 {
			continue
		}
		if !utf8.Valid(trimmed) {
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "parse error: invalid UTF-8"}}, false, "", 0); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		if !json.Valid(trimmed) {
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "parse error: malformed JSON"}}, false, "", 0); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		if hasUnpairedSurrogateInJSON(trimmed) {
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "parse error: unpaired UTF-16 surrogate escape"}}, false, "", 0); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		if trimmed[0] != '{' {
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: expected JSON object"}}, false, "", 0); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		// Single-pass recursive check across the entire envelope for duplicate keys and depth <= 64.
		if err := validateNoDuplicateKeysRecursive(trimmed, 0); err != nil {
			if serr := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: " + err.Error()}}, false, "", 0); serr != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return serr
			}
			continue
		}

		raw, err := parseObjectNoDuplicateKeys(trimmed)
		if err != nil {
			if serr := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: " + err.Error()}}, false, "", 0); serr != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return serr
			}
			continue
		}

		// Reject hybrid request/response envelopes containing result or error fields.
		if _, hasResult := raw["result"]; hasResult {
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: hybrid JSON-RPC request/response envelope is not allowed"}}, false, "", 0); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		if _, hasErr := raw["error"]; hasErr {
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: hybrid JSON-RPC request/response envelope is not allowed"}}, false, "", 0); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		// Reject unexpected or misplaced top-level fields (e.g. arguments alongside params) pre-I/O (L06).
		var badTopField string
		var badTopMetaErr error
		for k, v := range raw {
			switch k {
			case "jsonrpc", "id", "method", "params":
			case "_meta":
				if err := validateMetaObject(v); err != nil {
					badTopMetaErr = err
				}
			default:
				if badTopField == "" {
					badTopField = k
				}
			}
		}
		if badTopField != "" {
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: fmt.Sprintf("invalid request: unexpected top-level field %q", sanitizeDisplayText(badTopField, 64))}}, false, "", 0); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		if badTopMetaErr != nil {
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: " + badTopMetaErr.Error()}}, false, "", 0); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		var jrpc string
		if rawJrpc, ok := raw["jsonrpc"]; !ok || decodeStrictStringToken(rawJrpc, &jrpc) != nil || jrpc != "2.0" {
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: jsonrpc must be \"2.0\""}}, false, "", 0); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		var method string
		if rawMethod, ok := raw["method"]; !ok || decodeStrictStringToken(rawMethod, &method) != nil || strings.TrimSpace(method) == "" {
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: method must be a non-empty string"}}, false, "", 0); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		idRaw, hasID := raw["id"]
		if !hasID {
			if method == "notifications/cancelled" {
				if p, ok := raw["params"]; ok {
					if key, ok := parseCancelledNotificationParams(p); ok {
						inflightMu.Lock()
						if entry, exists := inflight[key]; exists && entry.cancel != nil {
							if entry.clientCanceled != nil {
								entry.clientCanceled.Store(true)
							}
							entry.cancel()
						}
						inflightMu.Unlock()
					}
				}
			}
			continue
		}

		idKey, validID := canonicalRequestID(idRaw)
		if !validID {
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: id must be a valid string or integer"}}, false, "", 0); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		// Bound escaped wire ID length before dispatch so escaping expansion cannot bypass frame/queue caps (H06).
		if len(escapeJSONDisplayControls(trimJSONWhitespace(idRaw))) > maxIDWire {
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: fmt.Sprintf("invalid request: id exceeds %d-byte wire limit", maxIDWire)}}, false, "", 0); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		inflightMu.Lock()
		_, dupInflight := inflight[idKey]
		inflightMu.Unlock()
		if dupInflight {
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: duplicate in-flight request id"}}, false, "", 0); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		params, hasParams := raw["params"]

		switch method {
		case "initialize":
			if initialized {
				if err := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server already initialized"}}, idKey); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			resp, okInit := handleInitialize(idRaw, version, params, hasParams)
			if okInit {
				initialized = true
			}
			if err := sendSync(resp, idKey); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "ping":
			if hasParams {
				if err := validateEmptyObjectParams(params); err != nil {
					if serr := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid ping params: " + err.Error()}}, idKey); serr != nil {
						if werr := shutdown(0); werr != nil {
							return werr
						}
						return serr
					}
					continue
				}
			}
			if err := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Result: map[string]any{}}, idKey); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "tools/list":
			if !initialized {
				if err := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server not initialized"}}, idKey); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if hasParams {
				if err := validateToolsListParams(params); err != nil {
					if serr := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid tools/list params: " + err.Error()}}, idKey); serr != nil {
						if werr := shutdown(0); werr != nil {
							return werr
						}
						return serr
					}
					continue
				}
			}
			if err := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Result: map[string]any{"tools": listTools()}}, idKey); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "tools/call":
			if !initialized {
				if err := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server not initialized"}}, idKey); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if !hasParams {
				if err := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: missing params"}}, idKey); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}

			reqCtx, cancel := context.WithTimeout(sessionCtx, opts.toolTimeout)
			tok := tokenSeq.Add(1)
			clientCanceled := &atomic.Bool{}

			inflightMu.Lock()
			if _, dup := inflight[idKey]; dup {
				inflightMu.Unlock()
				cancel()
				if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: duplicate in-flight request id"}}, false, "", 0); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if activeToolCalls >= maxInflightToolCalls {
				inflightMu.Unlock()
				cancel()
				if err := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32000, Message: "server busy: too many concurrent tool calls"}}, idKey); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			inflight[idKey] = inflightEntry{token: tok, cancel: cancel, clientCanceled: clientCanceled}
			activeToolCalls++
			inflightMu.Unlock()

			idCopy := append(json.RawMessage(nil), idRaw...)
			paramsCopy := append(json.RawMessage(nil), params...)

			wg.Add(1)
			go func() {
				defer wg.Done()
				transferred := false
				defer func() {
					cancel()
					inflightMu.Lock()
					activeToolCalls--
					if !transferred {
						if cur, exists := inflight[idKey]; exists && cur.token == tok {
							delete(inflight, idKey)
						}
					}
					inflightMu.Unlock()
				}()

				propagateSendErr := func(err error) {
					if err != nil && !clientCanceled.Load() && sessionCtx.Err() == nil && !errors.Is(err, context.Canceled) {
						setWriteErr(err)
						sessionCancel()
					}
				}

				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-reqCtx.Done():
					if !clientCanceled.Load() && sessionCtx.Err() == nil && errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
						if err := sendTracked(toolJSONResponse(idCopy, map[string]any{
							"error": map[string]any{
								"code":    "timeout",
								"message": "tool call timed out waiting for execution slot",
							},
						}, true), true, idKey, tok); err == nil {
							transferred = true
						} else {
							propagateSendErr(err)
						}
					}
					return
				}

				resp := handleToolCall(reqCtx, client, idCopy, paramsCopy)
				if clientCanceled.Load() || sessionCtx.Err() != nil {
					return
				}
				if errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
					// Preserve structured CrawlDelayError retry_after if handleToolCall already produced one.
					if resp.Result != nil {
						if tr, ok := resp.Result.(toolCallResult); ok && tr.IsError && len(tr.Content) > 0 && strings.Contains(tr.Content[0].Text, `"retry_after"`) {
							if err := sendTracked(resp, true, idKey, tok); err == nil {
								transferred = true
							} else {
								propagateSendErr(err)
							}
							return
						}
					}
					if err := sendTracked(toolJSONResponse(idCopy, map[string]any{
						"error": map[string]any{
							"code":    "timeout",
							"message": "tool call timed out",
						},
					}, true), true, idKey, tok); err == nil {
						transferred = true
					} else {
						propagateSendErr(err)
					}
					return
				}
				if reqCtx.Err() != nil {
					return
				}
				if err := sendTracked(resp, true, idKey, tok); err == nil {
					transferred = true
				} else {
					propagateSendErr(err)
				}
			}()

		default:
			if err := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32601, Message: fmt.Sprintf("method not found: %s", sanitizeDisplayText(method, 64))}}, idKey); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
		}
	}
}

func readFrames(ctx context.Context, r io.Reader, out chan<- readEvent, eofSignal chan<- struct{}) {
	defer close(out)
	defer close(eofSignal)
	br := bufio.NewReaderSize(r, 64*1024)
	var buf bytes.Buffer

	for {
		buf.Reset()
		tooLarge := false
		for {
			chunk, err := br.ReadSlice('\n')
			if errors.Is(err, bufio.ErrBufferFull) {
				if !tooLarge {
					if buf.Len()+len(chunk) > maxFrameBytes {
						tooLarge = true
						buf.Reset()
					} else {
						buf.Write(chunk)
					}
				}
				continue
			}
			if !tooLarge {
				if buf.Len()+len(chunk) > maxFrameBytes {
					tooLarge = true
					buf.Reset()
				} else {
					buf.Write(chunk)
				}
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					if tooLarge {
						select {
						case out <- readEvent{tooLarge: true}:
						case <-ctx.Done():
						}
					} else if buf.Len() > 0 {
						line := append([]byte(nil), buf.Bytes()...)
						select {
						case out <- readEvent{line: line}:
						case <-ctx.Done():
						}
					}
					return
				}
				select {
				case out <- readEvent{err: err}:
				case <-ctx.Done():
				}
				return
			}
			ev := readEvent{tooLarge: tooLarge}
			if !tooLarge {
				ev.line = append([]byte(nil), buf.Bytes()...)
			}
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
			break
		}
	}
}

func escapeJSONDisplayControls(raw []byte) []byte {
	var out bytes.Buffer
	out.Grow(len(raw))
	for i := 0; i < len(raw); {
		r, size := utf8.DecodeRune(raw[i:])
		if shouldEscapeDisplayRune(r) {
			fmt.Fprintf(&out, "\\u%04x", r)
		} else {
			out.Write(raw[i : i+size])
		}
		i += size
	}
	return out.Bytes()
}

func shouldEscapeDisplayRune(r rune) bool {
	return r == 0x7f ||
		(r >= 0x80 && r <= 0x9f) ||
		r == 0x061c ||
		r == 0x200e || r == 0x200f ||
		(r >= 0x202a && r <= 0x202e) ||
		(r >= 0x2066 && r <= 0x2069) ||
		r == 0x2028 || r == 0x2029
}

func sanitizeDisplayText(s string, maxRunes int) string {
	var b strings.Builder
	count := 0
	for _, r := range s {
		if r < 0x20 || shouldEscapeDisplayRune(r) {
			continue
		}
		if maxRunes > 0 && count >= maxRunes {
			b.WriteString("...")
			break
		}
		b.WriteRune(r)
		count++
	}
	return b.String()
}

func capErrorMessage(msg string) string {
	s := strings.TrimSpace(msg)
	if utf8.RuneCountInString(s) <= maxErrorMessageRunes {
		return s
	}
	r := []rune(s)
	return string(r[:maxErrorMessageRunes]) + "..."
}

func trimJSONWhitespace(b []byte) []byte {
	start := 0
	for start < len(b) && isJSONWhitespace(b[start]) {
		start++
	}
	end := len(b)
	for end > start && isJSONWhitespace(b[end-1]) {
		end--
	}
	return b[start:end]
}

func isJSONWhitespace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\r' || c == '\n'
}

// hasUnpairedSurrogateInJSON scans any valid JSON text in O(N) time and reports
// whether any JSON string literal contains an unpaired UTF-16 surrogate escape (\uD800..\uDFFF).
func hasUnpairedSurrogateInJSON(raw []byte) bool {
	inString := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if !inString {
			if c == '"' {
				inString = true
			}
			continue
		}
		if c == '"' {
			inString = false
			continue
		}
		if c != '\\' {
			continue
		}
		if i+1 >= len(raw) {
			return false
		}
		if raw[i+1] != 'u' {
			i++
			continue
		}
		if i+6 > len(raw) {
			return false
		}
		val, ok := parseHex4(raw[i+2 : i+6])
		if !ok {
			return false
		}
		if val >= 0xDC00 && val <= 0xDFFF {
			return true
		}
		if val >= 0xD800 && val <= 0xDBFF {
			if i+12 > len(raw) || raw[i+6] != '\\' || raw[i+7] != 'u' {
				return true
			}
			low, okLow := parseHex4(raw[i+8 : i+12])
			if !okLow || low < 0xDC00 || low > 0xDFFF {
				return true
			}
			i += 11
			continue
		}
		i += 5
	}
	return false
}

func hasUnpairedSurrogateEscape(raw []byte) bool {
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return false
	}
	return hasUnpairedSurrogateInJSON(raw)
}

func parseHex4(b []byte) (uint16, bool) {
	if len(b) != 4 {
		return 0, false
	}
	var out uint16
	for i := 0; i < 4; i++ {
		c := b[i]
		var d uint16
		switch {
		case c >= '0' && c <= '9':
			d = uint16(c - '0')
		case c >= 'a' && c <= 'f':
			d = uint16(c-'a') + 10
		case c >= 'A' && c <= 'F':
			d = uint16(c-'A') + 10
		default:
			return 0, false
		}
		out = (out << 4) | d
	}
	return out, true
}

func decodeStrictStringToken(raw json.RawMessage, dst *string) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return errors.New("expected JSON string")
	}
	if hasUnpairedSurrogateEscape(trimmed) {
		return errors.New("string contains unpaired UTF-16 surrogate escape")
	}
	return json.Unmarshal(trimmed, dst)
}

func canonicalRequestID(raw json.RawMessage) (string, bool) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", false
	}
	if trimmed[0] == '"' {
		var s string
		if err := decodeStrictStringToken(trimmed, &s); err != nil {
			return "", false
		}
		return "s:" + s, true
	}
	if (trimmed[0] >= '0' && trimmed[0] <= '9') || trimmed[0] == '-' {
		n, err := senado.ParseExactJSONInt64(trimmed)
		if err != nil {
			return "", false
		}
		return "n:" + strconv.FormatInt(n, 10), true
	}
	return "", false
}

func parseCancelledNotificationParams(raw json.RawMessage) (string, bool) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return "", false
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return "", false
	}
	var reqIDRaw json.RawMessage
	var hasReqID bool
	for k, v := range fields {
		switch k {
		case "requestId":
			reqIDRaw = v
			hasReqID = true
		case "reason":
			var s string
			if err := decodeStrictStringToken(v, &s); err != nil {
				return "", false
			}
		case "_meta":
			if err := validateMetaObject(v); err != nil {
				return "", false
			}
		default:
			return "", false
		}
	}
	if !hasReqID {
		return "", false
	}
	return canonicalRequestID(reqIDRaw)
}

func parseObjectNoDuplicateKeys(raw []byte) (map[string]json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return nil, errors.New("expected JSON object")
	}
	fields := make(map[string]json.RawMessage)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, errors.New("expected string key")
		}
		if _, exists := fields[key]; exists {
			return nil, fmt.Errorf("duplicate key %q", key)
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return nil, err
		}
		fields[key] = val
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
		return nil, errors.New("unterminated JSON object")
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, errors.New("unexpected trailing tokens")
	}
	return fields, nil
}

func validateNoDuplicateKeysRecursive(raw []byte, startDepth int) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 {
		return errors.New("empty JSON value")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := validateJSONValueStream(dec, startDepth); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing JSON tokens")
	}
	return nil
}

func validateJSONValueStream(dec *json.Decoder, depth int) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		if depth+1 > maxJSONValidationDepth {
			return errors.New("JSON nesting depth exceeded")
		}
		seen := make(map[string]struct{})
		for dec.More() {
			keyTok, err := dec.Token()
			if err != nil {
				return err
			}
			key, ok := keyTok.(string)
			if !ok {
				return errors.New("expected string key")
			}
			if _, exists := seen[key]; exists {
				return fmt.Errorf("duplicate key %q", sanitizeDisplayText(key, 64))
			}
			seen[key] = struct{}{}
			if err := validateJSONValueStream(dec, depth+1); err != nil {
				return err
			}
		}
		endTok, err := dec.Token()
		if err != nil {
			return err
		}
		if endDelim, ok := endTok.(json.Delim); !ok || endDelim != '}' {
			return errors.New("unterminated JSON object")
		}
		return nil
	case '[':
		if depth+1 > maxJSONValidationDepth {
			return errors.New("JSON nesting depth exceeded")
		}
		for dec.More() {
			if err := validateJSONValueStream(dec, depth+1); err != nil {
				return err
			}
		}
		endTok, err := dec.Token()
		if err != nil {
			return err
		}
		if endDelim, ok := endTok.(json.Delim); !ok || endDelim != ']' {
			return errors.New("unterminated JSON array")
		}
		return nil
	default:
		return errors.New("unexpected JSON delimiter")
	}
}

func validateMetaObject(raw json.RawMessage) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("_meta must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return err
	}
	for k, v := range fields {
		if k == "progressToken" && !isValidProgressToken(v) {
			return errors.New("_meta.progressToken must be a valid string or integer")
		}
	}
	return nil
}

func isValidProgressToken(raw json.RawMessage) bool {
	tv := trimJSONWhitespace(raw)
	if len(tv) == 0 {
		return false
	}
	if tv[0] == '"' {
		var s string
		return decodeStrictStringToken(tv, &s) == nil
	}
	if (tv[0] >= '0' && tv[0] <= '9') || tv[0] == '-' {
		_, err := senado.ParseExactJSONInt64(tv)
		return err == nil
	}
	return false
}

func validateEmptyObjectParams(raw json.RawMessage) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("params must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return err
	}
	for k, v := range fields {
		if k != "_meta" {
			return fmt.Errorf("unexpected parameter %q", sanitizeDisplayText(k, 64))
		}
		if err := validateMetaObject(v); err != nil {
			return err
		}
	}
	return nil
}

func validateToolsListParams(raw json.RawMessage) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("params must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return err
	}
	for k, v := range fields {
		switch k {
		case "_meta":
			if err := validateMetaObject(v); err != nil {
				return err
			}
		case "cursor":
			var s string
			if err := decodeStrictStringToken(v, &s); err != nil {
				return errors.New("cursor must be a valid string")
			}
			return errors.New("invalid or unsupported cursor")
		default:
			return fmt.Errorf("unexpected parameter %q", sanitizeDisplayText(k, 64))
		}
	}
	return nil
}

func handleInitialize(id json.RawMessage, version string, rawParams json.RawMessage, hasParams bool) (rpcResponse, bool) {
	if !hasParams {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: params object is required"}}, false
	}
	trimmed := trimJSONWhitespace(rawParams)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: expected JSON object"}}, false
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: " + err.Error()}}, false
	}
	if rawMeta, ok := fields["_meta"]; ok {
		if err := validateMetaObject(rawMeta); err != nil {
			return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: " + err.Error()}}, false
		}
	}
	rawProto, okProto := fields["protocolVersion"]
	var protoReq string
	if !okProto || decodeStrictStringToken(rawProto, &protoReq) != nil || strings.TrimSpace(protoReq) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: protocolVersion must be a non-empty string"}}, false
	}
	rawCaps, okCaps := fields["capabilities"]
	trimmedCaps := trimJSONWhitespace(rawCaps)
	if !okCaps || len(trimmedCaps) == 0 || trimmedCaps[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: capabilities must be a JSON object"}}, false
	}
	rawClient, okClient := fields["clientInfo"]
	trimmedClient := trimJSONWhitespace(rawClient)
	if !okClient || len(trimmedClient) == 0 || trimmedClient[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo must be a JSON object"}}, false
	}
	clientFields, err := parseObjectNoDuplicateKeys(trimmedClient)
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo: " + err.Error()}}, false
	}
	var clientName string
	if rn, ok := clientFields["name"]; !ok || decodeStrictStringToken(rn, &clientName) != nil || strings.TrimSpace(clientName) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo.name must be a non-empty string"}}, false
	}
	var clientVer string
	if rv, ok := clientFields["version"]; !ok || decodeStrictStringToken(rv, &clientVer) != nil || strings.TrimSpace(clientVer) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo.version must be a non-empty string"}}, false
	}

	proto := defaultProtocolVersion
	if supportedProtocolVersions[protoReq] {
		proto = protoReq
	}
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result: map[string]any{
			"protocolVersion": proto,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": "senado-cli", "version": version},
		},
	}, true
}

func listTools() []toolDefinition {
	ro := toolAnnotations{
		ReadOnlyHint:    true,
		DestructiveHint: false,
		IdempotentHint:  true,
		OpenWorldHint:   true,
	}

	return []toolDefinition{
		{
			Name:        "senado_list_sessions",
			Description: "List plenary sessions of Spain's Senate (Senado de España) for a legislature via official Open Data XML (tipoFich=14, CC-BY 4.0). Uses a 10-minute in-process XML cache and honors www.senado.es robots.txt Crawl-delay: 60.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"legis": map[string]any{"type": "integer", "minimum": senado.MinLegislature, "maximum": senado.MaxLegislature, "description": "Legislature number (1..20, default 15)."},
					"query": map[string]any{"type": "string", "minLength": 1, "maxLength": 256, "description": "Optional accent-insensitive title/date filter."},
					"from":  map[string]any{"type": "string", "minLength": 10, "maxLength": 10, "description": "Optional start date filter (YYYY-MM-DD)."},
					"until": map[string]any{"type": "string", "minLength": 10, "maxLength": 10, "description": "Optional end date filter (YYYY-MM-DD)."},
					"limit": map[string]any{"type": "integer", "minimum": 0, "maximum": 500, "description": "Maximum sessions to return (default 20; 0 returns all matching)."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "senado_list_committees",
			Description: "List parliamentary committees (comisiones) of Spain's Senate for a legislature via official Open Data XML (tipoFich=7, CC-BY 4.0).",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"legis": map[string]any{"type": "integer", "minimum": senado.MinLegislature, "maximum": senado.MaxLegislature, "description": "Legislature number (1..20, default 15)."},
					"query": map[string]any{"type": "string", "minLength": 1, "maxLength": 256, "description": "Optional accent-insensitive committee name, short name, or code filter."},
					"limit": map[string]any{"type": "integer", "minimum": 0, "maximum": 500, "description": "Maximum committees to return (default 100; 0 returns all matching)."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "senado_list_initiatives",
			Description: "List legislative initiatives (proyectos y proposiciones de ley) of Spain's Senate for a legislature via official Open Data XML (tipoFich=9, CC-BY 4.0).",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"legis": map[string]any{"type": "integer", "minimum": senado.MinLegislature, "maximum": senado.MaxLegislature, "description": "Legislature number (1..20, default 15)."},
					"query": map[string]any{"type": "string", "minLength": 1, "maxLength": 256, "description": "Optional accent-insensitive title or expedient number filter."},
					"type":  map[string]any{"type": "string", "minLength": 1, "maxLength": 256, "description": "Optional expedient type code filter (e.g. 621)."},
					"limit": map[string]any{"type": "integer", "minimum": 0, "maximum": 500, "description": "Maximum initiatives to return (default 20; 0 returns all matching)."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "senado_list_senators",
			Description: "Query the historical register of all Spain Senate senators since 1977 via official Open Data XML (tipoFich=10, CC-BY 4.0), with optional client-side filters by legislature, parliamentary group, party, or name/origin query. Preserves upstream shifted group columns verbatim without dropping records.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"legis": map[string]any{"type": "integer", "minimum": senado.MinLegislature, "maximum": senado.MaxLegislature, "description": "Optional legislature filter (1..20; omit for all legislatures since 1977)."},
					"group": map[string]any{"type": "string", "minLength": 1, "maxLength": 256, "description": "Optional parliamentary group filter (code, acronym, or name)."},
					"party": map[string]any{"type": "string", "minLength": 1, "maxLength": 256, "description": "Optional party/group filter."},
					"query": map[string]any{"type": "string", "minLength": 1, "maxLength": 256, "description": "Optional accent-insensitive senator name, origin, or group filter."},
					"limit": map[string]any{"type": "integer", "minimum": 0, "maximum": 500, "description": "Maximum senators to return (default 50; 0 returns all matching)."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "senado_list_groups",
			Description: "List parliamentary groups and constituent political parties of Spain's Senate for a legislature via official Open Data XML (tipoFich=4, CC-BY 4.0).",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"legis": map[string]any{"type": "integer", "minimum": senado.MinLegislature, "maximum": senado.MaxLegislature, "description": "Legislature number (1..20, default 15)."},
					"query": map[string]any{"type": "string", "minLength": 1, "maxLength": 256, "description": "Optional accent-insensitive parliamentary group or party filter."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "senado_list_agenda",
			Description: "List parliamentary agenda entries of Spain's Senate via official Open Data XML (tipoFich=19, CC-BY 4.0), with optional filters by senator, text query, and YYYY-MM-DD date range.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"query":   map[string]any{"type": "string", "minLength": 1, "maxLength": 256, "description": "Optional accent-insensitive activity, location, or senator filter."},
					"senator": map[string]any{"type": "string", "minLength": 1, "maxLength": 256, "description": "Optional senator name filter."},
					"from":    map[string]any{"type": "string", "minLength": 10, "maxLength": 10, "description": "Optional start date filter (YYYY-MM-DD)."},
					"until":   map[string]any{"type": "string", "minLength": 10, "maxLength": 10, "description": "Optional end date filter (YYYY-MM-DD)."},
					"limit":   map[string]any{"type": "integer", "minimum": 0, "maximum": 500, "description": "Maximum entries to return (default 50; 0 returns all matching)."},
				},
			},
			Annotations: ro,
		},
	}
}

func parseStrictArgs(raw json.RawMessage, allowed map[string]bool) (map[string]json.RawMessage, error) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 {
		return map[string]json.RawMessage{}, nil
	}
	if trimmed[0] != '{' {
		return nil, errors.New("arguments must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return nil, err
	}
	for k, v := range fields {
		if !allowed[k] {
			return nil, fmt.Errorf("unknown argument %q", sanitizeDisplayText(k, 64))
		}
		if bytes.Equal(trimJSONWhitespace(v), []byte("null")) {
			return nil, fmt.Errorf("argument %q must not be null", sanitizeDisplayText(k, 64))
		}
	}
	return fields, nil
}

func decodeString(raw json.RawMessage, name string) (string, error) {
	var s string
	if err := decodeStrictStringToken(raw, &s); err != nil {
		return "", fmt.Errorf("argument %q must be a valid string", name)
	}
	return s, nil
}

func decodeOptionalNonBlankString(fields map[string]json.RawMessage, name string) (string, error) {
	raw, ok := fields[name]
	if !ok {
		return "", nil
	}
	s, err := decodeString(raw, name)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(s) == "" {
		return "", fmt.Errorf("%s must not be blank", name)
	}
	return s, nil
}

func decodeIntegral(raw json.RawMessage, name string, minVal, maxVal int) (int, error) {
	trimmed := trimJSONWhitespace(raw)
	n, err := senado.ParseExactJSONInt64(trimmed)
	if err != nil {
		return 0, fmt.Errorf("argument %q must be an integer", name)
	}
	if n < int64(minVal) || n > int64(maxVal) {
		return 0, fmt.Errorf("argument %q must be an integer between %d and %d", name, minVal, maxVal)
	}
	return int(n), nil
}

func invalidParamsError(id json.RawMessage, msg string) rpcResponse {
	return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid arguments: " + capErrorMessage(msg)}}
}

func toolJSONResponse(id json.RawMessage, payload any, isError bool) rpcResponse {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(payload); err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32603, Message: "failed to encode tool response"}}
	}
	text := strings.TrimSuffix(buf.String(), "\n")
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result: toolCallResult{
			Content: []toolContent{{Type: "text", Text: text}},
			IsError: isError,
		},
	}
}

func mapDomainError(id json.RawMessage, err error) rpcResponse {
	var valErr *senado.ValidationError
	if errors.As(err, &valErr) {
		return toolJSONResponse(id, map[string]any{
			"error": map[string]any{
				"code":    "invalid_arguments",
				"message": capErrorMessage(valErr.Message),
			},
		}, true)
	}
	var nfErr *senado.NotFoundError
	if errors.As(err, &nfErr) {
		return toolJSONResponse(id, map[string]any{
			"error": map[string]any{
				"code":    "not_found",
				"message": capErrorMessage(nfErr.Message),
			},
		}, true)
	}
	var cdErr *senado.CrawlDelayError
	if errors.As(err, &cdErr) {
		errObj := map[string]any{
			"code":    "timeout",
			"message": capErrorMessage(cdErr.Error()),
		}
		if cdErr.WaitSeconds > 0 {
			errObj["retry_after"] = strconv.Itoa(cdErr.WaitSeconds)
		}
		return toolJSONResponse(id, map[string]any{"error": errObj}, true)
	}
	var upErr *senado.UpstreamError
	if errors.As(err, &upErr) {
		code := "upstream_error"
		if upErr.Blocked {
			code = "rate_limited"
		}
		errObj := map[string]any{
			"code":    code,
			"message": capErrorMessage(upErr.Error()),
		}
		if upErr.StatusCode > 0 {
			errObj["status_code"] = upErr.StatusCode
		}
		if upErr.RetryAfter != "" {
			errObj["retry_after"] = upErr.RetryAfter
		}
		return toolJSONResponse(id, map[string]any{"error": errObj}, true)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		msg := "upstream request timed out"
		if strings.Contains(err.Error(), "crawl-delay") {
			msg = capErrorMessage(err.Error())
		}
		return toolJSONResponse(id, map[string]any{
			"error": map[string]any{
				"code":    "timeout",
				"message": msg,
			},
		}, true)
	}
	return toolJSONResponse(id, map[string]any{
		"error": map[string]any{
			"code":    "internal_error",
			"message": capErrorMessage(err.Error()),
		},
	}, true)
}

func decodeSessionsArgs(rawArgs json.RawMessage) (senado.SessionsOptions, error) {
	fields, err := parseStrictArgs(rawArgs, map[string]bool{
		"legis": true, "query": true, "from": true, "until": true, "limit": true,
	})
	if err != nil {
		return senado.SessionsOptions{}, err
	}
	opts := senado.SessionsOptions{
		Legislature: senado.DefaultLegislature,
		Limit:       20,
	}
	if r, ok := fields["legis"]; ok {
		opts.Legislature, err = decodeIntegral(r, "legis", senado.MinLegislature, senado.MaxLegislature)
		if err != nil {
			return opts, err
		}
	}
	if opts.Query, err = decodeOptionalNonBlankString(fields, "query"); err != nil {
		return opts, err
	}
	if opts.From, err = decodeOptionalNonBlankString(fields, "from"); err != nil {
		return opts, err
	}
	if opts.Until, err = decodeOptionalNonBlankString(fields, "until"); err != nil {
		return opts, err
	}
	if r, ok := fields["limit"]; ok {
		opts.Limit, err = decodeIntegral(r, "limit", 0, 500)
		if err != nil {
			return opts, err
		}
	}
	return senado.ValidateSessionsOptions(opts)
}

func decodeCommitteesArgs(rawArgs json.RawMessage) (senado.CommitteesOptions, error) {
	fields, err := parseStrictArgs(rawArgs, map[string]bool{
		"legis": true, "query": true, "limit": true,
	})
	if err != nil {
		return senado.CommitteesOptions{}, err
	}
	opts := senado.CommitteesOptions{
		Legislature: senado.DefaultLegislature,
		Limit:       100,
	}
	if r, ok := fields["legis"]; ok {
		opts.Legislature, err = decodeIntegral(r, "legis", senado.MinLegislature, senado.MaxLegislature)
		if err != nil {
			return opts, err
		}
	}
	if opts.Query, err = decodeOptionalNonBlankString(fields, "query"); err != nil {
		return opts, err
	}
	if r, ok := fields["limit"]; ok {
		opts.Limit, err = decodeIntegral(r, "limit", 0, 500)
		if err != nil {
			return opts, err
		}
	}
	return senado.ValidateCommitteesOptions(opts)
}

func decodeInitiativesArgs(rawArgs json.RawMessage) (senado.InitiativesOptions, error) {
	fields, err := parseStrictArgs(rawArgs, map[string]bool{
		"legis": true, "query": true, "type": true, "limit": true,
	})
	if err != nil {
		return senado.InitiativesOptions{}, err
	}
	opts := senado.InitiativesOptions{
		Legislature: senado.DefaultLegislature,
		Limit:       20,
	}
	if r, ok := fields["legis"]; ok {
		opts.Legislature, err = decodeIntegral(r, "legis", senado.MinLegislature, senado.MaxLegislature)
		if err != nil {
			return opts, err
		}
	}
	if opts.Query, err = decodeOptionalNonBlankString(fields, "query"); err != nil {
		return opts, err
	}
	if opts.ExpedientType, err = decodeOptionalNonBlankString(fields, "type"); err != nil {
		return opts, err
	}
	if r, ok := fields["limit"]; ok {
		opts.Limit, err = decodeIntegral(r, "limit", 0, 500)
		if err != nil {
			return opts, err
		}
	}
	return senado.ValidateInitiativesOptions(opts)
}

func decodeSenatorsArgs(rawArgs json.RawMessage) (senado.SenatorsOptions, error) {
	fields, err := parseStrictArgs(rawArgs, map[string]bool{
		"legis": true, "group": true, "party": true, "query": true, "limit": true,
	})
	if err != nil {
		return senado.SenatorsOptions{}, err
	}
	opts := senado.SenatorsOptions{
		Limit: 50,
	}
	if r, ok := fields["legis"]; ok {
		opts.Legislature, err = decodeIntegral(r, "legis", senado.MinLegislature, senado.MaxLegislature)
		if err != nil {
			return opts, err
		}
	}
	if opts.Group, err = decodeOptionalNonBlankString(fields, "group"); err != nil {
		return opts, err
	}
	if opts.Party, err = decodeOptionalNonBlankString(fields, "party"); err != nil {
		return opts, err
	}
	if opts.Query, err = decodeOptionalNonBlankString(fields, "query"); err != nil {
		return opts, err
	}
	if r, ok := fields["limit"]; ok {
		opts.Limit, err = decodeIntegral(r, "limit", 0, 500)
		if err != nil {
			return opts, err
		}
	}
	return senado.ValidateSenatorsOptions(opts)
}

func decodeGroupsArgs(rawArgs json.RawMessage) (senado.GroupsOptions, error) {
	fields, err := parseStrictArgs(rawArgs, map[string]bool{
		"legis": true, "query": true,
	})
	if err != nil {
		return senado.GroupsOptions{}, err
	}
	opts := senado.GroupsOptions{
		Legislature: senado.DefaultLegislature,
	}
	if r, ok := fields["legis"]; ok {
		opts.Legislature, err = decodeIntegral(r, "legis", senado.MinLegislature, senado.MaxLegislature)
		if err != nil {
			return opts, err
		}
	}
	if opts.Query, err = decodeOptionalNonBlankString(fields, "query"); err != nil {
		return opts, err
	}
	return senado.ValidateGroupsOptions(opts)
}

func decodeAgendaArgs(rawArgs json.RawMessage) (senado.AgendaOptions, error) {
	fields, err := parseStrictArgs(rawArgs, map[string]bool{
		"query": true, "senator": true, "from": true, "until": true, "limit": true,
	})
	if err != nil {
		return senado.AgendaOptions{}, err
	}
	opts := senado.AgendaOptions{
		Limit: 50,
	}
	if opts.Query, err = decodeOptionalNonBlankString(fields, "query"); err != nil {
		return opts, err
	}
	if opts.Senator, err = decodeOptionalNonBlankString(fields, "senator"); err != nil {
		return opts, err
	}
	if opts.From, err = decodeOptionalNonBlankString(fields, "from"); err != nil {
		return opts, err
	}
	if opts.Until, err = decodeOptionalNonBlankString(fields, "until"); err != nil {
		return opts, err
	}
	if r, ok := fields["limit"]; ok {
		opts.Limit, err = decodeIntegral(r, "limit", 0, 500)
		if err != nil {
			return opts, err
		}
	}
	return senado.ValidateAgendaOptions(opts)
}

func handleToolCall(ctx context.Context, client *senado.Client, id json.RawMessage, rawParams json.RawMessage) rpcResponse {
	trimmed := trimJSONWhitespace(rawParams)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: expected JSON object"}}
	}
	topFields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: " + err.Error()}}
	}
	for k, v := range topFields {
		switch k {
		case "name", "arguments":
		case "_meta":
			if err := validateMetaObject(v); err != nil {
				return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: " + err.Error()}}
			}
		default:
			return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: fmt.Sprintf("invalid tools/call params: unknown field %q", sanitizeDisplayText(k, 64))}}
		}
	}
	rawName, okName := topFields["name"]
	var toolName string
	if !okName || decodeStrictStringToken(rawName, &toolName) != nil || strings.TrimSpace(toolName) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: name must be a non-empty string"}}
	}
	rawArgs := topFields["arguments"]

	switch toolName {
	case "senado_list_sessions":
		opts, err := decodeSessionsArgs(rawArgs)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		res, err := client.Sessions(ctx, opts)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	case "senado_list_committees":
		opts, err := decodeCommitteesArgs(rawArgs)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		res, err := client.Committees(ctx, opts)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	case "senado_list_initiatives":
		opts, err := decodeInitiativesArgs(rawArgs)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		res, err := client.Initiatives(ctx, opts)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	case "senado_list_senators":
		opts, err := decodeSenatorsArgs(rawArgs)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		res, err := client.Senators(ctx, opts)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	case "senado_list_groups":
		opts, err := decodeGroupsArgs(rawArgs)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		res, err := client.Groups(ctx, opts)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	case "senado_list_agenda":
		opts, err := decodeAgendaArgs(rawArgs)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		res, err := client.Agenda(ctx, opts)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	default:
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: fmt.Sprintf("unknown tool: %s", sanitizeDisplayText(toolName, 64))}}
	}
}

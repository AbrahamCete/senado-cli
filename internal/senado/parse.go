package senado

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	maxXMLDepth    = 64
	maxXMLElements = 100000
	maxXMLRecords  = 15000
	maxSubItems    = 500
	maxWarnings    = 32
)

var utf8BOM = []byte{0xEF, 0xBB, 0xBF}

func stripSingleUTF8BOM(data []byte) []byte {
	if bytes.HasPrefix(data, utf8BOM) {
		return data[len(utf8BOM):]
	}
	return data
}

func newSafeXMLDecoder(data []byte) *xml.Decoder {
	dec := xml.NewDecoder(bytes.NewReader(data))
	// Strict XML parsing with no custom or external entity expansion.
	dec.Strict = true
	dec.Entity = map[string]string{}
	return dec
}

type xmlReader struct {
	ctx         context.Context
	data        []byte
	dec         *xml.Decoder
	depth       int
	elements    int
	tokens      int
	sawAnyToken bool
	sawXMLDecl  bool
}

func newXMLReader(ctx context.Context, data []byte) (*xmlReader, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !utf8.Valid(data) {
		return nil, &UpstreamError{Message: "malformed XML: response contained invalid UTF-8"}
	}
	clean := stripSingleUTF8BOM(data)
	return &xmlReader{
		ctx:  ctx,
		data: clean,
		dec:  newSafeXMLDecoder(clean),
	}, nil
}

func hasDuplicateAttr(attrs []xml.Attr) bool {
	n := len(attrs)
	if n <= 1 {
		return false
	}
	if n <= 8 {
		for i := 0; i < n; i++ {
			for j := i + 1; j < n; j++ {
				if attrs[i].Name == attrs[j].Name {
					return true
				}
			}
		}
		return false
	}
	seen := make(map[xml.Name]struct{}, n)
	for _, a := range attrs {
		if _, dup := seen[a.Name]; dup {
			return true
		}
		seen[a.Name] = struct{}{}
	}
	return false
}

// validateXMLDecl strictly validates an <?xml ...?> declaration per XML 1.0 and UTF-8 policy.
func validateXMLDecl(inst []byte) error {
	s := strings.TrimSpace(string(inst))
	if s == "" {
		return &UpstreamError{Message: "malformed XML: empty XML declaration"}
	}
	var (
		seenVersion    bool
		seenEncoding   bool
		seenStandalone bool
		pos            int
	)
	skipWS := func() int {
		start := pos
		for pos < len(s) && (s[pos] == ' ' || s[pos] == '\t' || s[pos] == '\r' || s[pos] == '\n') {
			pos++
		}
		return pos - start
	}
	for pos < len(s) {
		if pos > 0 {
			if skipWS() == 0 {
				return &UpstreamError{Message: "malformed XML: missing whitespace in XML declaration"}
			}
			if pos >= len(s) {
				break
			}
		}
		nameStart := pos
		for pos < len(s) && s[pos] >= 'a' && s[pos] <= 'z' {
			pos++
		}
		name := s[nameStart:pos]
		if name == "" {
			return &UpstreamError{Message: "malformed XML: invalid pseudo-attribute in XML declaration"}
		}
		skipWS()
		if pos >= len(s) || s[pos] != '=' {
			return &UpstreamError{Message: "malformed XML: expected '=' in XML declaration"}
		}
		pos++
		skipWS()
		if pos >= len(s) || (s[pos] != '"' && s[pos] != '\'') {
			return &UpstreamError{Message: "malformed XML: expected quoted value in XML declaration"}
		}
		quote := s[pos]
		pos++
		valStart := pos
		for pos < len(s) && s[pos] != quote {
			pos++
		}
		if pos >= len(s) {
			return &UpstreamError{Message: "malformed XML: unterminated value in XML declaration"}
		}
		val := s[valStart:pos]
		pos++

		switch name {
		case "version":
			if seenVersion || seenEncoding || seenStandalone {
				return &UpstreamError{Message: "malformed XML: invalid version placement in XML declaration"}
			}
			if val != "1.0" && val != "1.1" {
				return &UpstreamError{Message: "malformed XML: unsupported XML version"}
			}
			seenVersion = true
		case "encoding":
			if !seenVersion || seenEncoding || seenStandalone {
				return &UpstreamError{Message: "malformed XML: invalid encoding placement in XML declaration"}
			}
			if !strings.EqualFold(val, "UTF-8") {
				return &UpstreamError{Message: "unsupported XML encoding declaration (expected UTF-8)"}
			}
			seenEncoding = true
		case "standalone":
			if !seenVersion || seenStandalone {
				return &UpstreamError{Message: "malformed XML: invalid standalone placement in XML declaration"}
			}
			if val != "yes" && val != "no" {
				return &UpstreamError{Message: "malformed XML: invalid standalone value in XML declaration"}
			}
			seenStandalone = true
		default:
			return &UpstreamError{Message: "malformed XML: unknown pseudo-attribute in XML declaration"}
		}
	}
	if !seenVersion {
		return &UpstreamError{Message: "malformed XML: XML declaration missing version"}
	}
	return nil
}

func (r *xmlReader) nextToken() (xml.Token, error) {
	if r.tokens == 0 || r.tokens&63 == 0 {
		if err := r.ctx.Err(); err != nil {
			return nil, err
		}
	}
	r.tokens++
	prevOffset := r.dec.InputOffset()
	tok, err := r.dec.Token()
	if err != nil {
		return nil, err
	}
	curOffset := r.dec.InputOffset()

	switch t := tok.(type) {
	case xml.StartElement:
		if hasDuplicateAttr(t.Attr) {
			return nil, &UpstreamError{Message: "malformed XML: duplicate attribute on element"}
		}
		r.depth++
		if r.depth > maxXMLDepth {
			return nil, &UpstreamError{Message: fmt.Sprintf("XML nesting depth exceeded %d-level safety limit", maxXMLDepth)}
		}
		r.elements++
		if r.elements > maxXMLElements {
			return nil, &UpstreamError{Message: fmt.Sprintf("XML element count exceeded %d-element safety limit", maxXMLElements)}
		}
	case xml.EndElement:
		r.depth--
	case xml.Directive:
		return nil, &UpstreamError{Message: "malformed XML: unexpected directive"}
	case xml.ProcInst:
		if strings.EqualFold(t.Target, "xml") {
			if r.sawAnyToken || r.sawXMLDecl || r.depth != 0 || t.Target != "xml" {
				return nil, &UpstreamError{Message: "malformed XML: misplaced or duplicate XML declaration"}
			}
			if err := validateXMLDecl(t.Inst); err != nil {
				return nil, err
			}
			r.sawXMLDecl = true
		}
	case xml.CharData:
		if r.depth == 0 {
			if prevOffset < 0 || curOffset > int64(len(r.data)) || curOffset < prevOffset {
				return nil, &UpstreamError{Message: "malformed XML: unexpected content outside root element"}
			}
			rawSpan := r.data[prevOffset:curOffset]
			if !isXMLWhitespaceBytes(rawSpan) {
				return nil, &UpstreamError{Message: "malformed XML: unexpected non-whitespace or CDATA outside root element"}
			}
		}
	}
	r.sawAnyToken = true
	return tok, nil
}

func isXMLWhitespaceBytes(b []byte) bool {
	for _, c := range b {
		if c != ' ' && c != '\t' && c != '\r' && c != '\n' {
			return false
		}
	}
	return true
}

func wrapXMLReadErr(err error, kind string) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	var up *UpstreamError
	if errors.As(err, &up) {
		return up
	}
	return &UpstreamError{Message: fmt.Sprintf("malformed %s XML from Senado de España", kind)}
}

func (r *xmlReader) readRootStart(kind string) (xml.StartElement, error) {
	for {
		tok, err := r.nextToken()
		if err != nil {
			return xml.StartElement{}, wrapXMLReadErr(err, kind)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			return t, nil
		case xml.CharData:
			if !isXMLWhitespaceBytes(t) {
				return xml.StartElement{}, &UpstreamError{Message: fmt.Sprintf("malformed %s XML: unexpected content before root element", kind)}
			}
		case xml.Comment, xml.ProcInst:
			// Permitted in XML prolog (xml declaration validated in nextToken).
		default:
			return xml.StartElement{}, &UpstreamError{Message: fmt.Sprintf("malformed %s XML from Senado de España", kind)}
		}
	}
}

func (r *xmlReader) verifyTrailingEOF(kind string) error {
	for {
		tok, err := r.nextToken()
		if errors.Is(err, io.EOF) {
			if cerr := r.ctx.Err(); cerr != nil {
				return cerr
			}
			return nil
		}
		if err != nil {
			return wrapXMLReadErr(err, kind)
		}
		switch t := tok.(type) {
		case xml.CharData:
			if !isXMLWhitespaceBytes(t) {
				return &UpstreamError{Message: fmt.Sprintf("malformed %s XML: unexpected trailing text after root element", kind)}
			}
		case xml.Comment, xml.ProcInst:
			// Permitted in XML Misc after root element (xml PI rejected in nextToken).
		default:
			return &UpstreamError{Message: fmt.Sprintf("malformed %s XML: unexpected content after root element", kind)}
		}
	}
}

func isErrorElementName(local string) bool {
	switch strings.ToLower(strings.TrimSpace(local)) {
	case "error", "errores", "errors", "fault", "exception", "mensajeerror", "errormsg", "errormessage":
		return true
	default:
		return false
	}
}

func (r *xmlReader) skipElement(kind string) error {
	targetDepth := r.depth - 1
	for r.depth > targetDepth {
		tok, err := r.nextToken()
		if err != nil {
			return wrapXMLReadErr(err, kind)
		}
		if se, ok := tok.(xml.StartElement); ok && isErrorElementName(se.Name.Local) {
			return &UpstreamError{Message: fmt.Sprintf("upstream %s XML returned an error element (<%s>)", kind, se.Name.Local)}
		}
	}
	return nil
}

// skipAndClassifyUnknown skips an unknown direct child element of a dataset root container.
// It rejects nested error elements and reports whether the element had child elements (complex/record-like).
func (r *xmlReader) skipAndClassifyUnknown(kind string) (hasChildren bool, err error) {
	targetDepth := r.depth - 1
	for r.depth > targetDepth {
		tok, err := r.nextToken()
		if err != nil {
			return false, wrapXMLReadErr(err, kind)
		}
		if se, ok := tok.(xml.StartElement); ok {
			hasChildren = true
			if isErrorElementName(se.Name.Local) {
				return true, &UpstreamError{Message: fmt.Sprintf("upstream %s XML returned an error element (<%s>)", kind, se.Name.Local)}
			}
		}
	}
	return hasChildren, nil
}

// handleUnknownContainerChild validates an unexpected direct child element inside a dataset root.
// It rejects namespaces, error nodes, case-mismatched record tags, complex unknown record structures,
// and repeated unknown elements, while allowing single harmless scalar metadata tags when records exist.
func (r *xmlReader) handleUnknownContainerChild(se xml.StartElement, kind, expectedRecord string, unknownCounts map[string]int) error {
	if se.Name.Space != "" {
		return &UpstreamError{Message: fmt.Sprintf("malformed %s XML: unexpected namespaced element <%s>", kind, se.Name.Local)}
	}
	if isErrorElementName(se.Name.Local) {
		return &UpstreamError{Message: fmt.Sprintf("upstream %s XML returned an error element (<%s>)", kind, se.Name.Local)}
	}
	if expectedRecord != "" && strings.EqualFold(se.Name.Local, expectedRecord) && se.Name.Local != expectedRecord {
		return &UpstreamError{Message: fmt.Sprintf("malformed %s XML: incompatible record element <%s> (expected <%s>)", kind, se.Name.Local, expectedRecord)}
	}
	hasChildren, err := r.skipAndClassifyUnknown(kind)
	if err != nil {
		return err
	}
	if hasChildren {
		return &UpstreamError{Message: fmt.Sprintf("malformed %s XML: unexpected structured element <%s>", kind, se.Name.Local)}
	}
	unknownCounts[se.Name.Local]++
	if unknownCounts[se.Name.Local] > 1 {
		return &UpstreamError{Message: fmt.Sprintf("malformed %s XML: unexpected repeated element <%s>", kind, se.Name.Local)}
	}
	return nil
}

func checkContainerToken(tok xml.Token, kind string) (xml.StartElement, bool, error) {
	switch t := tok.(type) {
	case xml.StartElement:
		return t, true, nil
	case xml.CharData:
		if !isXMLWhitespaceBytes(t) {
			return xml.StartElement{}, false, &UpstreamError{Message: fmt.Sprintf("malformed %s XML: unexpected text content inside container", kind)}
		}
	}
	return xml.StartElement{}, false, nil
}

// readElementText reads scalar text content of the current element, preserving adjacent text/CDATA
// and comments while rejecting any nested child elements (M06).
func (r *xmlReader) readElementText(kind, elemName string) (string, error) {
	targetDepth := r.depth - 1
	var sb strings.Builder
	for r.depth > targetDepth {
		tok, err := r.nextToken()
		if err != nil {
			return "", wrapXMLReadErr(err, kind)
		}
		switch t := tok.(type) {
		case xml.CharData:
			sb.Write(t)
		case xml.StartElement:
			return "", &UpstreamError{Message: fmt.Sprintf("malformed %s XML: unexpected nested element <%s> inside scalar <%s>", kind, t.Name.Local, elemName)}
		case xml.Comment, xml.EndElement:
			// Permitted inside scalar elements.
		}
	}
	return sb.String(), nil
}

type scalarTracker struct {
	vals map[string]string
}

func (st *scalarTracker) set(field, val, kind string) error {
	if st.vals == nil {
		st.vals = make(map[string]string, 8)
	}
	if prev, exists := st.vals[field]; exists {
		if prev != val {
			return &UpstreamError{Message: fmt.Sprintf("malformed %s XML: conflicting duplicate <%s> elements", kind, field)}
		}
		return nil
	}
	st.vals[field] = val
	return nil
}

func getAttr(attrs []xml.Attr, local string) (string, bool) {
	for _, a := range attrs {
		if a.Name.Space == "" && a.Name.Local == local {
			return a.Value, true
		}
	}
	return "", false
}

type warningCollector struct {
	items    []string
	seen     map[string]struct{}
	overflow int
}

func (w *warningCollector) add(msg string) {
	if msg == "" {
		return
	}
	if w.seen == nil {
		w.seen = make(map[string]struct{})
	}
	if _, ok := w.seen[msg]; ok {
		return
	}
	if len(w.items) >= maxWarnings {
		w.overflow++
		return
	}
	w.seen[msg] = struct{}{}
	w.items = append(w.items, msg)
}

func (w *warningCollector) slice() []string {
	if w.overflow > 0 {
		return append(w.items, fmt.Sprintf("suppressed %d additional warning(s)", w.overflow))
	}
	return w.items
}

// cleanSingleLine collapses all whitespace runs to a single space without intermediate slice allocations.
func cleanSingleLine(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	inSpace := false
	for _, r := range s {
		if unicode.IsSpace(r) {
			if !inSpace {
				b.WriteByte(' ')
				inSpace = true
			}
			continue
		}
		b.WriteRune(r)
		inSpace = false
	}
	return b.String()
}

// cleanMultiline streams line-by-line normalization into a single Builder without line-count slice allocations (M11).
func cleanMultiline(raw string) string {
	var b strings.Builder
	n := len(raw)
	i := 0
	for i < n {
		start := i
		for i < n && raw[i] != '\n' && raw[i] != '\r' {
			i++
		}
		line := strings.TrimSpace(raw[start:i])
		if line != "" {
			if b.Len() > 0 {
				b.WriteByte('\n')
			}
			b.WriteString(line)
		}
		if i < n {
			if raw[i] == '\r' && i+1 < n && raw[i+1] == '\n' {
				i += 2
			} else {
				i++
			}
		}
	}
	return b.String()
}

func buildFullName(first, last string) string {
	f := strings.TrimSpace(first)
	l := strings.TrimSpace(last)
	switch {
	case f != "" && l != "":
		return f + " " + l
	case l != "":
		return l
	default:
		return f
	}
}

func isDigitsOnly(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func parseOptionalNonNegInt(raw, field string) (*int, string) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, ""
	}
	if !isDigitsOnly(s) || len(s) > 10 {
		return nil, fmt.Sprintf("omitted unparseable integer in <%s>", field)
	}
	v, err := strconv.Atoi(s)
	if err != nil || v < 0 {
		return nil, fmt.Sprintf("omitted out-of-range integer in <%s>", field)
	}
	return &v, ""
}

// normalizeSpanishDate strictly validates complete supported date and timestamp layouts,
// returning (normalizedDisplay, strictISODate, valid). It never accepts trailing garbage
// or invalid clock times (M07).
func normalizeSpanishDate(raw string) (string, string, bool) {
	s := cleanSingleLine(raw)
	if s == "" {
		return "", "", true
	}
	if len(s) == 10 && s[4] == '-' && s[7] == '-' {
		if t, err := time.Parse("2006-01-02", s); err == nil && t.Format("2006-01-02") == s {
			return s, s, true
		}
		return s, "", false
	}
	if len(s) == 10 && s[2] == '/' && s[5] == '/' {
		if t, err := time.Parse("02/01/2006", s); err == nil && t.Format("02/01/2006") == s {
			iso := t.Format("2006-01-02")
			return iso, iso, true
		}
		return s, "", false
	}
	if len(s) == 10 && s[2] == '-' && s[5] == '-' {
		if t, err := time.Parse("02-01-2006", s); err == nil && t.Format("02-01-2006") == s {
			iso := t.Format("2006-01-02")
			return iso, iso, true
		}
		return s, "", false
	}
	// Complete DD/MM/YYYY HH:MM:SS or DD/MM/YYYY HH:MM timestamps.
	if len(s) == 19 && s[2] == '/' && s[5] == '/' && s[10] == ' ' {
		if t, err := time.Parse("02/01/2006 15:04:05", s); err == nil && t.Format("02/01/2006 15:04:05") == s {
			iso := t.Format("2006-01-02")
			return iso + s[10:], iso, true
		}
		return s, "", false
	}
	if len(s) == 16 && s[2] == '/' && s[5] == '/' && s[10] == ' ' {
		if t, err := time.Parse("02/01/2006 15:04", s); err == nil && t.Format("02/01/2006 15:04") == s {
			iso := t.Format("2006-01-02")
			return iso + s[10:], iso, true
		}
		return s, "", false
	}
	// Complete YYYY-MM-DD HH:MM:SS or YYYY-MM-DD HH:MM timestamps.
	if len(s) == 19 && s[4] == '-' && s[7] == '-' && s[10] == ' ' {
		if t, err := time.Parse("2006-01-02 15:04:05", s); err == nil && t.Format("2006-01-02 15:04:05") == s {
			iso := t.Format("2006-01-02")
			return s, iso, true
		}
		return s, "", false
	}
	if len(s) == 16 && s[4] == '-' && s[7] == '-' && s[10] == ' ' {
		if t, err := time.Parse("2006-01-02 15:04", s); err == nil && t.Format("2006-01-02 15:04") == s {
			iso := t.Format("2006-01-02")
			return s, iso, true
		}
		return s, "", false
	}
	// Complete RFC3339 timestamps (e.g. 2025-01-02T10:30:00Z).
	if len(s) >= 20 && s[4] == '-' && s[7] == '-' && s[10] == 'T' {
		if t, err := time.Parse(time.RFC3339, s); err == nil {
			iso := t.Format("2006-01-02")
			return s, iso, true
		}
		return s, "", false
	}
	return s, "", false
}

// normalizeSenadoURL validates an upstream Senado URL or resolves a relative Senado path ("/...").
// Rejects unsafe schemes (javascript:, data:, file:, etc.) and credentialed URLs.
func normalizeSenadoURL(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", true
	}
	if HasControlChars(s) || strings.ContainsAny(s, " \t\r\n") {
		return "", false
	}
	if strings.HasPrefix(s, "/") && !strings.HasPrefix(s, "//") {
		u, err := url.Parse(DefaultBaseURL + s)
		if err != nil || u.User != nil {
			return "", false
		}
		return u.String(), true
	}
	u, err := url.Parse(s)
	if err != nil || u.User != nil || u.Host == "" {
		return "", false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", false
	}
	return u.String(), true
}

func isValidBareHostname(host string) bool {
	if len(host) < 3 || len(host) > 253 {
		return false
	}
	if strings.HasPrefix(host, ".") || strings.HasSuffix(host, ".") || strings.Contains(host, "..") {
		return false
	}
	labels := strings.Split(host, ".")
	if len(labels) < 2 {
		return false
	}
	for _, label := range labels {
		if len(label) == 0 || len(label) > 63 {
			return false
		}
		if label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for i := 0; i < len(label); i++ {
			c := label[i]
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-') {
				return false
			}
		}
	}
	tld := labels[len(labels)-1]
	if len(tld) < 2 {
		return false
	}
	for i := 0; i < len(tld); i++ {
		c := tld[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')) {
			return false
		}
	}
	return true
}

// normalizePartyURL accepts valid http(s) URLs or strict scheme-less party domains like "www.pp.es" (L09).
func normalizePartyURL(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", true
	}
	if HasControlChars(s) || strings.ContainsAny(s, " \t\r\n@") {
		return "", false
	}
	lower := strings.ToLower(s)
	if strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://") {
		return normalizeSenadoURL(s)
	}
	if strings.ContainsAny(s, ":/?#\\") {
		return "", false
	}
	if isValidBareHostname(s) {
		return s, true
	}
	return "", false
}

// --- 1. tipoFich=4: Parliamentary Groups & Parties (<GruposYpartidos>) ---

type parsedGroups struct {
	LegislatureXML string
	Groups         []ParliamentaryGroup
	Warnings       []string
}

// ParseGroupsXML parses tipoFich=4 (<GruposYpartidos>) in a single streaming pass through EOF.
func ParseGroupsXML(ctx context.Context, data []byte) (parsedGroups, error) {
	if len(bytes.TrimSpace(stripSingleUTF8BOM(data))) == 0 {
		return parsedGroups{}, &UpstreamError{Message: "empty groups XML response from Senado de España"}
	}
	r, err := newXMLReader(ctx, data)
	if err != nil {
		return parsedGroups{}, err
	}
	root, err := r.readRootStart("groups")
	if err != nil {
		return parsedGroups{}, err
	}
	if root.Name.Space != "" || root.Name.Local != "GruposYpartidos" {
		return parsedGroups{}, &UpstreamError{Message: "unexpected root XML element in groups response (expected <GruposYpartidos>)"}
	}

	var (
		out          parsedGroups
		warns        warningCollector
		totalSeen    int
		skippedEmpty int
		unknownRoot  = map[string]int{}
		rootScalars  scalarTracker
	)
	if attr, ok := getAttr(root.Attr, "legislatura"); ok {
		out.LegislatureXML = cleanSingleLine(attr)
	}

	rootDepth := r.depth
	for r.depth >= rootDepth {
		tok, err := r.nextToken()
		if err != nil {
			return parsedGroups{}, wrapXMLReadErr(err, "groups")
		}
		se, ok, err := checkContainerToken(tok, "groups")
		if err != nil {
			return parsedGroups{}, err
		}
		if !ok {
			continue
		}
		switch {
		case se.Name.Space == "" && se.Name.Local == "legislatura":
			txt, err := r.readElementText("groups", "legislatura")
			if err != nil {
				return parsedGroups{}, err
			}
			val := cleanSingleLine(txt)
			if err := rootScalars.set("legislatura", val, "groups"); err != nil {
				return parsedGroups{}, err
			}
			out.LegislatureXML = val
		case se.Name.Space == "" && se.Name.Local == "Grupo":
			totalSeen++
			if totalSeen > maxXMLRecords {
				return parsedGroups{}, &UpstreamError{Message: fmt.Sprintf("groups XML exceeded %d-record safety limit", maxXMLRecords)}
			}
			grp, empty, err := parseGroupElement(r, &warns)
			if err != nil {
				return parsedGroups{}, err
			}
			if empty {
				skippedEmpty++
				continue
			}
			out.Groups = append(out.Groups, grp)
		default:
			if err := r.handleUnknownContainerChild(se, "groups", "Grupo", unknownRoot); err != nil {
				return parsedGroups{}, err
			}
		}
	}
	if err := r.verifyTrailingEOF("groups"); err != nil {
		return parsedGroups{}, err
	}
	if totalSeen == 0 && len(unknownRoot) > 0 {
		return parsedGroups{}, &UpstreamError{Message: "malformed groups XML: root contained unexpected child elements and no <Grupo> records"}
	}
	if skippedEmpty > 0 {
		warns.add(fmt.Sprintf("skipped %d empty <Grupo> element(s)", skippedEmpty))
	}
	if out.Groups == nil {
		out.Groups = []ParliamentaryGroup{}
	}
	out.Warnings = warns.slice()
	return out, nil
}

func parseGroupElement(r *xmlReader, warns *warningCollector) (ParliamentaryGroup, bool, error) {
	var (
		grp       ParliamentaryGroup
		hdrFields scalarTracker
		rawParty  int
	)
	grpDepth := r.depth
	for r.depth >= grpDepth {
		tok, err := r.nextToken()
		if err != nil {
			return ParliamentaryGroup{}, false, wrapXMLReadErr(err, "groups")
		}
		se, ok, err := checkContainerToken(tok, "groups")
		if err != nil {
			return ParliamentaryGroup{}, false, err
		}
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			return ParliamentaryGroup{}, false, &UpstreamError{Message: fmt.Sprintf("malformed groups XML: unexpected namespaced element <%s>", se.Name.Local)}
		}
		if isErrorElementName(se.Name.Local) {
			return ParliamentaryGroup{}, false, &UpstreamError{Message: fmt.Sprintf("upstream groups XML returned an error element (<%s>)", se.Name.Local)}
		}
		switch se.Name.Local {
		case "datosCabecera":
			cabDepth := r.depth
			for r.depth >= cabDepth {
				ctok, err := r.nextToken()
				if err != nil {
					return ParliamentaryGroup{}, false, wrapXMLReadErr(err, "groups")
				}
				cse, ok, err := checkContainerToken(ctok, "groups")
				if err != nil {
					return ParliamentaryGroup{}, false, err
				}
				if !ok {
					continue
				}
				if cse.Name.Space != "" {
					if err := r.skipElement("groups"); err != nil {
						return ParliamentaryGroup{}, false, err
					}
					continue
				}
				if isErrorElementName(cse.Name.Local) {
					return ParliamentaryGroup{}, false, &UpstreamError{Message: fmt.Sprintf("upstream groups XML returned an error element (<%s>)", cse.Name.Local)}
				}
				txt, err := r.readElementText("groups", cse.Name.Local)
				if err != nil {
					return ParliamentaryGroup{}, false, err
				}
				switch cse.Name.Local {
				case "codigo":
					val := cleanSingleLine(txt)
					if err := hdrFields.set("codigo", val, "groups"); err != nil {
						return ParliamentaryGroup{}, false, err
					}
					grp.Code = val
				case "nombre":
					val := cleanSingleLine(txt)
					if err := hdrFields.set("nombre", val, "groups"); err != nil {
						return ParliamentaryGroup{}, false, err
					}
					grp.Name = val
				case "siglas":
					val := cleanSingleLine(txt)
					if err := hdrFields.set("siglas", val, "groups"); err != nil {
						return ParliamentaryGroup{}, false, err
					}
					grp.Acronym = val
				case "notasWeb":
					val := cleanMultiline(txt)
					if err := hdrFields.set("notasWeb", val, "groups"); err != nil {
						return ParliamentaryGroup{}, false, err
					}
					grp.WebNotes = val
				case "fechaConstitucion":
					norm, _, valid := normalizeSpanishDate(txt)
					if err := hdrFields.set("fechaConstitucion", norm, "groups"); err != nil {
						return ParliamentaryGroup{}, false, err
					}
					grp.ConstitutionDate = norm
					if !valid {
						warns.add("preserved unparsed date in <fechaConstitucion>")
					}
				case "fechaBaja":
					norm, _, valid := normalizeSpanishDate(txt)
					if err := hdrFields.set("fechaBaja", norm, "groups"); err != nil {
						return ParliamentaryGroup{}, false, err
					}
					grp.DissolutionDate = norm
					if !valid {
						warns.add("preserved unparsed date in <fechaBaja>")
					}
				case "total":
					val := cleanSingleLine(txt)
					if err := hdrFields.set("total", val, "groups"); err != nil {
						return ParliamentaryGroup{}, false, err
					}
					v, w := parseOptionalNonNegInt(txt, "total")
					grp.TotalSenators = v
					warns.add(w)
				case "totalElectos":
					val := cleanSingleLine(txt)
					if err := hdrFields.set("totalElectos", val, "groups"); err != nil {
						return ParliamentaryGroup{}, false, err
					}
					v, w := parseOptionalNonNegInt(txt, "totalElectos")
					grp.ElectedSenators = v
					warns.add(w)
				case "totalDesignados":
					val := cleanSingleLine(txt)
					if err := hdrFields.set("totalDesignados", val, "groups"); err != nil {
						return ParliamentaryGroup{}, false, err
					}
					v, w := parseOptionalNonNegInt(txt, "totalDesignados")
					grp.AppointedSenators = v
					warns.add(w)
				}
			}
		case "listaPartidosPoliticos":
			grp.PartiesPresent = true
			listDepth := r.depth
			for r.depth >= listDepth {
				ptok, err := r.nextToken()
				if err != nil {
					return ParliamentaryGroup{}, false, wrapXMLReadErr(err, "groups")
				}
				pse, ok, err := checkContainerToken(ptok, "groups")
				if err != nil {
					return ParliamentaryGroup{}, false, err
				}
				if !ok {
					continue
				}
				if pse.Name.Space == "" && pse.Name.Local == "partido" {
					rawParty++
					if rawParty > maxSubItems {
						return ParliamentaryGroup{}, false, &UpstreamError{Message: fmt.Sprintf("group party list exceeded %d-item safety limit", maxSubItems)}
					}
					party, empty, err := parsePartyElement(r, warns)
					if err != nil {
						return ParliamentaryGroup{}, false, err
					}
					if !empty {
						grp.Parties = append(grp.Parties, party)
					}
				} else {
					if isErrorElementName(pse.Name.Local) {
						return ParliamentaryGroup{}, false, &UpstreamError{Message: fmt.Sprintf("upstream groups XML returned an error element (<%s>)", pse.Name.Local)}
					}
					if err := r.skipElement("groups"); err != nil {
						return ParliamentaryGroup{}, false, err
					}
				}
			}
		default:
			if err := r.skipElement("groups"); err != nil {
				return ParliamentaryGroup{}, false, err
			}
		}
	}
	if grp.Code == "" && grp.Name == "" && grp.Acronym == "" &&
		grp.WebNotes == "" && grp.ConstitutionDate == "" && grp.DissolutionDate == "" &&
		grp.TotalSenators == nil && grp.ElectedSenators == nil && grp.AppointedSenators == nil &&
		len(grp.Parties) == 0 {
		return ParliamentaryGroup{}, true, nil
	}
	return grp, false, nil
}

func parsePartyElement(r *xmlReader, warns *warningCollector) (PoliticalParty, bool, error) {
	var (
		p      PoliticalParty
		fields scalarTracker
	)
	pDepth := r.depth
	for r.depth >= pDepth {
		tok, err := r.nextToken()
		if err != nil {
			return PoliticalParty{}, false, wrapXMLReadErr(err, "groups")
		}
		se, ok, err := checkContainerToken(tok, "groups")
		if err != nil {
			return PoliticalParty{}, false, err
		}
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("groups"); err != nil {
				return PoliticalParty{}, false, err
			}
			continue
		}
		if isErrorElementName(se.Name.Local) {
			return PoliticalParty{}, false, &UpstreamError{Message: fmt.Sprintf("upstream groups XML returned an error element (<%s>)", se.Name.Local)}
		}
		txt, err := r.readElementText("groups", se.Name.Local)
		if err != nil {
			return PoliticalParty{}, false, err
		}
		switch se.Name.Local {
		case "partidoCod":
			val := cleanSingleLine(txt)
			if err := fields.set("partidoCod", val, "groups"); err != nil {
				return PoliticalParty{}, false, err
			}
			p.Code = val
		case "partidoSiglas":
			val := cleanSingleLine(txt)
			if err := fields.set("partidoSiglas", val, "groups"); err != nil {
				return PoliticalParty{}, false, err
			}
			p.Acronym = val
		case "partidoNombre":
			val := cleanSingleLine(txt)
			if err := fields.set("partidoNombre", val, "groups"); err != nil {
				return PoliticalParty{}, false, err
			}
			p.Name = val
		case "partidoUrl":
			rawTrim := strings.TrimSpace(txt)
			if err := fields.set("partidoUrl", rawTrim, "groups"); err != nil {
				return PoliticalParty{}, false, err
			}
			if rawTrim != "" {
				if u, ok := normalizePartyURL(rawTrim); ok {
					p.URL = u
				} else {
					warns.add("omitted invalid or unsafe URL in <partidoUrl>")
				}
			}
		case "partidoTotal":
			val := cleanSingleLine(txt)
			if err := fields.set("partidoTotal", val, "groups"); err != nil {
				return PoliticalParty{}, false, err
			}
			v, w := parseOptionalNonNegInt(txt, "partidoTotal")
			p.TotalSenators = v
			warns.add(w)
		case "partidoTotalElectos":
			val := cleanSingleLine(txt)
			if err := fields.set("partidoTotalElectos", val, "groups"); err != nil {
				return PoliticalParty{}, false, err
			}
			v, w := parseOptionalNonNegInt(txt, "partidoTotalElectos")
			p.ElectedSenators = v
			warns.add(w)
		case "partidoTotalDesignados":
			val := cleanSingleLine(txt)
			if err := fields.set("partidoTotalDesignados", val, "groups"); err != nil {
				return PoliticalParty{}, false, err
			}
			v, w := parseOptionalNonNegInt(txt, "partidoTotalDesignados")
			p.AppointedSenators = v
			warns.add(w)
		}
	}
	if p.Code == "" && p.Name == "" && p.Acronym == "" && p.URL == "" &&
		p.TotalSenators == nil && p.ElectedSenators == nil && p.AppointedSenators == nil {
		return PoliticalParty{}, true, nil
	}
	return p, false, nil
}

// --- 2. tipoFich=5: Organigrama (<Organigrama>) ---

type parsedOrganigrama struct {
	Units    []OrganigramaUnit
	Warnings []string
}

// ParseOrganigramaXML parses tipoFich=5 (<Organigrama>) in a single streaming pass through EOF.
func ParseOrganigramaXML(ctx context.Context, data []byte) (parsedOrganigrama, error) {
	if len(bytes.TrimSpace(stripSingleUTF8BOM(data))) == 0 {
		return parsedOrganigrama{}, &UpstreamError{Message: "empty organigrama XML response from Senado de España"}
	}
	r, err := newXMLReader(ctx, data)
	if err != nil {
		return parsedOrganigrama{}, err
	}
	root, err := r.readRootStart("organigrama")
	if err != nil {
		return parsedOrganigrama{}, err
	}
	if root.Name.Space != "" || root.Name.Local != "Organigrama" {
		return parsedOrganigrama{}, &UpstreamError{Message: "unexpected root XML element in organigrama response (expected <Organigrama>)"}
	}

	var (
		out          parsedOrganigrama
		warns        warningCollector
		totalSeen    int
		skippedEmpty int
		unknownRoot  = map[string]int{}
	)

	rootDepth := r.depth
	for r.depth >= rootDepth {
		tok, err := r.nextToken()
		if err != nil {
			return parsedOrganigrama{}, wrapXMLReadErr(err, "organigrama")
		}
		se, ok, err := checkContainerToken(tok, "organigrama")
		if err != nil {
			return parsedOrganigrama{}, err
		}
		if !ok {
			continue
		}
		if se.Name.Space == "" && se.Name.Local == "dependencia" {
			totalSeen++
			if totalSeen > maxXMLRecords {
				return parsedOrganigrama{}, &UpstreamError{Message: fmt.Sprintf("organigrama XML exceeded %d-record safety limit", maxXMLRecords)}
			}
			unit, empty, err := parseDependenciaElement(r, &warns)
			if err != nil {
				return parsedOrganigrama{}, err
			}
			if empty {
				skippedEmpty++
				continue
			}
			out.Units = append(out.Units, unit)
		} else {
			if err := r.handleUnknownContainerChild(se, "organigrama", "dependencia", unknownRoot); err != nil {
				return parsedOrganigrama{}, err
			}
		}
	}
	if err := r.verifyTrailingEOF("organigrama"); err != nil {
		return parsedOrganigrama{}, err
	}
	if totalSeen == 0 && len(unknownRoot) > 0 {
		return parsedOrganigrama{}, &UpstreamError{Message: "malformed organigrama XML: root contained unexpected child elements and no <dependencia> records"}
	}
	if skippedEmpty > 0 {
		warns.add(fmt.Sprintf("skipped %d empty <dependencia> element(s)", skippedEmpty))
	}
	if out.Units == nil {
		out.Units = []OrganigramaUnit{}
	}
	out.Warnings = warns.slice()
	return out, nil
}

func parseDependenciaElement(r *xmlReader, warns *warningCollector) (OrganigramaUnit, bool, error) {
	var (
		u      OrganigramaUnit
		fields scalarTracker
	)
	depDepth := r.depth
	for r.depth >= depDepth {
		tok, err := r.nextToken()
		if err != nil {
			return OrganigramaUnit{}, false, wrapXMLReadErr(err, "organigrama")
		}
		se, ok, err := checkContainerToken(tok, "organigrama")
		if err != nil {
			return OrganigramaUnit{}, false, err
		}
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("organigrama"); err != nil {
				return OrganigramaUnit{}, false, err
			}
			continue
		}
		if isErrorElementName(se.Name.Local) {
			return OrganigramaUnit{}, false, &UpstreamError{Message: fmt.Sprintf("upstream organigrama XML returned an error element (<%s>)", se.Name.Local)}
		}
		txt, err := r.readElementText("organigrama", se.Name.Local)
		if err != nil {
			return OrganigramaUnit{}, false, err
		}
		switch se.Name.Local {
		case "nivel":
			val := cleanSingleLine(txt)
			if err := fields.set("nivel", val, "organigrama"); err != nil {
				return OrganigramaUnit{}, false, err
			}
			v, w := parseOptionalNonNegInt(txt, "nivel")
			u.Level = v
			warns.add(w)
		case "nombreOficial":
			val := cleanSingleLine(txt)
			if err := fields.set("nombreOficial", val, "organigrama"); err != nil {
				return OrganigramaUnit{}, false, err
			}
			u.OfficialName = val
		case "nombre":
			val := cleanSingleLine(txt)
			if err := fields.set("nombre", val, "organigrama"); err != nil {
				return OrganigramaUnit{}, false, err
			}
			u.Name = val
		case "codigo":
			val := cleanSingleLine(txt)
			if err := fields.set("codigo", val, "organigrama"); err != nil {
				return OrganigramaUnit{}, false, err
			}
			u.Code = val
		case "codigoPadre":
			val := cleanSingleLine(txt)
			if err := fields.set("codigoPadre", val, "organigrama"); err != nil {
				return OrganigramaUnit{}, false, err
			}
			u.ParentCode = val
		case "tipoDependencia":
			val := cleanSingleLine(txt)
			if err := fields.set("tipoDependencia", val, "organigrama"); err != nil {
				return OrganigramaUnit{}, false, err
			}
			u.UnitType = val
		case "jefe":
			val := cleanSingleLine(txt)
			if err := fields.set("jefe", val, "organigrama"); err != nil {
				return OrganigramaUnit{}, false, err
			}
			u.Head = val
		case "dirCorreo":
			val := cleanSingleLine(txt)
			if err := fields.set("dirCorreo", val, "organigrama"); err != nil {
				return OrganigramaUnit{}, false, err
			}
			u.Email = val
		case "numTelefono":
			val := cleanSingleLine(txt)
			if err := fields.set("numTelefono", val, "organigrama"); err != nil {
				return OrganigramaUnit{}, false, err
			}
			u.Phone = val
		}
	}
	if u.Code == "" && u.Name == "" && u.OfficialName == "" &&
		u.ParentCode == "" && u.UnitType == "" && u.Head == "" &&
		u.Email == "" && u.Phone == "" && u.Level == nil {
		return OrganigramaUnit{}, true, nil
	}
	return u, false, nil
}

// --- 3. tipoFich=7: Committees (<listaComisiones>) ---

type parsedCommittees struct {
	LegislatureXML string
	Committees     []Committee
	Warnings       []string
}

// ParseCommitteesXML parses tipoFich=7 (<listaComisiones>) in a single streaming pass through EOF.
func ParseCommitteesXML(ctx context.Context, data []byte) (parsedCommittees, error) {
	if len(bytes.TrimSpace(stripSingleUTF8BOM(data))) == 0 {
		return parsedCommittees{}, &UpstreamError{Message: "empty committees XML response from Senado de España"}
	}
	r, err := newXMLReader(ctx, data)
	if err != nil {
		return parsedCommittees{}, err
	}
	root, err := r.readRootStart("committees")
	if err != nil {
		return parsedCommittees{}, err
	}
	if root.Name.Space != "" || root.Name.Local != "listaComisiones" {
		return parsedCommittees{}, &UpstreamError{Message: "unexpected root XML element in committees response (expected <listaComisiones>)"}
	}

	var (
		out          parsedCommittees
		warns        warningCollector
		totalSeen    int
		skippedEmpty int
		unknownRoot  = map[string]int{}
		rootScalars  scalarTracker
	)

	rootDepth := r.depth
	for r.depth >= rootDepth {
		tok, err := r.nextToken()
		if err != nil {
			return parsedCommittees{}, wrapXMLReadErr(err, "committees")
		}
		se, ok, err := checkContainerToken(tok, "committees")
		if err != nil {
			return parsedCommittees{}, err
		}
		if !ok {
			continue
		}
		switch {
		case se.Name.Space == "" && se.Name.Local == "legislatura":
			txt, err := r.readElementText("committees", "legislatura")
			if err != nil {
				return parsedCommittees{}, err
			}
			val := cleanSingleLine(txt)
			if err := rootScalars.set("legislatura", val, "committees"); err != nil {
				return parsedCommittees{}, err
			}
			out.LegislatureXML = val
		case se.Name.Space == "" && se.Name.Local == "comision":
			totalSeen++
			if totalSeen > maxXMLRecords {
				return parsedCommittees{}, &UpstreamError{Message: fmt.Sprintf("committees XML exceeded %d-record safety limit", maxXMLRecords)}
			}
			c, empty, err := parseComisionElement(r)
			if err != nil {
				return parsedCommittees{}, err
			}
			if empty {
				skippedEmpty++
				continue
			}
			out.Committees = append(out.Committees, c)
		default:
			if err := r.handleUnknownContainerChild(se, "committees", "comision", unknownRoot); err != nil {
				return parsedCommittees{}, err
			}
		}
	}
	if err := r.verifyTrailingEOF("committees"); err != nil {
		return parsedCommittees{}, err
	}
	if totalSeen == 0 && len(unknownRoot) > 0 {
		return parsedCommittees{}, &UpstreamError{Message: "malformed committees XML: root contained unexpected child elements and no <comision> records"}
	}
	if skippedEmpty > 0 {
		warns.add(fmt.Sprintf("skipped %d empty <comision> element(s)", skippedEmpty))
	}
	if out.Committees == nil {
		out.Committees = []Committee{}
	}
	out.Warnings = warns.slice()
	return out, nil
}

func parseComisionElement(r *xmlReader) (Committee, bool, error) {
	var (
		c             Committee
		fields        scalarTracker
		knownClass    string
		fallbackClass string
	)
	cDepth := r.depth
	for r.depth >= cDepth {
		tok, err := r.nextToken()
		if err != nil {
			return Committee{}, false, wrapXMLReadErr(err, "committees")
		}
		se, ok, err := checkContainerToken(tok, "committees")
		if err != nil {
			return Committee{}, false, err
		}
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("committees"); err != nil {
				return Committee{}, false, err
			}
			continue
		}
		if isErrorElementName(se.Name.Local) {
			return Committee{}, false, &UpstreamError{Message: fmt.Sprintf("upstream committees XML returned an error element (<%s>)", se.Name.Local)}
		}
		txt, err := r.readElementText("committees", se.Name.Local)
		if err != nil {
			return Committee{}, false, err
		}
		switch se.Name.Local {
		case "codigo":
			val := cleanSingleLine(txt)
			if err := fields.set("codigo", val, "committees"); err != nil {
				return Committee{}, false, err
			}
			c.Code = val
		case "nombre":
			val := cleanSingleLine(txt)
			if err := fields.set("nombre", val, "committees"); err != nil {
				return Committee{}, false, err
			}
			c.Name = val
		case "nombreBreve":
			val := cleanSingleLine(txt)
			if err := fields.set("nombreBreve", val, "committees"); err != nil {
				return Committee{}, false, err
			}
			c.ShortName = val
		case "codigoPadre":
			val := cleanSingleLine(txt)
			if err := fields.set("codigoPadre", val, "committees"); err != nil {
				return Committee{}, false, err
			}
			c.ParentCode = val
		case "claseCod", "claseCodigo":
			val := cleanSingleLine(txt)
			if err := fields.set("claseCod", val, "committees"); err != nil {
				return Committee{}, false, err
			}
			c.ClassCode = val
		case "clase", "claseComision", "claseLiteral", "claseNombre":
			val := cleanSingleLine(txt)
			if err := fields.set("clase", val, "committees"); err != nil {
				return Committee{}, false, err
			}
			knownClass = val
		default:
			// Unknown clase* fallback only applies if no recognized class tag is present (L10).
			if strings.HasPrefix(se.Name.Local, "clase") && fallbackClass == "" {
				fallbackClass = cleanSingleLine(txt)
			}
		}
	}
	if knownClass != "" {
		c.Class = knownClass
	} else {
		c.Class = fallbackClass
	}
	if c.Code == "" && c.Name == "" && c.ShortName == "" && c.ParentCode == "" && c.ClassCode == "" && c.Class == "" {
		return Committee{}, true, nil
	}
	return c, false, nil
}

// --- 4. tipoFich=9: Legislative Initiatives (<listaIniciativasLegislativas>) ---

type parsedInitiatives struct {
	LegislatureXML string
	Initiatives    []Initiative
	Warnings       []string
}

// ParseInitiativesXML parses tipoFich=9 (<listaIniciativasLegislativas>) in a single streaming pass through EOF.
func ParseInitiativesXML(ctx context.Context, data []byte) (parsedInitiatives, error) {
	if len(bytes.TrimSpace(stripSingleUTF8BOM(data))) == 0 {
		return parsedInitiatives{}, &UpstreamError{Message: "empty initiatives XML response from Senado de España"}
	}
	r, err := newXMLReader(ctx, data)
	if err != nil {
		return parsedInitiatives{}, err
	}
	root, err := r.readRootStart("initiatives")
	if err != nil {
		return parsedInitiatives{}, err
	}
	if root.Name.Space != "" || root.Name.Local != "listaIniciativasLegislativas" {
		return parsedInitiatives{}, &UpstreamError{Message: "unexpected root XML element in initiatives response (expected <listaIniciativasLegislativas>)"}
	}

	var (
		out          parsedInitiatives
		warns        warningCollector
		totalSeen    int
		skippedEmpty int
		unknownRoot  = map[string]int{}
		rootScalars  scalarTracker
	)
	if attr, ok := getAttr(root.Attr, "legislatura"); ok {
		out.LegislatureXML = cleanSingleLine(attr)
	}

	rootDepth := r.depth
	for r.depth >= rootDepth {
		tok, err := r.nextToken()
		if err != nil {
			return parsedInitiatives{}, wrapXMLReadErr(err, "initiatives")
		}
		se, ok, err := checkContainerToken(tok, "initiatives")
		if err != nil {
			return parsedInitiatives{}, err
		}
		if !ok {
			continue
		}
		switch {
		case se.Name.Space == "" && se.Name.Local == "legislatura":
			txt, err := r.readElementText("initiatives", "legislatura")
			if err != nil {
				return parsedInitiatives{}, err
			}
			val := cleanSingleLine(txt)
			if err := rootScalars.set("legislatura", val, "initiatives"); err != nil {
				return parsedInitiatives{}, err
			}
			out.LegislatureXML = val
		case se.Name.Space == "" && se.Name.Local == "iniciativa":
			totalSeen++
			if totalSeen > maxXMLRecords {
				return parsedInitiatives{}, &UpstreamError{Message: fmt.Sprintf("initiatives XML exceeded %d-record safety limit", maxXMLRecords)}
			}
			item, empty, err := parseIniciativaElement(r, &warns)
			if err != nil {
				return parsedInitiatives{}, err
			}
			if empty {
				skippedEmpty++
				continue
			}
			out.Initiatives = append(out.Initiatives, item)
		default:
			if err := r.handleUnknownContainerChild(se, "initiatives", "iniciativa", unknownRoot); err != nil {
				return parsedInitiatives{}, err
			}
		}
	}
	if err := r.verifyTrailingEOF("initiatives"); err != nil {
		return parsedInitiatives{}, err
	}
	if totalSeen == 0 && len(unknownRoot) > 0 {
		return parsedInitiatives{}, &UpstreamError{Message: "malformed initiatives XML: root contained unexpected child elements and no <iniciativa> records"}
	}
	if skippedEmpty > 0 {
		warns.add(fmt.Sprintf("skipped %d empty <iniciativa> element(s)", skippedEmpty))
	}
	if out.Initiatives == nil {
		out.Initiatives = []Initiative{}
	}
	out.Warnings = warns.slice()
	return out, nil
}

func parseIniciativaElement(r *xmlReader, warns *warningCollector) (Initiative, bool, error) {
	var (
		item          Initiative
		fields        scalarTracker
		voteSeen      = make(map[string]struct{})
		rawFiles      int
		rawAmendments int
		rawVotes      int
	)
	initDepth := r.depth
	for r.depth >= initDepth {
		tok, err := r.nextToken()
		if err != nil {
			return Initiative{}, false, wrapXMLReadErr(err, "initiatives")
		}
		se, ok, err := checkContainerToken(tok, "initiatives")
		if err != nil {
			return Initiative{}, false, err
		}
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("initiatives"); err != nil {
				return Initiative{}, false, err
			}
			continue
		}
		if isErrorElementName(se.Name.Local) {
			return Initiative{}, false, &UpstreamError{Message: fmt.Sprintf("upstream initiatives XML returned an error element (<%s>)", se.Name.Local)}
		}
		switch se.Name.Local {
		case "tipoExpediente":
			txt, err := r.readElementText("initiatives", "tipoExpediente")
			if err != nil {
				return Initiative{}, false, err
			}
			val := cleanSingleLine(txt)
			if err := fields.set("tipoExpediente", val, "initiatives"); err != nil {
				return Initiative{}, false, err
			}
			item.ExpedientType = val
		case "numeroExpediente":
			txt, err := r.readElementText("initiatives", "numeroExpediente")
			if err != nil {
				return Initiative{}, false, err
			}
			val := cleanSingleLine(txt)
			if err := fields.set("numeroExpediente", val, "initiatives"); err != nil {
				return Initiative{}, false, err
			}
			item.ExpedientNumber = val
		case "titulo":
			txt, err := r.readElementText("initiatives", "titulo")
			if err != nil {
				return Initiative{}, false, err
			}
			val := cleanSingleLine(txt)
			if err := fields.set("titulo", val, "initiatives"); err != nil {
				return Initiative{}, false, err
			}
			item.Title = val
		case "urlPagina":
			txt, err := r.readElementText("initiatives", "urlPagina")
			if err != nil {
				return Initiative{}, false, err
			}
			rawTrim := strings.TrimSpace(txt)
			if err := fields.set("urlPagina", rawTrim, "initiatives"); err != nil {
				return Initiative{}, false, err
			}
			if rawTrim != "" {
				if u, ok := normalizeSenadoURL(rawTrim); ok {
					item.PageURL = u
				} else {
					warns.add("omitted invalid or unsafe URL in <urlPagina>")
				}
			}
		case "fichero":
			rawFiles++
			if rawFiles > maxSubItems {
				return Initiative{}, false, &UpstreamError{Message: fmt.Sprintf("initiative file list exceeded %d-item safety limit", maxSubItems)}
			}
			f, err := parseInitiativeFile(r, warns)
			if err != nil {
				return Initiative{}, false, err
			}
			if f.URL != "" || f.Format != "" || f.Description != "" || f.Size != "" {
				item.Files = append(item.Files, f)
			}
		case "listaEnmiendas":
			if err := parseInitiativeAmendments(r, warns, &rawAmendments, &item.Amendments); err != nil {
				return Initiative{}, false, err
			}
		case "votaciones":
			if err := parseInitiativeVoteURLs(r, warns, &rawVotes, voteSeen, &item.VoteFileURLs); err != nil {
				return Initiative{}, false, err
			}
		default:
			if err := r.skipElement("initiatives"); err != nil {
				return Initiative{}, false, err
			}
		}
	}
	if item.ExpedientType == "" && item.ExpedientNumber == "" && item.Title == "" &&
		item.PageURL == "" && len(item.Files) == 0 && len(item.Amendments) == 0 && len(item.VoteFileURLs) == 0 {
		return Initiative{}, true, nil
	}
	return item, false, nil
}

func parseInitiativeFile(r *xmlReader, warns *warningCollector) (InitiativeFile, error) {
	var (
		f      InitiativeFile
		fields scalarTracker
	)
	fDepth := r.depth
	for r.depth >= fDepth {
		tok, err := r.nextToken()
		if err != nil {
			return InitiativeFile{}, wrapXMLReadErr(err, "initiatives")
		}
		se, ok, err := checkContainerToken(tok, "initiatives")
		if err != nil {
			return InitiativeFile{}, err
		}
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("initiatives"); err != nil {
				return InitiativeFile{}, err
			}
			continue
		}
		if isErrorElementName(se.Name.Local) {
			return InitiativeFile{}, &UpstreamError{Message: fmt.Sprintf("upstream initiatives XML returned an error element (<%s>)", se.Name.Local)}
		}
		txt, err := r.readElementText("initiatives", se.Name.Local)
		if err != nil {
			return InitiativeFile{}, err
		}
		switch se.Name.Local {
		case "fichUrl":
			rawTrim := strings.TrimSpace(txt)
			if err := fields.set("fichUrl", rawTrim, "initiatives"); err != nil {
				return InitiativeFile{}, err
			}
			if rawTrim != "" {
				if u, ok := normalizeSenadoURL(rawTrim); ok {
					f.URL = u
				} else {
					warns.add("omitted invalid or unsafe URL in <fichUrl>")
				}
			}
		case "fichFormato":
			val := cleanSingleLine(txt)
			if err := fields.set("fichFormato", val, "initiatives"); err != nil {
				return InitiativeFile{}, err
			}
			f.Format = val
		case "fichDescripcion", "fichTitulo":
			val := cleanSingleLine(txt)
			if err := fields.set("fichDescripcion", val, "initiatives"); err != nil {
				return InitiativeFile{}, err
			}
			f.Description = val
		case "fichTamano":
			val := cleanSingleLine(txt)
			if err := fields.set("fichTamano", val, "initiatives"); err != nil {
				return InitiativeFile{}, err
			}
			f.Size = val
		}
	}
	return f, nil
}

func parseInitiativeAmendments(r *xmlReader, warns *warningCollector, rawCount *int, out *[]InitiativeAmendment) error {
	var current InitiativeAmendment
	flushCurrent := func() error {
		if current.Title != "" || current.URL != "" {
			*rawCount++
			if *rawCount > maxSubItems {
				return &UpstreamError{Message: fmt.Sprintf("initiative amendment list exceeded %d-item safety limit", maxSubItems)}
			}
			*out = append(*out, current)
			current = InitiativeAmendment{}
		}
		return nil
	}
	listDepth := r.depth
	for r.depth >= listDepth {
		tok, err := r.nextToken()
		if err != nil {
			return wrapXMLReadErr(err, "initiatives")
		}
		se, ok, err := checkContainerToken(tok, "initiatives")
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("initiatives"); err != nil {
				return err
			}
			continue
		}
		if isErrorElementName(se.Name.Local) {
			return &UpstreamError{Message: fmt.Sprintf("upstream initiatives XML returned an error element (<%s>)", se.Name.Local)}
		}
		switch se.Name.Local {
		case "tituloListaEnm":
			txt, err := r.readElementText("initiatives", "tituloListaEnm")
			if err != nil {
				return err
			}
			if current.Title != "" {
				if err := flushCurrent(); err != nil {
					return err
				}
			}
			cleaned := cleanSingleLine(txt)
			if cleaned == "" && current.URL == "" {
				*rawCount++
				if *rawCount > maxSubItems {
					return &UpstreamError{Message: fmt.Sprintf("initiative amendment list exceeded %d-item safety limit", maxSubItems)}
				}
			}
			current.Title = cleaned
		case "urlListaEnm":
			txt, err := r.readElementText("initiatives", "urlListaEnm")
			if err != nil {
				return err
			}
			if current.URL != "" {
				if err := flushCurrent(); err != nil {
					return err
				}
			}
			rawTrim := strings.TrimSpace(txt)
			if rawTrim != "" {
				if u, ok := normalizeSenadoURL(rawTrim); ok {
					current.URL = u
				} else {
					warns.add("omitted invalid or unsafe URL in <urlListaEnm>")
					if current.Title == "" {
						*rawCount++
						if *rawCount > maxSubItems {
							return &UpstreamError{Message: fmt.Sprintf("initiative amendment list exceeded %d-item safety limit", maxSubItems)}
						}
					}
				}
			} else if current.Title == "" {
				*rawCount++
				if *rawCount > maxSubItems {
					return &UpstreamError{Message: fmt.Sprintf("initiative amendment list exceeded %d-item safety limit", maxSubItems)}
				}
			}
		default:
			before := *rawCount
			if err := parseInitiativeAmendments(r, warns, rawCount, out); err != nil {
				return err
			}
			if *rawCount == before {
				*rawCount++
				if *rawCount > maxSubItems {
					return &UpstreamError{Message: fmt.Sprintf("initiative amendment list exceeded %d-item safety limit", maxSubItems)}
				}
			}
		}
	}
	return flushCurrent()
}

func parseInitiativeVoteURLs(r *xmlReader, warns *warningCollector, rawCount *int, seen map[string]struct{}, out *[]string) error {
	vDepth := r.depth
	for r.depth >= vDepth {
		tok, err := r.nextToken()
		if err != nil {
			return wrapXMLReadErr(err, "initiatives")
		}
		se, ok, err := checkContainerToken(tok, "initiatives")
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("initiatives"); err != nil {
				return err
			}
			continue
		}
		if isErrorElementName(se.Name.Local) {
			return &UpstreamError{Message: fmt.Sprintf("upstream initiatives XML returned an error element (<%s>)", se.Name.Local)}
		}
		switch se.Name.Local {
		case "fichUrlVotaciones":
			*rawCount++
			if *rawCount > maxSubItems {
				return &UpstreamError{Message: fmt.Sprintf("initiative vote file list exceeded %d-item safety limit", maxSubItems)}
			}
			txt, err := r.readElementText("initiatives", "fichUrlVotaciones")
			if err != nil {
				return err
			}
			if strings.TrimSpace(txt) != "" {
				if u, ok := normalizeSenadoURL(txt); ok {
					if _, exists := seen[u]; !exists {
						seen[u] = struct{}{}
						*out = append(*out, u)
					}
				} else {
					warns.add("omitted invalid or unsafe URL in <fichUrlVotaciones>")
				}
			}
		case "fichGenVotaciones":
			before := *rawCount
			if err := parseInitiativeVoteURLs(r, warns, rawCount, seen, out); err != nil {
				return err
			}
			if *rawCount == before {
				*rawCount++
				if *rawCount > maxSubItems {
					return &UpstreamError{Message: fmt.Sprintf("initiative vote file list exceeded %d-item safety limit", maxSubItems)}
				}
			}
		default:
			if err := r.skipElement("initiatives"); err != nil {
				return err
			}
		}
	}
	return nil
}

// --- 5. tipoFich=10: Historical Senators since 1977 (<senadores1977>) ---

type parsedSenators struct {
	Senators []Senator
	Warnings []string
}

// ParseSenatorsXML parses tipoFich=10 (<senadores1977>) in a single streaming pass through EOF.
// Preserves all fields verbatim including upstream records where grupoCod/grupoSiglas are shifted.
func ParseSenatorsXML(ctx context.Context, data []byte) (parsedSenators, error) {
	if len(bytes.TrimSpace(stripSingleUTF8BOM(data))) == 0 {
		return parsedSenators{}, &UpstreamError{Message: "empty senators XML response from Senado de España"}
	}
	r, err := newXMLReader(ctx, data)
	if err != nil {
		return parsedSenators{}, err
	}
	root, err := r.readRootStart("senators")
	if err != nil {
		return parsedSenators{}, err
	}
	if root.Name.Space != "" || root.Name.Local != "senadores1977" {
		return parsedSenators{}, &UpstreamError{Message: "unexpected root XML element in senators response (expected <senadores1977>)"}
	}

	var (
		out          parsedSenators
		warns        warningCollector
		totalSeen    int
		skippedEmpty int
		unknownRoot  = map[string]int{}
	)

	rootDepth := r.depth
	for r.depth >= rootDepth {
		tok, err := r.nextToken()
		if err != nil {
			return parsedSenators{}, wrapXMLReadErr(err, "senators")
		}
		se, ok, err := checkContainerToken(tok, "senators")
		if err != nil {
			return parsedSenators{}, err
		}
		if !ok {
			continue
		}
		if se.Name.Space == "" && se.Name.Local == "senador" {
			totalSeen++
			if totalSeen > maxXMLRecords {
				return parsedSenators{}, &UpstreamError{Message: fmt.Sprintf("senators XML exceeded %d-record safety limit", maxXMLRecords)}
			}
			s, empty, err := parseSenadorElement(r)
			if err != nil {
				return parsedSenators{}, err
			}
			if empty {
				skippedEmpty++
				continue
			}
			out.Senators = append(out.Senators, s)
		} else {
			if err := r.handleUnknownContainerChild(se, "senators", "senador", unknownRoot); err != nil {
				return parsedSenators{}, err
			}
		}
	}
	if err := r.verifyTrailingEOF("senators"); err != nil {
		return parsedSenators{}, err
	}
	if totalSeen == 0 && len(unknownRoot) > 0 {
		return parsedSenators{}, &UpstreamError{Message: "malformed senators XML: root contained unexpected child elements and no <senador> records"}
	}
	if skippedEmpty > 0 {
		warns.add(fmt.Sprintf("skipped %d empty <senador> element(s)", skippedEmpty))
	}
	if out.Senators == nil {
		out.Senators = []Senator{}
	}
	out.Warnings = warns.slice()
	return out, nil
}

func detectShiftedSenatorGroup(s Senator) bool {
	if isDigitsOnly(s.GroupAcronym) {
		return true
	}
	if s.GroupCode != "" && !isDigitsOnly(s.GroupCode) {
		if s.OriginPlace != "" && strings.EqualFold(s.GroupCode, s.OriginPlace) {
			return true
		}
		if strings.Contains(s.GroupCode, ":") || strings.Contains(s.GroupCode, " ") {
			return true
		}
	}
	return false
}

func parseSenadorElement(r *xmlReader) (Senator, bool, error) {
	var (
		s      Senator
		fields scalarTracker
	)
	sDepth := r.depth
	for r.depth >= sDepth {
		tok, err := r.nextToken()
		if err != nil {
			return Senator{}, false, wrapXMLReadErr(err, "senators")
		}
		se, ok, err := checkContainerToken(tok, "senators")
		if err != nil {
			return Senator{}, false, err
		}
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("senators"); err != nil {
				return Senator{}, false, err
			}
			continue
		}
		if isErrorElementName(se.Name.Local) {
			return Senator{}, false, &UpstreamError{Message: fmt.Sprintf("upstream senators XML returned an error element (<%s>)", se.Name.Local)}
		}
		txt, err := r.readElementText("senators", se.Name.Local)
		if err != nil {
			return Senator{}, false, err
		}
		switch se.Name.Local {
		case "nombre":
			val := cleanSingleLine(txt)
			if err := fields.set("nombre", val, "senators"); err != nil {
				return Senator{}, false, err
			}
			s.FirstName = val
		case "apellidos":
			val := cleanSingleLine(txt)
			if err := fields.set("apellidos", val, "senators"); err != nil {
				return Senator{}, false, err
			}
			s.LastName = val
		case "legislatura":
			val := cleanSingleLine(txt)
			if err := fields.set("legislatura", val, "senators"); err != nil {
				return Senator{}, false, err
			}
			s.Legislature = val
		case "ultCredencial":
			val := cleanSingleLine(txt)
			if err := fields.set("ultCredencial", val, "senators"); err != nil {
				return Senator{}, false, err
			}
			s.LastCredential = val
		case "procedTipo":
			val := cleanSingleLine(txt)
			if err := fields.set("procedTipo", val, "senators"); err != nil {
				return Senator{}, false, err
			}
			s.OriginType = val
		case "procedLiteral":
			val := cleanSingleLine(txt)
			if err := fields.set("procedLiteral", val, "senators"); err != nil {
				return Senator{}, false, err
			}
			s.OriginLabel = val
		case "procedLugar":
			val := cleanSingleLine(txt)
			if err := fields.set("procedLugar", val, "senators"); err != nil {
				return Senator{}, false, err
			}
			s.OriginPlace = val
		case "grupoCod":
			// Preserve verbatim even when non-numeric (known upstream column-shift quirk).
			val := cleanSingleLine(txt)
			if err := fields.set("grupoCod", val, "senators"); err != nil {
				return Senator{}, false, err
			}
			s.GroupCode = val
		case "grupoSiglas":
			val := cleanSingleLine(txt)
			if err := fields.set("grupoSiglas", val, "senators"); err != nil {
				return Senator{}, false, err
			}
			s.GroupAcronym = val
		case "grupoNombre":
			val := cleanSingleLine(txt)
			if err := fields.set("grupoNombre", val, "senators"); err != nil {
				return Senator{}, false, err
			}
			s.GroupName = val
		case "partido":
			val := cleanSingleLine(txt)
			if err := fields.set("partido", val, "senators"); err != nil {
				return Senator{}, false, err
			}
			s.Party = val
		case "partidoNombre":
			val := cleanSingleLine(txt)
			if err := fields.set("partidoNombre", val, "senators"); err != nil {
				return Senator{}, false, err
			}
			s.PartyName = val
		case "partidoSiglas":
			val := cleanSingleLine(txt)
			if err := fields.set("partidoSiglas", val, "senators"); err != nil {
				return Senator{}, false, err
			}
			s.PartyAcronym = val
		}
	}
	s.FullName = buildFullName(s.FirstName, s.LastName)
	if s.Party == "" {
		if s.PartyName != "" {
			s.Party = s.PartyName
		} else if s.PartyAcronym != "" {
			s.Party = s.PartyAcronym
		}
	}
	s.GroupColumnsShifted = detectShiftedSenatorGroup(s)

	if s.FullName == "" && s.Legislature == "" && s.LastCredential == "" &&
		s.OriginType == "" && s.OriginLabel == "" && s.OriginPlace == "" &&
		s.GroupCode == "" && s.GroupAcronym == "" && s.GroupName == "" &&
		s.Party == "" && s.PartyName == "" && s.PartyAcronym == "" {
		return Senator{}, true, nil
	}
	return s, false, nil
}

// --- 6. tipoFich=14: Plenary Sessions (<listaSesionesPlenarias>) ---

type parsedSessions struct {
	Sessions []PlenarySession
	Warnings []string
}

// ParseSessionsXML parses tipoFich=14 (<listaSesionesPlenarias>) in a single streaming pass through EOF.
func ParseSessionsXML(ctx context.Context, data []byte) (parsedSessions, error) {
	if len(bytes.TrimSpace(stripSingleUTF8BOM(data))) == 0 {
		return parsedSessions{}, &UpstreamError{Message: "empty sessions XML response from Senado de España"}
	}
	r, err := newXMLReader(ctx, data)
	if err != nil {
		return parsedSessions{}, err
	}
	root, err := r.readRootStart("sessions")
	if err != nil {
		return parsedSessions{}, err
	}
	if root.Name.Space != "" || root.Name.Local != "listaSesionesPlenarias" {
		return parsedSessions{}, &UpstreamError{Message: "unexpected root XML element in sessions response (expected <listaSesionesPlenarias>)"}
	}

	var (
		out          parsedSessions
		warns        warningCollector
		totalSeen    int
		skippedEmpty int
		unknownRoot  = map[string]int{}
	)

	rootDepth := r.depth
	for r.depth >= rootDepth {
		tok, err := r.nextToken()
		if err != nil {
			return parsedSessions{}, wrapXMLReadErr(err, "sessions")
		}
		se, ok, err := checkContainerToken(tok, "sessions")
		if err != nil {
			return parsedSessions{}, err
		}
		if !ok {
			continue
		}
		if se.Name.Space == "" && se.Name.Local == "sesionPlenaria" {
			totalSeen++
			if totalSeen > maxXMLRecords {
				return parsedSessions{}, &UpstreamError{Message: fmt.Sprintf("sessions XML exceeded %d-record safety limit", maxXMLRecords)}
			}
			s, empty, err := parseSesionElement(r, &warns)
			if err != nil {
				return parsedSessions{}, err
			}
			if empty {
				skippedEmpty++
				continue
			}
			out.Sessions = append(out.Sessions, s)
		} else {
			if err := r.handleUnknownContainerChild(se, "sessions", "sesionPlenaria", unknownRoot); err != nil {
				return parsedSessions{}, err
			}
		}
	}
	if err := r.verifyTrailingEOF("sessions"); err != nil {
		return parsedSessions{}, err
	}
	if totalSeen == 0 && len(unknownRoot) > 0 {
		return parsedSessions{}, &UpstreamError{Message: "malformed sessions XML: root contained unexpected child elements and no <sesionPlenaria> records"}
	}
	if skippedEmpty > 0 {
		warns.add(fmt.Sprintf("skipped %d empty <sesionPlenaria> element(s)", skippedEmpty))
	}
	if out.Sessions == nil {
		out.Sessions = []PlenarySession{}
	}
	out.Warnings = warns.slice()
	return out, nil
}

func parseSesionElement(r *xmlReader, warns *warningCollector) (PlenarySession, bool, error) {
	var (
		s      PlenarySession
		fields scalarTracker
	)
	sDepth := r.depth
	for r.depth >= sDepth {
		tok, err := r.nextToken()
		if err != nil {
			return PlenarySession{}, false, wrapXMLReadErr(err, "sessions")
		}
		se, ok, err := checkContainerToken(tok, "sessions")
		if err != nil {
			return PlenarySession{}, false, err
		}
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("sessions"); err != nil {
				return PlenarySession{}, false, err
			}
			continue
		}
		if isErrorElementName(se.Name.Local) {
			return PlenarySession{}, false, &UpstreamError{Message: fmt.Sprintf("upstream sessions XML returned an error element (<%s>)", se.Name.Local)}
		}
		txt, err := r.readElementText("sessions", se.Name.Local)
		if err != nil {
			return PlenarySession{}, false, err
		}
		switch se.Name.Local {
		case "sesionLegislatura":
			val := cleanSingleLine(txt)
			if err := fields.set("sesionLegislatura", val, "sessions"); err != nil {
				return PlenarySession{}, false, err
			}
			s.Legislature = val
		case "sesionNumero":
			val := cleanSingleLine(txt)
			if err := fields.set("sesionNumero", val, "sessions"); err != nil {
				return PlenarySession{}, false, err
			}
			v, w := parseOptionalNonNegInt(txt, "sesionNumero")
			s.SessionNumber = v
			warns.add(w)
		case "sesionFechaInicio":
			norm, iso, valid := normalizeSpanishDate(txt)
			if err := fields.set("sesionFechaInicio", norm, "sessions"); err != nil {
				return PlenarySession{}, false, err
			}
			s.StartDate = norm
			s.parsedISODate = iso
			if !valid {
				warns.add("preserved unparsed date in <sesionFechaInicio>")
			}
		case "sesionHoraInicio":
			val := cleanSingleLine(txt)
			if err := fields.set("sesionHoraInicio", val, "sessions"); err != nil {
				return PlenarySession{}, false, err
			}
			s.StartTime = val
		case "sesionTitulo":
			val := cleanSingleLine(txt)
			if err := fields.set("sesionTitulo", val, "sessions"); err != nil {
				return PlenarySession{}, false, err
			}
			s.Title = val
		case "urlPagina":
			rawTrim := strings.TrimSpace(txt)
			if err := fields.set("urlPagina", rawTrim, "sessions"); err != nil {
				return PlenarySession{}, false, err
			}
			if rawTrim != "" {
				if u, ok := normalizeSenadoURL(rawTrim); ok {
					s.PageURL = u
				} else {
					warns.add("omitted invalid or unsafe URL in <urlPagina>")
				}
			}
		case "urlPaginaVotaciones":
			rawTrim := strings.TrimSpace(txt)
			if err := fields.set("urlPaginaVotaciones", rawTrim, "sessions"); err != nil {
				return PlenarySession{}, false, err
			}
			if rawTrim != "" {
				if u, ok := normalizeSenadoURL(rawTrim); ok {
					s.VotesPageURL = u
				} else {
					warns.add("omitted invalid or unsafe URL in <urlPaginaVotaciones>")
				}
			}
		case "fichUrlVotaciones":
			rawTrim := strings.TrimSpace(txt)
			if err := fields.set("fichUrlVotaciones", rawTrim, "sessions"); err != nil {
				return PlenarySession{}, false, err
			}
			if rawTrim != "" {
				if u, ok := normalizeSenadoURL(rawTrim); ok {
					s.VotesFileURL = u
				} else {
					warns.add("omitted invalid or unsafe URL in <fichUrlVotaciones>")
				}
			}
		case "fichUrlDetalleSesion":
			rawTrim := strings.TrimSpace(txt)
			if err := fields.set("fichUrlDetalleSesion", rawTrim, "sessions"); err != nil {
				return PlenarySession{}, false, err
			}
			if rawTrim != "" {
				if u, ok := normalizeSenadoURL(rawTrim); ok {
					s.DetailFileURL = u
				} else {
					warns.add("omitted invalid or unsafe URL in <fichUrlDetalleSesion>")
				}
			}
		}
	}
	if s.Title == "" && s.SessionNumber == nil && s.StartDate == "" && s.StartTime == "" &&
		s.Legislature == "" && s.PageURL == "" && s.VotesPageURL == "" && s.VotesFileURL == "" && s.DetailFileURL == "" {
		return PlenarySession{}, true, nil
	}
	return s, false, nil
}

// --- 7. tipoFich=19: Parliamentary Agenda (<agendas fecha_informe="...">) ---

type parsedAgenda struct {
	ReportDate string
	Entries    []AgendaEntry
	Warnings   []string
}

// ParseAgendaXML parses tipoFich=19 (<agendas>) in a single streaming pass through EOF.
func ParseAgendaXML(ctx context.Context, data []byte) (parsedAgenda, error) {
	if len(bytes.TrimSpace(stripSingleUTF8BOM(data))) == 0 {
		return parsedAgenda{}, &UpstreamError{Message: "empty agenda XML response from Senado de España"}
	}
	r, err := newXMLReader(ctx, data)
	if err != nil {
		return parsedAgenda{}, err
	}
	root, err := r.readRootStart("agenda")
	if err != nil {
		return parsedAgenda{}, err
	}
	if root.Name.Space != "" || root.Name.Local != "agendas" {
		return parsedAgenda{}, &UpstreamError{Message: "unexpected root XML element in agenda response (expected <agendas>)"}
	}

	var (
		out          parsedAgenda
		warns        warningCollector
		totalSeen    int
		skippedEmpty int
		unknownRoot  = map[string]int{}
	)

	if attr, ok := getAttr(root.Attr, "fecha_informe"); ok {
		norm, _, valid := normalizeSpanishDate(attr)
		out.ReportDate = norm
		if !valid {
			warns.add("preserved unparsed date in fecha_informe attribute")
		}
	}

	rootDepth := r.depth
	for r.depth >= rootDepth {
		tok, err := r.nextToken()
		if err != nil {
			return parsedAgenda{}, wrapXMLReadErr(err, "agenda")
		}
		se, ok, err := checkContainerToken(tok, "agenda")
		if err != nil {
			return parsedAgenda{}, err
		}
		if !ok {
			continue
		}
		if se.Name.Space == "" && se.Name.Local == "agenda" {
			totalSeen++
			if totalSeen > maxXMLRecords {
				return parsedAgenda{}, &UpstreamError{Message: fmt.Sprintf("agenda XML exceeded %d-record safety limit", maxXMLRecords)}
			}
			entry, empty, err := parseAgendaElement(r, &warns)
			if err != nil {
				return parsedAgenda{}, err
			}
			if empty {
				skippedEmpty++
				continue
			}
			out.Entries = append(out.Entries, entry)
		} else {
			if err := r.handleUnknownContainerChild(se, "agenda", "agenda", unknownRoot); err != nil {
				return parsedAgenda{}, err
			}
		}
	}
	if err := r.verifyTrailingEOF("agenda"); err != nil {
		return parsedAgenda{}, err
	}
	if totalSeen == 0 && len(unknownRoot) > 0 {
		return parsedAgenda{}, &UpstreamError{Message: "malformed agenda XML: root contained unexpected child elements and no <agenda> records"}
	}
	if skippedEmpty > 0 {
		warns.add(fmt.Sprintf("skipped %d empty <agenda> element(s)", skippedEmpty))
	}
	if out.Entries == nil {
		out.Entries = []AgendaEntry{}
	}
	out.Warnings = warns.slice()
	return out, nil
}

func parseAgendaElement(r *xmlReader, warns *warningCollector) (AgendaEntry, bool, error) {
	var (
		e      AgendaEntry
		fields scalarTracker
	)
	eDepth := r.depth
	for r.depth >= eDepth {
		tok, err := r.nextToken()
		if err != nil {
			return AgendaEntry{}, false, wrapXMLReadErr(err, "agenda")
		}
		se, ok, err := checkContainerToken(tok, "agenda")
		if err != nil {
			return AgendaEntry{}, false, err
		}
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("agenda"); err != nil {
				return AgendaEntry{}, false, err
			}
			continue
		}
		if isErrorElementName(se.Name.Local) {
			return AgendaEntry{}, false, &UpstreamError{Message: fmt.Sprintf("upstream agenda XML returned an error element (<%s>)", se.Name.Local)}
		}
		txt, err := r.readElementText("agenda", se.Name.Local)
		if err != nil {
			return AgendaEntry{}, false, err
		}
		switch se.Name.Local {
		case "apellidos":
			val := cleanSingleLine(txt)
			if err := fields.set("apellidos", val, "agenda"); err != nil {
				return AgendaEntry{}, false, err
			}
			e.LastName = val
		case "nombre":
			val := cleanSingleLine(txt)
			if err := fields.set("nombre", val, "agenda"); err != nil {
				return AgendaEntry{}, false, err
			}
			e.FirstName = val
		case "actividad":
			val := cleanSingleLine(txt)
			if err := fields.set("actividad", val, "agenda"); err != nil {
				return AgendaEntry{}, false, err
			}
			e.Activity = val
		case "fecha_pub":
			norm, iso, valid := normalizeSpanishDate(txt)
			if err := fields.set("fecha_pub", norm, "agenda"); err != nil {
				return AgendaEntry{}, false, err
			}
			e.Date = norm
			e.parsedISODate = iso
			if !valid {
				warns.add("preserved unparsed date in <fecha_pub>")
			}
		case "horaini":
			val := cleanSingleLine(txt)
			if err := fields.set("horaini", val, "agenda"); err != nil {
				return AgendaEntry{}, false, err
			}
			e.StartTime = val
		case "horafin":
			val := cleanSingleLine(txt)
			if err := fields.set("horafin", val, "agenda"); err != nil {
				return AgendaEntry{}, false, err
			}
			e.EndTime = val
		case "lugar":
			val := cleanSingleLine(txt)
			if err := fields.set("lugar", val, "agenda"); err != nil {
				return AgendaEntry{}, false, err
			}
			e.Location = val
		}
	}
	e.FullName = buildFullName(e.FirstName, e.LastName)
	if e.FullName == "" && e.Activity == "" && e.Date == "" && e.StartTime == "" && e.EndTime == "" && e.Location == "" {
		return AgendaEntry{}, true, nil
	}
	return e, false, nil
}

// --- 8. tipoFich=20: Current Hemiciclo (<hemiciclo>/<escaños>/<escaño>) ---

type parsedHemiciclo struct {
	Legislature     string
	ReportDate      string
	Seats           []HemicicloSeat
	SourceRecords   int
	SkippedEmpty    int
	IncompleteCount int
	Warnings        []string
}

// ParseHemicicloXML parses tipoFich=20 (<hemiciclo>/<escaños>/<escaño>) in a single streaming pass through EOF.
func ParseHemicicloXML(ctx context.Context, data []byte) (parsedHemiciclo, error) {
	if len(bytes.TrimSpace(stripSingleUTF8BOM(data))) == 0 {
		return parsedHemiciclo{}, &UpstreamError{Message: "empty hemiciclo XML response from Senado de España"}
	}
	r, err := newXMLReader(ctx, data)
	if err != nil {
		return parsedHemiciclo{}, err
	}
	root, err := r.readRootStart("hemiciclo")
	if err != nil {
		return parsedHemiciclo{}, err
	}
	if root.Name.Space != "" || root.Name.Local != "hemiciclo" {
		return parsedHemiciclo{}, &UpstreamError{Message: "unexpected root XML element in hemiciclo response (expected <hemiciclo>)"}
	}

	var (
		out         parsedHemiciclo
		warns       warningCollector
		wrapperCnt  int
		unknownRoot = map[string]int{}
	)

	if attr, ok := getAttr(root.Attr, "legislatura"); ok {
		out.Legislature = cleanSingleLine(attr)
	}
	if attr, ok := getAttr(root.Attr, "fecha_informe"); ok {
		norm, _, valid := normalizeSpanishDate(attr)
		out.ReportDate = norm
		if !valid {
			warns.add("preserved unparsed date in fecha_informe attribute")
		}
	}

	rootDepth := r.depth
	for r.depth >= rootDepth {
		tok, err := r.nextToken()
		if err != nil {
			return parsedHemiciclo{}, wrapXMLReadErr(err, "hemiciclo")
		}
		se, ok, err := checkContainerToken(tok, "hemiciclo")
		if err != nil {
			return parsedHemiciclo{}, err
		}
		if !ok {
			continue
		}
		if se.Name.Space == "" && se.Name.Local == "escaños" {
			wrapperCnt++
			if wrapperCnt > 1 {
				return parsedHemiciclo{}, &UpstreamError{Message: "malformed hemiciclo XML: multiple <escaños> wrapper elements"}
			}
			wrapDepth := r.depth
			for r.depth >= wrapDepth {
				etok, err := r.nextToken()
				if err != nil {
					return parsedHemiciclo{}, wrapXMLReadErr(err, "hemiciclo")
				}
				ese, ok, err := checkContainerToken(etok, "hemiciclo")
				if err != nil {
					return parsedHemiciclo{}, err
				}
				if !ok {
					continue
				}
				if ese.Name.Space == "" && ese.Name.Local == "escaño" {
					out.SourceRecords++
					if out.SourceRecords > maxXMLRecords {
						return parsedHemiciclo{}, &UpstreamError{Message: fmt.Sprintf("hemiciclo XML exceeded %d-record safety limit", maxXMLRecords)}
					}
					seat, empty, incomplete, err := parseEscanoElement(r, &warns)
					if err != nil {
						return parsedHemiciclo{}, err
					}
					if empty {
						out.SkippedEmpty++
						continue
					}
					if incomplete {
						out.IncompleteCount++
					}
					out.Seats = append(out.Seats, seat)
				} else {
					if ese.Name.Space != "" {
						return parsedHemiciclo{}, &UpstreamError{Message: fmt.Sprintf("malformed hemiciclo XML: unexpected namespaced element <%s> inside <escaños>", ese.Name.Local)}
					}
					if isErrorElementName(ese.Name.Local) {
						return parsedHemiciclo{}, &UpstreamError{Message: fmt.Sprintf("upstream hemiciclo XML returned an error element (<%s>)", ese.Name.Local)}
					}
					return parsedHemiciclo{}, &UpstreamError{Message: fmt.Sprintf("malformed hemiciclo XML: unexpected element <%s> inside <escaños> (expected <escaño>)", ese.Name.Local)}
				}
			}
		} else {
			if err := r.handleUnknownContainerChild(se, "hemiciclo", "escaños", unknownRoot); err != nil {
				return parsedHemiciclo{}, err
			}
		}
	}
	if err := r.verifyTrailingEOF("hemiciclo"); err != nil {
		return parsedHemiciclo{}, err
	}
	if wrapperCnt != 1 {
		return parsedHemiciclo{}, &UpstreamError{Message: "malformed hemiciclo XML: missing <escaños> element"}
	}
	if out.SourceRecords == 0 && len(unknownRoot) > 0 {
		return parsedHemiciclo{}, &UpstreamError{Message: "malformed hemiciclo XML: root contained unexpected child elements and no <escaño> records"}
	}
	// Check internal legislature consistency (H04).
	if out.Legislature != "" {
		rootLeg, rootOK := ParseLegislatureNumber(out.Legislature)
		if !rootOK {
			return parsedHemiciclo{}, &UpstreamError{Message: fmt.Sprintf("hemiciclo XML declared unrecognized root legislature %q", out.Legislature)}
		}
		for _, seat := range out.Seats {
			if seat.Legislature != "" {
				seatLeg, seatOK := ParseLegislatureNumber(seat.Legislature)
				if !seatOK || seatLeg != rootLeg {
					return parsedHemiciclo{}, &UpstreamError{Message: fmt.Sprintf("hemiciclo XML contained seat legislature %q contradicting root legislature %q", seat.Legislature, out.Legislature)}
				}
			}
		}
	}
	if out.SkippedEmpty > 0 {
		warns.add(fmt.Sprintf("skipped %d blank <escaño> element(s) with no populated fields", out.SkippedEmpty))
	}
	if out.IncompleteCount > 0 {
		warns.add(fmt.Sprintf("retained %d partially populated <escaño> record(s) missing seat number, senator name, and party", out.IncompleteCount))
	}
	if out.Seats == nil {
		out.Seats = []HemicicloSeat{}
	}
	out.Warnings = warns.slice()
	return out, nil
}

func parseEscanoElement(r *xmlReader, warns *warningCollector) (HemicicloSeat, bool, bool, error) {
	var (
		s      HemicicloSeat
		fields scalarTracker
	)
	sDepth := r.depth
	for r.depth >= sDepth {
		tok, err := r.nextToken()
		if err != nil {
			return HemicicloSeat{}, false, false, wrapXMLReadErr(err, "hemiciclo")
		}
		se, ok, err := checkContainerToken(tok, "hemiciclo")
		if err != nil {
			return HemicicloSeat{}, false, false, err
		}
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("hemiciclo"); err != nil {
				return HemicicloSeat{}, false, false, err
			}
			continue
		}
		if isErrorElementName(se.Name.Local) {
			return HemicicloSeat{}, false, false, &UpstreamError{Message: fmt.Sprintf("upstream hemiciclo XML returned an error element (<%s>)", se.Name.Local)}
		}
		txt, err := r.readElementText("hemiciclo", se.Name.Local)
		if err != nil {
			return HemicicloSeat{}, false, false, err
		}
		switch se.Name.Local {
		case "número":
			val := cleanSingleLine(txt)
			if err := fields.set("número", val, "hemiciclo"); err != nil {
				return HemicicloSeat{}, false, false, err
			}
			s.SeatNumber = val
		case "nombre":
			val := cleanSingleLine(txt)
			if err := fields.set("nombre", val, "hemiciclo"); err != nil {
				return HemicicloSeat{}, false, false, err
			}
			s.FirstName = val
		case "apellidos":
			val := cleanSingleLine(txt)
			if err := fields.set("apellidos", val, "hemiciclo"); err != nil {
				return HemicicloSeat{}, false, false, err
			}
			s.LastName = val
		case "partido_político":
			val := cleanSingleLine(txt)
			if err := fields.set("partido_político", val, "hemiciclo"); err != nil {
				return HemicicloSeat{}, false, false, err
			}
			s.Party = val
		case "fecha_designación":
			norm, _, valid := normalizeSpanishDate(txt)
			if err := fields.set("fecha_designación", norm, "hemiciclo"); err != nil {
				return HemicicloSeat{}, false, false, err
			}
			s.AppointmentDate = norm
			if !valid {
				warns.add("preserved unparsed date in <fecha_designación>")
			}
		case "sexo":
			val := cleanSingleLine(txt)
			if err := fields.set("sexo", val, "hemiciclo"); err != nil {
				return HemicicloSeat{}, false, false, err
			}
			s.Gender = val
		case "legislatura":
			val := cleanSingleLine(txt)
			if err := fields.set("legislatura", val, "hemiciclo"); err != nil {
				return HemicicloSeat{}, false, false, err
			}
			s.Legislature = val
		case "procedencia":
			val := cleanSingleLine(txt)
			if err := fields.set("procedencia", val, "hemiciclo"); err != nil {
				return HemicicloSeat{}, false, false, err
			}
			s.Origin = val
		case "circunscripción":
			val := cleanSingleLine(txt)
			if err := fields.set("circunscripción", val, "hemiciclo"); err != nil {
				return HemicicloSeat{}, false, false, err
			}
			s.Constituency = val
		case "comunidad_autónoma":
			val := cleanSingleLine(txt)
			if err := fields.set("comunidad_autónoma", val, "hemiciclo"); err != nil {
				return HemicicloSeat{}, false, false, err
			}
			s.AutonomousCommunity = val
		}
	}
	s.FullName = buildFullName(s.FirstName, s.LastName)
	// Only treat as empty if ALL fields are blank; retain partially populated seats (H05).
	if s.FullName == "" && s.SeatNumber == "" && s.Party == "" &&
		s.AppointmentDate == "" && s.Gender == "" && s.Legislature == "" &&
		s.Origin == "" && s.Constituency == "" && s.AutonomousCommunity == "" {
		return HemicicloSeat{}, true, false, nil
	}
	incomplete := s.FullName == "" && s.SeatNumber == "" && s.Party == ""
	return s, false, incomplete, nil
}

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
)

const (
	maxXMLDepth    = 64
	maxXMLElements = 100000
	maxXMLRecords  = 15000
	maxSubItems    = 500
	maxWarnings    = 32
)

func newSafeXMLDecoder(data []byte) *xml.Decoder {
	dec := xml.NewDecoder(bytes.NewReader(data))
	// Strict XML parsing with no custom or external entity expansion.
	dec.Strict = true
	dec.Entity = map[string]string{}
	return dec
}

type xmlReader struct {
	ctx      context.Context
	dec      *xml.Decoder
	depth    int
	elements int
	tokens   int
}

func newXMLReader(ctx context.Context, data []byte) *xmlReader {
	if ctx == nil {
		ctx = context.Background()
	}
	return &xmlReader{
		ctx: ctx,
		dec: newSafeXMLDecoder(data),
	}
}

func (r *xmlReader) nextToken() (xml.Token, error) {
	r.tokens++
	if r.tokens&63 == 0 {
		if err := r.ctx.Err(); err != nil {
			return nil, err
		}
	}
	tok, err := r.dec.Token()
	if err != nil {
		return nil, err
	}
	switch tok.(type) {
	case xml.StartElement:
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
	}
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
		case xml.Comment, xml.ProcInst, xml.Directive:
			// Permitted in XML prolog.
		default:
			return xml.StartElement{}, &UpstreamError{Message: fmt.Sprintf("malformed %s XML from Senado de España", kind)}
		}
	}
}

func (r *xmlReader) verifyTrailingEOF(kind string) error {
	for {
		tok, err := r.nextToken()
		if errors.Is(err, io.EOF) {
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
			// Permitted in XML Misc after root element.
		default:
			return &UpstreamError{Message: fmt.Sprintf("malformed %s XML: unexpected content after root element", kind)}
		}
	}
}

func (r *xmlReader) skipElement(kind string) error {
	targetDepth := r.depth - 1
	for r.depth > targetDepth {
		if _, err := r.nextToken(); err != nil {
			return wrapXMLReadErr(err, kind)
		}
	}
	return nil
}

func (r *xmlReader) readElementText(kind string) (string, error) {
	targetDepth := r.depth - 1
	var sb strings.Builder
	for r.depth > targetDepth {
		tok, err := r.nextToken()
		if err != nil {
			return "", wrapXMLReadErr(err, kind)
		}
		if cd, ok := tok.(xml.CharData); ok {
			sb.Write(cd)
		}
	}
	return sb.String(), nil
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

func cleanSingleLine(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	return strings.Join(strings.Fields(s), " ")
}

func cleanMultiline(raw string) string {
	s := strings.ReplaceAll(raw, "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	lines := strings.Split(s, "\n")
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		t := strings.TrimSpace(line)
		if t != "" {
			out = append(out, t)
		}
	}
	return strings.Join(out, "\n")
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

func parseOptionalNonNegInt(raw, field string) (*int, string) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, ""
	}
	// Senado XML integers are plain base-10 digits (sometimes zero-padded like "01" for session numbers).
	allDigits := true
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			allDigits = false
			break
		}
	}
	if !allDigits || len(s) > 10 {
		return nil, fmt.Sprintf("omitted unparseable integer in <%s>", field)
	}
	v, err := strconv.Atoi(s)
	if err != nil || v < 0 {
		return nil, fmt.Sprintf("omitted out-of-range integer in <%s>", field)
	}
	return &v, ""
}

// normalizeSpanishDate converts DD/MM/YYYY (or DD-MM-YYYY) to ISO YYYY-MM-DD,
// passes through valid YYYY-MM-DD, and returns (cleaned, false) if unrecognized.
func normalizeSpanishDate(raw string) (string, bool) {
	s := cleanSingleLine(raw)
	if s == "" {
		return "", true
	}
	if len(s) == 10 && s[4] == '-' && s[7] == '-' {
		if t, err := time.Parse("2006-01-02", s); err == nil && t.Format("2006-01-02") == s {
			return s, true
		}
		return s, false
	}
	if len(s) == 10 && s[2] == '/' && s[5] == '/' {
		if t, err := time.Parse("02/01/2006", s); err == nil && t.Format("02/01/2006") == s {
			return t.Format("2006-01-02"), true
		}
		return s, false
	}
	if len(s) == 10 && s[2] == '-' && s[5] == '-' {
		if t, err := time.Parse("02-01-2006", s); err == nil && t.Format("02-01-2006") == s {
			return t.Format("2006-01-02"), true
		}
		return s, false
	}
	// Handle DD/MM/YYYY HH:MM:SS timestamps (common in fecha_informe attributes)
	if len(s) >= 10 && s[2] == '/' && s[5] == '/' {
		datePart := s[:10]
		if t, err := time.Parse("02/01/2006", datePart); err == nil && t.Format("02/01/2006") == datePart {
			if len(s) == 10 {
				return t.Format("2006-01-02"), true
			}
			return t.Format("2006-01-02") + s[10:], true
		}
	}
	return s, false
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

// normalizePartyURL accepts valid http(s) URLs or clean scheme-less party domains like "www.pp.es".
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
	// Reject any other explicit scheme (javascript:, data:, file:, etc.)
	if strings.Contains(s, ":") {
		return "", false
	}
	if strings.Contains(s, ".") && !strings.HasPrefix(s, "/") && !strings.HasPrefix(s, ".") {
		return s, true
	}
	return "", false
}

// --- 1. tipoFich=4: Parliamentary Groups & Parties (<GruposYpartidos>) ---

type parsedGroups struct {
	Groups   []ParliamentaryGroup
	Warnings []string
}

// ParseGroupsXML parses tipoFich=4 (<GruposYpartidos>) in a single streaming pass through EOF.
func ParseGroupsXML(ctx context.Context, data []byte) (parsedGroups, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return parsedGroups{}, &UpstreamError{Message: "empty groups XML response from Senado de España"}
	}
	r := newXMLReader(ctx, data)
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
	)

	rootDepth := r.depth
	for r.depth >= rootDepth {
		tok, err := r.nextToken()
		if err != nil {
			return parsedGroups{}, wrapXMLReadErr(err, "groups")
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space == "" && se.Name.Local == "Grupo" {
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
		} else {
			if err := r.skipElement("groups"); err != nil {
				return parsedGroups{}, err
			}
		}
	}
	if err := r.verifyTrailingEOF("groups"); err != nil {
		return parsedGroups{}, err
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
	var grp ParliamentaryGroup
	grpDepth := r.depth
	for r.depth >= grpDepth {
		tok, err := r.nextToken()
		if err != nil {
			return ParliamentaryGroup{}, false, wrapXMLReadErr(err, "groups")
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		switch {
		case se.Name.Space == "" && se.Name.Local == "datosCabecera":
			cabDepth := r.depth
			for r.depth >= cabDepth {
				ctok, err := r.nextToken()
				if err != nil {
					return ParliamentaryGroup{}, false, wrapXMLReadErr(err, "groups")
				}
				cse, ok := ctok.(xml.StartElement)
				if !ok {
					continue
				}
				if cse.Name.Space != "" {
					if err := r.skipElement("groups"); err != nil {
						return ParliamentaryGroup{}, false, err
					}
					continue
				}
				txt, err := r.readElementText("groups")
				if err != nil {
					return ParliamentaryGroup{}, false, err
				}
				switch cse.Name.Local {
				case "codigo":
					if grp.Code == "" {
						grp.Code = cleanSingleLine(txt)
					}
				case "nombre":
					if grp.Name == "" {
						grp.Name = cleanSingleLine(txt)
					}
				case "siglas":
					if grp.Acronym == "" {
						grp.Acronym = cleanSingleLine(txt)
					}
				case "notasWeb":
					if grp.WebNotes == "" {
						grp.WebNotes = cleanMultiline(txt)
					}
				case "fechaConstitucion":
					if grp.ConstitutionDate == "" {
						norm, ok := normalizeSpanishDate(txt)
						grp.ConstitutionDate = norm
						if !ok {
							warns.add("preserved unparsed date in <fechaConstitucion>")
						}
					}
				case "fechaBaja":
					if grp.DissolutionDate == "" {
						norm, ok := normalizeSpanishDate(txt)
						grp.DissolutionDate = norm
						if !ok {
							warns.add("preserved unparsed date in <fechaBaja>")
						}
					}
				case "total":
					if grp.TotalSenators == nil {
						v, w := parseOptionalNonNegInt(txt, "total")
						grp.TotalSenators = v
						warns.add(w)
					}
				case "totalElectos":
					if grp.ElectedSenators == nil {
						v, w := parseOptionalNonNegInt(txt, "totalElectos")
						grp.ElectedSenators = v
						warns.add(w)
					}
				case "totalDesignados":
					if grp.AppointedSenators == nil {
						v, w := parseOptionalNonNegInt(txt, "totalDesignados")
						grp.AppointedSenators = v
						warns.add(w)
					}
				}
			}
		case se.Name.Space == "" && se.Name.Local == "listaPartidosPoliticos":
			listDepth := r.depth
			for r.depth >= listDepth {
				ptok, err := r.nextToken()
				if err != nil {
					return ParliamentaryGroup{}, false, wrapXMLReadErr(err, "groups")
				}
				pse, ok := ptok.(xml.StartElement)
				if !ok {
					continue
				}
				if pse.Name.Space == "" && pse.Name.Local == "partido" {
					if len(grp.Parties) >= maxSubItems {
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
	if grp.Code == "" && grp.Name == "" && grp.Acronym == "" {
		return ParliamentaryGroup{}, true, nil
	}
	return grp, false, nil
}

func parsePartyElement(r *xmlReader, warns *warningCollector) (PoliticalParty, bool, error) {
	var p PoliticalParty
	pDepth := r.depth
	for r.depth >= pDepth {
		tok, err := r.nextToken()
		if err != nil {
			return PoliticalParty{}, false, wrapXMLReadErr(err, "groups")
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("groups"); err != nil {
				return PoliticalParty{}, false, err
			}
			continue
		}
		txt, err := r.readElementText("groups")
		if err != nil {
			return PoliticalParty{}, false, err
		}
		switch se.Name.Local {
		case "partidoCod":
			if p.Code == "" {
				p.Code = cleanSingleLine(txt)
			}
		case "partidoSiglas":
			if p.Acronym == "" {
				p.Acronym = cleanSingleLine(txt)
			}
		case "partidoNombre":
			if p.Name == "" {
				p.Name = cleanSingleLine(txt)
			}
		case "partidoUrl":
			if p.URL == "" && strings.TrimSpace(txt) != "" {
				if u, ok := normalizePartyURL(txt); ok {
					p.URL = u
				} else {
					warns.add("omitted invalid or unsafe URL in <partidoUrl>")
				}
			}
		case "partidoTotal":
			if p.TotalSenators == nil {
				v, w := parseOptionalNonNegInt(txt, "partidoTotal")
				p.TotalSenators = v
				warns.add(w)
			}
		case "partidoTotalElectos":
			if p.ElectedSenators == nil {
				v, w := parseOptionalNonNegInt(txt, "partidoTotalElectos")
				p.ElectedSenators = v
				warns.add(w)
			}
		case "partidoTotalDesignados":
			if p.AppointedSenators == nil {
				v, w := parseOptionalNonNegInt(txt, "partidoTotalDesignados")
				p.AppointedSenators = v
				warns.add(w)
			}
		}
	}
	if p.Code == "" && p.Name == "" && p.Acronym == "" {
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
	if len(bytes.TrimSpace(data)) == 0 {
		return parsedOrganigrama{}, &UpstreamError{Message: "empty organigrama XML response from Senado de España"}
	}
	r := newXMLReader(ctx, data)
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
	)

	rootDepth := r.depth
	for r.depth >= rootDepth {
		tok, err := r.nextToken()
		if err != nil {
			return parsedOrganigrama{}, wrapXMLReadErr(err, "organigrama")
		}
		se, ok := tok.(xml.StartElement)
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
			if err := r.skipElement("organigrama"); err != nil {
				return parsedOrganigrama{}, err
			}
		}
	}
	if err := r.verifyTrailingEOF("organigrama"); err != nil {
		return parsedOrganigrama{}, err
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
	var u OrganigramaUnit
	depDepth := r.depth
	for r.depth >= depDepth {
		tok, err := r.nextToken()
		if err != nil {
			return OrganigramaUnit{}, false, wrapXMLReadErr(err, "organigrama")
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("organigrama"); err != nil {
				return OrganigramaUnit{}, false, err
			}
			continue
		}
		txt, err := r.readElementText("organigrama")
		if err != nil {
			return OrganigramaUnit{}, false, err
		}
		switch se.Name.Local {
		case "nivel":
			if u.Level == nil {
				v, w := parseOptionalNonNegInt(txt, "nivel")
				u.Level = v
				warns.add(w)
			}
		case "nombreOficial":
			if u.OfficialName == "" {
				u.OfficialName = cleanSingleLine(txt)
			}
		case "nombre":
			if u.Name == "" {
				u.Name = cleanSingleLine(txt)
			}
		case "codigo":
			if u.Code == "" {
				u.Code = cleanSingleLine(txt)
			}
		case "codigoPadre":
			if u.ParentCode == "" {
				u.ParentCode = cleanSingleLine(txt)
			}
		case "tipoDependencia":
			if u.UnitType == "" {
				u.UnitType = cleanSingleLine(txt)
			}
		case "jefe":
			if u.Head == "" {
				u.Head = cleanSingleLine(txt)
			}
		case "dirCorreo":
			if u.Email == "" {
				u.Email = cleanSingleLine(txt)
			}
		case "numTelefono":
			if u.Phone == "" {
				u.Phone = cleanSingleLine(txt)
			}
		}
	}
	if u.Code == "" && u.Name == "" && u.OfficialName == "" {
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
	if len(bytes.TrimSpace(data)) == 0 {
		return parsedCommittees{}, &UpstreamError{Message: "empty committees XML response from Senado de España"}
	}
	r := newXMLReader(ctx, data)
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
	)

	rootDepth := r.depth
	for r.depth >= rootDepth {
		tok, err := r.nextToken()
		if err != nil {
			return parsedCommittees{}, wrapXMLReadErr(err, "committees")
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		switch {
		case se.Name.Space == "" && se.Name.Local == "legislatura":
			txt, err := r.readElementText("committees")
			if err != nil {
				return parsedCommittees{}, err
			}
			if out.LegislatureXML == "" {
				out.LegislatureXML = cleanSingleLine(txt)
			}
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
			if err := r.skipElement("committees"); err != nil {
				return parsedCommittees{}, err
			}
		}
	}
	if err := r.verifyTrailingEOF("committees"); err != nil {
		return parsedCommittees{}, err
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
	var c Committee
	cDepth := r.depth
	for r.depth >= cDepth {
		tok, err := r.nextToken()
		if err != nil {
			return Committee{}, false, wrapXMLReadErr(err, "committees")
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("committees"); err != nil {
				return Committee{}, false, err
			}
			continue
		}
		txt, err := r.readElementText("committees")
		if err != nil {
			return Committee{}, false, err
		}
		switch se.Name.Local {
		case "codigo":
			if c.Code == "" {
				c.Code = cleanSingleLine(txt)
			}
		case "nombre":
			if c.Name == "" {
				c.Name = cleanSingleLine(txt)
			}
		case "nombreBreve":
			if c.ShortName == "" {
				c.ShortName = cleanSingleLine(txt)
			}
		case "codigoPadre":
			if c.ParentCode == "" {
				c.ParentCode = cleanSingleLine(txt)
			}
		case "claseCod", "claseCodigo":
			if c.ClassCode == "" {
				c.ClassCode = cleanSingleLine(txt)
			}
		case "clase", "claseComision", "claseLiteral", "claseNombre":
			if c.Class == "" {
				c.Class = cleanSingleLine(txt)
			}
		default:
			if strings.HasPrefix(se.Name.Local, "clase") && c.Class == "" {
				c.Class = cleanSingleLine(txt)
			}
		}
	}
	if c.Code == "" && c.Name == "" && c.ShortName == "" {
		return Committee{}, true, nil
	}
	return c, false, nil
}

// --- 4. tipoFich=9: Legislative Initiatives (<listaIniciativasLegislativas>) ---

type parsedInitiatives struct {
	Initiatives []Initiative
	Warnings    []string
}

// ParseInitiativesXML parses tipoFich=9 (<listaIniciativasLegislativas>) in a single streaming pass through EOF.
func ParseInitiativesXML(ctx context.Context, data []byte) (parsedInitiatives, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return parsedInitiatives{}, &UpstreamError{Message: "empty initiatives XML response from Senado de España"}
	}
	r := newXMLReader(ctx, data)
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
	)

	rootDepth := r.depth
	for r.depth >= rootDepth {
		tok, err := r.nextToken()
		if err != nil {
			return parsedInitiatives{}, wrapXMLReadErr(err, "initiatives")
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space == "" && se.Name.Local == "iniciativa" {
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
		} else {
			if err := r.skipElement("initiatives"); err != nil {
				return parsedInitiatives{}, err
			}
		}
	}
	if err := r.verifyTrailingEOF("initiatives"); err != nil {
		return parsedInitiatives{}, err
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
	var item Initiative
	voteSeen := make(map[string]struct{})
	initDepth := r.depth
	for r.depth >= initDepth {
		tok, err := r.nextToken()
		if err != nil {
			return Initiative{}, false, wrapXMLReadErr(err, "initiatives")
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("initiatives"); err != nil {
				return Initiative{}, false, err
			}
			continue
		}
		switch se.Name.Local {
		case "tipoExpediente":
			txt, err := r.readElementText("initiatives")
			if err != nil {
				return Initiative{}, false, err
			}
			if item.ExpedientType == "" {
				item.ExpedientType = cleanSingleLine(txt)
			}
		case "numeroExpediente":
			txt, err := r.readElementText("initiatives")
			if err != nil {
				return Initiative{}, false, err
			}
			if item.ExpedientNumber == "" {
				item.ExpedientNumber = cleanSingleLine(txt)
			}
		case "titulo":
			txt, err := r.readElementText("initiatives")
			if err != nil {
				return Initiative{}, false, err
			}
			if item.Title == "" {
				item.Title = cleanSingleLine(txt)
			}
		case "urlPagina":
			txt, err := r.readElementText("initiatives")
			if err != nil {
				return Initiative{}, false, err
			}
			if item.PageURL == "" && strings.TrimSpace(txt) != "" {
				if u, ok := normalizeSenadoURL(txt); ok {
					item.PageURL = u
				} else {
					warns.add("omitted invalid or unsafe URL in <urlPagina>")
				}
			}
		case "fichero":
			if len(item.Files) >= maxSubItems {
				return Initiative{}, false, &UpstreamError{Message: fmt.Sprintf("initiative file list exceeded %d-item safety limit", maxSubItems)}
			}
			f, err := parseInitiativeFile(r, warns)
			if err != nil {
				return Initiative{}, false, err
			}
			if f.URL != "" || f.Format != "" || f.Description != "" {
				item.Files = append(item.Files, f)
			}
		case "listaEnmiendas":
			amends, err := parseInitiativeAmendments(r, warns)
			if err != nil {
				return Initiative{}, false, err
			}
			for _, a := range amends {
				if len(item.Amendments) >= maxSubItems {
					return Initiative{}, false, &UpstreamError{Message: fmt.Sprintf("initiative amendment list exceeded %d-item safety limit", maxSubItems)}
				}
				item.Amendments = append(item.Amendments, a)
			}
		case "votaciones":
			urls, err := parseInitiativeVoteURLs(r, warns)
			if err != nil {
				return Initiative{}, false, err
			}
			for _, u := range urls {
				if _, exists := voteSeen[u]; exists {
					continue
				}
				if len(item.VoteFileURLs) >= maxSubItems {
					return Initiative{}, false, &UpstreamError{Message: fmt.Sprintf("initiative vote file list exceeded %d-item safety limit", maxSubItems)}
				}
				voteSeen[u] = struct{}{}
				item.VoteFileURLs = append(item.VoteFileURLs, u)
			}
		default:
			if err := r.skipElement("initiatives"); err != nil {
				return Initiative{}, false, err
			}
		}
	}
	if item.ExpedientType == "" && item.ExpedientNumber == "" && item.Title == "" {
		return Initiative{}, true, nil
	}
	return item, false, nil
}

func parseInitiativeFile(r *xmlReader, warns *warningCollector) (InitiativeFile, error) {
	var f InitiativeFile
	fDepth := r.depth
	for r.depth >= fDepth {
		tok, err := r.nextToken()
		if err != nil {
			return InitiativeFile{}, wrapXMLReadErr(err, "initiatives")
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("initiatives"); err != nil {
				return InitiativeFile{}, err
			}
			continue
		}
		txt, err := r.readElementText("initiatives")
		if err != nil {
			return InitiativeFile{}, err
		}
		switch se.Name.Local {
		case "fichUrl":
			if f.URL == "" && strings.TrimSpace(txt) != "" {
				if u, ok := normalizeSenadoURL(txt); ok {
					f.URL = u
				} else {
					warns.add("omitted invalid or unsafe URL in <fichUrl>")
				}
			}
		case "fichFormato":
			if f.Format == "" {
				f.Format = cleanSingleLine(txt)
			}
		case "fichDescripcion", "fichTitulo":
			if f.Description == "" {
				f.Description = cleanSingleLine(txt)
			}
		case "fichTamano":
			if f.Size == "" {
				f.Size = cleanSingleLine(txt)
			}
		}
	}
	return f, nil
}

func parseInitiativeAmendments(r *xmlReader, warns *warningCollector) ([]InitiativeAmendment, error) {
	var (
		out     []InitiativeAmendment
		current InitiativeAmendment
	)
	flushCurrent := func() {
		if current.Title != "" || current.URL != "" {
			out = append(out, current)
			current = InitiativeAmendment{}
		}
	}
	listDepth := r.depth
	for r.depth >= listDepth {
		tok, err := r.nextToken()
		if err != nil {
			return nil, wrapXMLReadErr(err, "initiatives")
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("initiatives"); err != nil {
				return nil, err
			}
			continue
		}
		switch se.Name.Local {
		case "tituloListaEnm":
			txt, err := r.readElementText("initiatives")
			if err != nil {
				return nil, err
			}
			if current.Title != "" {
				flushCurrent()
			}
			current.Title = cleanSingleLine(txt)
		case "urlListaEnm":
			txt, err := r.readElementText("initiatives")
			if err != nil {
				return nil, err
			}
			if current.URL != "" {
				flushCurrent()
			}
			if strings.TrimSpace(txt) != "" {
				if u, ok := normalizeSenadoURL(txt); ok {
					current.URL = u
				} else {
					warns.add("omitted invalid or unsafe URL in <urlListaEnm>")
				}
			}
		default:
			// Support nested wrapper items (e.g. <enmienda> containing <tituloListaEnm>/<urlListaEnm>).
			sub, err := parseInitiativeAmendments(r, warns)
			if err != nil {
				return nil, err
			}
			out = append(out, sub...)
		}
	}
	flushCurrent()
	return out, nil
}

func parseInitiativeVoteURLs(r *xmlReader, warns *warningCollector) ([]string, error) {
	var out []string
	vDepth := r.depth
	for r.depth >= vDepth {
		tok, err := r.nextToken()
		if err != nil {
			return nil, wrapXMLReadErr(err, "initiatives")
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("initiatives"); err != nil {
				return nil, err
			}
			continue
		}
		switch se.Name.Local {
		case "fichUrlVotaciones":
			txt, err := r.readElementText("initiatives")
			if err != nil {
				return nil, err
			}
			if strings.TrimSpace(txt) != "" {
				if u, ok := normalizeSenadoURL(txt); ok {
					out = append(out, u)
				} else {
					warns.add("omitted invalid or unsafe URL in <fichUrlVotaciones>")
				}
			}
		case "fichGenVotaciones":
			sub, err := parseInitiativeVoteURLs(r, warns)
			if err != nil {
				return nil, err
			}
			out = append(out, sub...)
		default:
			if err := r.skipElement("initiatives"); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// --- 5. tipoFich=10: Historical Senators since 1977 (<senadores1977>) ---

type parsedSenators struct {
	Senators []Senator
	Warnings []string
}

// ParseSenatorsXML parses tipoFich=10 (<senadores1977>) in a single streaming pass through EOF.
// Preserves all fields verbatim including upstream records where grupoCod/grupoSiglas are shifted.
func ParseSenatorsXML(ctx context.Context, data []byte) (parsedSenators, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return parsedSenators{}, &UpstreamError{Message: "empty senators XML response from Senado de España"}
	}
	r := newXMLReader(ctx, data)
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
	)

	rootDepth := r.depth
	for r.depth >= rootDepth {
		tok, err := r.nextToken()
		if err != nil {
			return parsedSenators{}, wrapXMLReadErr(err, "senators")
		}
		se, ok := tok.(xml.StartElement)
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
			if err := r.skipElement("senators"); err != nil {
				return parsedSenators{}, err
			}
		}
	}
	if err := r.verifyTrailingEOF("senators"); err != nil {
		return parsedSenators{}, err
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

func parseSenadorElement(r *xmlReader) (Senator, bool, error) {
	var s Senator
	sDepth := r.depth
	for r.depth >= sDepth {
		tok, err := r.nextToken()
		if err != nil {
			return Senator{}, false, wrapXMLReadErr(err, "senators")
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("senators"); err != nil {
				return Senator{}, false, err
			}
			continue
		}
		txt, err := r.readElementText("senators")
		if err != nil {
			return Senator{}, false, err
		}
		switch se.Name.Local {
		case "nombre":
			if s.FirstName == "" {
				s.FirstName = cleanSingleLine(txt)
			}
		case "apellidos":
			if s.LastName == "" {
				s.LastName = cleanSingleLine(txt)
			}
		case "legislatura":
			if s.Legislature == "" {
				s.Legislature = cleanSingleLine(txt)
			}
		case "ultCredencial":
			if s.LastCredential == "" {
				s.LastCredential = cleanSingleLine(txt)
			}
		case "procedTipo":
			if s.OriginType == "" {
				s.OriginType = cleanSingleLine(txt)
			}
		case "procedLiteral":
			if s.OriginLabel == "" {
				s.OriginLabel = cleanSingleLine(txt)
			}
		case "procedLugar":
			if s.OriginPlace == "" {
				s.OriginPlace = cleanSingleLine(txt)
			}
		case "grupoCod":
			// Preserve verbatim even when non-numeric (known upstream column-shift quirk).
			if s.GroupCode == "" {
				s.GroupCode = cleanSingleLine(txt)
			}
		case "grupoSiglas":
			if s.GroupAcronym == "" {
				s.GroupAcronym = cleanSingleLine(txt)
			}
		case "grupoNombre":
			if s.GroupName == "" {
				s.GroupName = cleanSingleLine(txt)
			}
		case "partido", "partidoNombre", "partidoSiglas":
			if s.Party == "" {
				s.Party = cleanSingleLine(txt)
			}
		}
	}
	s.FullName = buildFullName(s.FirstName, s.LastName)
	if s.FullName == "" && s.Legislature == "" && s.GroupName == "" {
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
	if len(bytes.TrimSpace(data)) == 0 {
		return parsedSessions{}, &UpstreamError{Message: "empty sessions XML response from Senado de España"}
	}
	r := newXMLReader(ctx, data)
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
	)

	rootDepth := r.depth
	for r.depth >= rootDepth {
		tok, err := r.nextToken()
		if err != nil {
			return parsedSessions{}, wrapXMLReadErr(err, "sessions")
		}
		se, ok := tok.(xml.StartElement)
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
			if err := r.skipElement("sessions"); err != nil {
				return parsedSessions{}, err
			}
		}
	}
	if err := r.verifyTrailingEOF("sessions"); err != nil {
		return parsedSessions{}, err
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
	var s PlenarySession
	sDepth := r.depth
	for r.depth >= sDepth {
		tok, err := r.nextToken()
		if err != nil {
			return PlenarySession{}, false, wrapXMLReadErr(err, "sessions")
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("sessions"); err != nil {
				return PlenarySession{}, false, err
			}
			continue
		}
		txt, err := r.readElementText("sessions")
		if err != nil {
			return PlenarySession{}, false, err
		}
		switch se.Name.Local {
		case "sesionLegislatura":
			if s.Legislature == "" {
				s.Legislature = cleanSingleLine(txt)
			}
		case "sesionNumero":
			if s.SessionNumber == nil {
				v, w := parseOptionalNonNegInt(txt, "sesionNumero")
				s.SessionNumber = v
				warns.add(w)
			}
		case "sesionFechaInicio":
			if s.StartDate == "" {
				norm, ok := normalizeSpanishDate(txt)
				s.StartDate = norm
				if !ok {
					warns.add("preserved unparsed date in <sesionFechaInicio>")
				}
			}
		case "sesionHoraInicio":
			if s.StartTime == "" {
				s.StartTime = cleanSingleLine(txt)
			}
		case "sesionTitulo":
			if s.Title == "" {
				s.Title = cleanSingleLine(txt)
			}
		case "urlPagina":
			if s.PageURL == "" && strings.TrimSpace(txt) != "" {
				if u, ok := normalizeSenadoURL(txt); ok {
					s.PageURL = u
				} else {
					warns.add("omitted invalid or unsafe URL in <urlPagina>")
				}
			}
		case "urlPaginaVotaciones":
			if s.VotesPageURL == "" && strings.TrimSpace(txt) != "" {
				if u, ok := normalizeSenadoURL(txt); ok {
					s.VotesPageURL = u
				} else {
					warns.add("omitted invalid or unsafe URL in <urlPaginaVotaciones>")
				}
			}
		case "fichUrlVotaciones":
			if s.VotesFileURL == "" && strings.TrimSpace(txt) != "" {
				if u, ok := normalizeSenadoURL(txt); ok {
					s.VotesFileURL = u
				} else {
					warns.add("omitted invalid or unsafe URL in <fichUrlVotaciones>")
				}
			}
		case "fichUrlDetalleSesion":
			if s.DetailFileURL == "" && strings.TrimSpace(txt) != "" {
				if u, ok := normalizeSenadoURL(txt); ok {
					s.DetailFileURL = u
				} else {
					warns.add("omitted invalid or unsafe URL in <fichUrlDetalleSesion>")
				}
			}
		}
	}
	if s.Title == "" && s.SessionNumber == nil && s.StartDate == "" {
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
	if len(bytes.TrimSpace(data)) == 0 {
		return parsedAgenda{}, &UpstreamError{Message: "empty agenda XML response from Senado de España"}
	}
	r := newXMLReader(ctx, data)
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
	)

	if attr, ok := getAttr(root.Attr, "fecha_informe"); ok {
		norm, valid := normalizeSpanishDate(attr)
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
		se, ok := tok.(xml.StartElement)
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
			if err := r.skipElement("agenda"); err != nil {
				return parsedAgenda{}, err
			}
		}
	}
	if err := r.verifyTrailingEOF("agenda"); err != nil {
		return parsedAgenda{}, err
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
	var e AgendaEntry
	eDepth := r.depth
	for r.depth >= eDepth {
		tok, err := r.nextToken()
		if err != nil {
			return AgendaEntry{}, false, wrapXMLReadErr(err, "agenda")
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("agenda"); err != nil {
				return AgendaEntry{}, false, err
			}
			continue
		}
		txt, err := r.readElementText("agenda")
		if err != nil {
			return AgendaEntry{}, false, err
		}
		switch se.Name.Local {
		case "apellidos":
			if e.LastName == "" {
				e.LastName = cleanSingleLine(txt)
			}
		case "nombre":
			if e.FirstName == "" {
				e.FirstName = cleanSingleLine(txt)
			}
		case "actividad":
			if e.Activity == "" {
				e.Activity = cleanSingleLine(txt)
			}
		case "fecha_pub":
			if e.Date == "" {
				norm, ok := normalizeSpanishDate(txt)
				e.Date = norm
				if !ok {
					warns.add("preserved unparsed date in <fecha_pub>")
				}
			}
		case "horaini":
			if e.StartTime == "" {
				e.StartTime = cleanSingleLine(txt)
			}
		case "horafin":
			if e.EndTime == "" {
				e.EndTime = cleanSingleLine(txt)
			}
		case "lugar":
			if e.Location == "" {
				e.Location = cleanSingleLine(txt)
			}
		}
	}
	e.FullName = buildFullName(e.FirstName, e.LastName)
	if e.FullName == "" && e.Activity == "" && e.Date == "" {
		return AgendaEntry{}, true, nil
	}
	return e, false, nil
}

// --- 8. tipoFich=20: Current Hemiciclo (<hemiciclo>/<escaños>/<escaño>) ---

type parsedHemiciclo struct {
	Legislature string
	ReportDate  string
	Seats       []HemicicloSeat
	Warnings    []string
}

// ParseHemicicloXML parses tipoFich=20 (<hemiciclo>/<escaños>/<escaño>) in a single streaming pass through EOF.
func ParseHemicicloXML(ctx context.Context, data []byte) (parsedHemiciclo, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return parsedHemiciclo{}, &UpstreamError{Message: "empty hemiciclo XML response from Senado de España"}
	}
	r := newXMLReader(ctx, data)
	root, err := r.readRootStart("hemiciclo")
	if err != nil {
		return parsedHemiciclo{}, err
	}
	if root.Name.Space != "" || root.Name.Local != "hemiciclo" {
		return parsedHemiciclo{}, &UpstreamError{Message: "unexpected root XML element in hemiciclo response (expected <hemiciclo>)"}
	}

	var (
		out          parsedHemiciclo
		warns        warningCollector
		wrapperCount int
		totalSeen    int
		skippedEmpty int
	)

	if attr, ok := getAttr(root.Attr, "legislatura"); ok {
		out.Legislature = cleanSingleLine(attr)
	}
	if attr, ok := getAttr(root.Attr, "fecha_informe"); ok {
		norm, valid := normalizeSpanishDate(attr)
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
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space == "" && se.Name.Local == "escaños" {
			wrapperCount++
			if wrapperCount > 1 {
				return parsedHemiciclo{}, &UpstreamError{Message: "malformed hemiciclo XML: multiple <escaños> wrapper elements"}
			}
			wrapDepth := r.depth
			for r.depth >= wrapDepth {
				etok, err := r.nextToken()
				if err != nil {
					return parsedHemiciclo{}, wrapXMLReadErr(err, "hemiciclo")
				}
				ese, ok := etok.(xml.StartElement)
				if !ok {
					continue
				}
				if ese.Name.Space == "" && ese.Name.Local == "escaño" {
					totalSeen++
					if totalSeen > maxXMLRecords {
						return parsedHemiciclo{}, &UpstreamError{Message: fmt.Sprintf("hemiciclo XML exceeded %d-record safety limit", maxXMLRecords)}
					}
					seat, empty, err := parseEscanoElement(r, &warns)
					if err != nil {
						return parsedHemiciclo{}, err
					}
					if empty {
						skippedEmpty++
						continue
					}
					out.Seats = append(out.Seats, seat)
				} else {
					if err := r.skipElement("hemiciclo"); err != nil {
						return parsedHemiciclo{}, err
					}
				}
			}
		} else {
			if err := r.skipElement("hemiciclo"); err != nil {
				return parsedHemiciclo{}, err
			}
		}
	}
	if err := r.verifyTrailingEOF("hemiciclo"); err != nil {
		return parsedHemiciclo{}, err
	}
	if wrapperCount != 1 {
		return parsedHemiciclo{}, &UpstreamError{Message: "malformed hemiciclo XML: missing <escaños> element"}
	}
	if skippedEmpty > 0 {
		warns.add(fmt.Sprintf("skipped %d empty <escaño> element(s)", skippedEmpty))
	}
	if out.Seats == nil {
		out.Seats = []HemicicloSeat{}
	}
	out.Warnings = warns.slice()
	return out, nil
}

func parseEscanoElement(r *xmlReader, warns *warningCollector) (HemicicloSeat, bool, error) {
	var s HemicicloSeat
	sDepth := r.depth
	for r.depth >= sDepth {
		tok, err := r.nextToken()
		if err != nil {
			return HemicicloSeat{}, false, wrapXMLReadErr(err, "hemiciclo")
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != "" {
			if err := r.skipElement("hemiciclo"); err != nil {
				return HemicicloSeat{}, false, err
			}
			continue
		}
		txt, err := r.readElementText("hemiciclo")
		if err != nil {
			return HemicicloSeat{}, false, err
		}
		switch se.Name.Local {
		case "número":
			if s.SeatNumber == "" {
				s.SeatNumber = cleanSingleLine(txt)
			}
		case "nombre":
			if s.FirstName == "" {
				s.FirstName = cleanSingleLine(txt)
			}
		case "apellidos":
			if s.LastName == "" {
				s.LastName = cleanSingleLine(txt)
			}
		case "partido_político":
			if s.Party == "" {
				s.Party = cleanSingleLine(txt)
			}
		case "fecha_designación":
			if s.AppointmentDate == "" {
				norm, ok := normalizeSpanishDate(txt)
				s.AppointmentDate = norm
				if !ok {
					warns.add("preserved unparsed date in <fecha_designación>")
				}
			}
		case "sexo":
			if s.Gender == "" {
				s.Gender = cleanSingleLine(txt)
			}
		case "legislatura":
			if s.Legislature == "" {
				s.Legislature = cleanSingleLine(txt)
			}
		case "procedencia":
			if s.Origin == "" {
				s.Origin = cleanSingleLine(txt)
			}
		case "circunscripción":
			if s.Constituency == "" {
				s.Constituency = cleanSingleLine(txt)
			}
		case "comunidad_autónoma":
			if s.AutonomousCommunity == "" {
				s.AutonomousCommunity = cleanSingleLine(txt)
			}
		}
	}
	s.FullName = buildFullName(s.FirstName, s.LastName)
	if s.FullName == "" && s.SeatNumber == "" && s.Party == "" {
		return HemicicloSeat{}, true, nil
	}
	return s, false, nil
}

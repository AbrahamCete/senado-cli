package senado

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const sampleGroupsXML = `<?xml version="1.0" encoding="UTF-8" ?>
<GruposYpartidos>
  <Grupo>
    <datosCabecera>
      <codigo><![CDATA[801]]></codigo>
      <nombre><![CDATA[GRUPO PARLAMENTARIO POPULAR EN EL SENADO]]></nombre>
      <siglas><![CDATA[GPP]]></siglas>
      <notasWeb><![CDATA[Nota web]]></notasWeb>
      <fechaConstitucion><![CDATA[17/08/2023]]></fechaConstitucion>
      <fechaBaja><![CDATA[]]></fechaBaja>
      <total><![CDATA[144]]></total>
      <totalElectos><![CDATA[120]]></totalElectos>
      <totalDesignados><![CDATA[24]]></totalDesignados>
    </datosCabecera>
    <listaPartidosPoliticos>
      <partido>
        <partidoCod><![CDATA[PP]]></partidoCod>
        <partidoSiglas><![CDATA[PP]]></partidoSiglas>
        <partidoNombre><![CDATA[PARTIDO POPULAR]]></partidoNombre>
        <partidoUrl><![CDATA[www.pp.es]]></partidoUrl>
        <partidoTotal><![CDATA[144]]></partidoTotal>
        <partidoTotalElectos><![CDATA[120]]></partidoTotalElectos>
        <partidoTotalDesignados><![CDATA[24]]></partidoTotalDesignados>
      </partido>
    </listaPartidosPoliticos>
  </Grupo>
  <Grupo>
    <datosCabecera>
      <codigo><![CDATA[800]]></codigo>
      <nombre><![CDATA[GRUPO PARLAMENTARIO SOCIALISTA]]></nombre>
      <siglas><![CDATA[GPS]]></siglas>
      <fechaConstitucion><![CDATA[17/08/2023]]></fechaConstitucion>
      <total><![CDATA[badnum]]></total>
    </datosCabecera>
    <listaPartidosPoliticos>
      <partido>
        <partidoCod><![CDATA[PSOE]]></partidoCod>
        <partidoSiglas><![CDATA[PSOE]]></partidoSiglas>
        <partidoNombre><![CDATA[PARTIDO SOCIALISTA OBRERO ESPAÑOL]]></partidoNombre>
        <partidoUrl><![CDATA[javascript:alert(1)]]></partidoUrl>
      </partido>
    </listaPartidosPoliticos>
  </Grupo>
</GruposYpartidos>`

const sampleOrganigramaXML = `<?xml version="1.0" encoding="UTF-8"?>
<Organigrama>
  <dependencia>
    <nivel><![CDATA[1]]></nivel>
    <nombreOficial><![CDATA[Secretaría General del Senado]]></nombreOficial>
    <nombre><![CDATA[Secretaría General]]></nombre>
    <codigo><![CDATA[SG01]]></codigo>
    <codigoPadre><![CDATA[]]></codigoPadre>
    <tipoDependencia><![CDATA[Dirección]]></tipoDependencia>
    <jefe><![CDATA[Sara Sieira]]></jefe>
    <dirCorreo><![CDATA[sg@senado.es]]></dirCorreo>
    <numTelefono><![CDATA[915381000]]></numTelefono>
  </dependencia>
  <dependencia>
    <nivel><![CDATA[2]]></nivel>
    <nombreOficial><![CDATA[Dirección de Asistencia Técnico Parlamentaria]]></nombreOficial>
    <nombre><![CDATA[Asistencia Parlamentaria]]></nombre>
    <codigo><![CDATA[D02]]></codigo>
    <codigoPadre><![CDATA[SG01]]></codigoPadre>
    <tipoDependencia><![CDATA[Servicio]]></tipoDependencia>
  </dependencia>
</Organigrama>`

const sampleCommitteesXML = `<?xml version="1.0" encoding="UTF-8"?>
<listaComisiones>
  <legislatura><![CDATA[15]]></legislatura>
  <comision>
    <nombreBreve><![CDATA[Asuntos Exteriores]]></nombreBreve>
    <codigo><![CDATA[S011001]]></codigo>
    <nombre><![CDATA[Comisión de Asuntos Exteriores]]></nombre>
    <codigoPadre><![CDATA[]]></codigoPadre>
    <claseComision><![CDATA[Permanente Legislativa]]></claseComision>
  </comision>
  <comision>
    <nombreBreve><![CDATA[Justicia]]></nombreBreve>
    <codigo><![CDATA[S011002]]></codigo>
    <nombre><![CDATA[Comisión de Justicia]]></nombre>
    <clase><![CDATA[Permanente Legislativa]]></clase>
  </comision>
</listaComisiones>`

const sampleInitiativesXML = `<?xml version="1.0" encoding="UTF-8"?>
<listaIniciativasLegislativas>
  <iniciativa>
    <tipoExpediente><![CDATA[621]]></tipoExpediente>
    <numeroExpediente><![CDATA[000001]]></numeroExpediente>
    <titulo><![CDATA[Proyecto de Ley de Presupuestos Generales]]></titulo>
    <urlPagina><![CDATA[/web/actividadparlamentaria/iniciativas/detalleiniciativa/index.html?legis=15&id1=621&id2=000001]]></urlPagina>
    <fichero>
      <fichUrl><![CDATA[/web/ficopendataservlet?tipoFich=3&legis=15&id1=621&id2=000001]]></fichUrl>
      <fichFormato><![CDATA[XML]]></fichFormato>
    </fichero>
    <listaEnmiendas>
      <tituloListaEnm><![CDATA[Enmiendas al articulado]]></tituloListaEnm>
      <urlListaEnm><![CDATA[https://www.senado.es/enmiendas/1.pdf]]></urlListaEnm>
    </listaEnmiendas>
    <votaciones>
      <fichGenVotaciones>
        <fichUrlVotaciones><![CDATA[/web/votaciones/1.xml]]></fichUrlVotaciones>
      </fichGenVotaciones>
    </votaciones>
  </iniciativa>
</listaIniciativasLegislativas>`

const sampleSenatorsXML = `<?xml version="1.0" encoding="UTF-8"?>
<senadores1977>
  <senador>
    <nombre><![CDATA[María]]></nombre>
    <apellidos><![CDATA[García López]]></apellidos>
    <legislatura><![CDATA[15]]></legislatura>
    <ultCredencial><![CDATA[17/08/2023]]></ultCredencial>
    <procedTipo><![CDATA[D]]></procedTipo>
    <procedLiteral><![CDATA[Designado]]></procedLiteral>
    <procedLugar><![CDATA[Designado: Asamblea de Madrid]]></procedLugar>
    <grupoCod><![CDATA[Designado: Asamblea de Madrid]]></grupoCod>
    <grupoSiglas><![CDATA[800]]></grupoSiglas>
    <grupoNombre><![CDATA[GPS]]></grupoNombre>
  </senador>
  <senador>
    <nombre><![CDATA[Carlos]]></nombre>
    <apellidos><![CDATA[Pérez Ruiz]]></apellidos>
    <legislatura><![CDATA[XIV]]></legislatura>
    <procedLugar><![CDATA[Valencia]]></procedLugar>
    <grupoCod><![CDATA[801]]></grupoCod>
    <grupoSiglas><![CDATA[GPP]]></grupoSiglas>
    <grupoNombre><![CDATA[GRUPO PARLAMENTARIO POPULAR]]></grupoNombre>
  </senador>
</senadores1977>`

const sampleSessionsXML = `<?xml version="1.0" encoding="UTF-8"?>
<listaSesionesPlenarias>
  <sesionPlenaria>
    <sesionLegislatura><![CDATA[15]]></sesionLegislatura>
    <sesionNumero><![CDATA[1]]></sesionNumero>
    <sesionFechaInicio><![CDATA[17/08/2023]]></sesionFechaInicio>
    <sesionHoraInicio><![CDATA[10:00]]></sesionHoraInicio>
    <sesionTitulo><![CDATA[Sesión constitutiva del Senado]]></sesionTitulo>
    <urlPagina><![CDATA[/web/sesion/1]]></urlPagina>
    <urlPaginaVotaciones><![CDATA[/web/sesion/1/votaciones]]></urlPaginaVotaciones>
    <fichUrlVotaciones><![CDATA[/web/sesion/1/votaciones.xml]]></fichUrlVotaciones>
    <fichUrlDetalleSesion><![CDATA[/web/sesion/1/detalle.xml]]></fichUrlDetalleSesion>
  </sesionPlenaria>
  <sesionPlenaria>
    <sesionLegislatura><![CDATA[15]]></sesionLegislatura>
    <sesionNumero><![CDATA[2]]></sesionNumero>
    <sesionFechaInicio><![CDATA[12/03/2024]]></sesionFechaInicio>
    <sesionHoraInicio><![CDATA[16:00]]></sesionHoraInicio>
    <sesionTitulo><![CDATA[Sesión plenaria de control]]></sesionTitulo>
  </sesionPlenaria>
</listaSesionesPlenarias>`

const sampleAgendaXML = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<agendas fecha_informe="15/01/2025">
  <agenda>
    <apellidos>Sánchez Gómez</apellidos>
    <nombre>Laura</nombre>
    <actividad>Reunión de la Comisión de Sanidad</actividad>
    <fecha_pub>20/01/2025</fecha_pub>
    <horaini>10:30</horaini>
    <horafin>12:00</horafin>
    <lugar>Sala Clara Campoamor</lugar>
  </agenda>
  <agenda>
    <apellidos>Martín</apellidos>
    <nombre>Juan</nombre>
    <actividad>Comparecencia de presupuestos</actividad>
    <fecha_pub>05/02/2025</fecha_pub>
    <horaini>16:00</horaini>
    <horafin>18:00</horafin>
    <lugar>Hemiciclo</lugar>
  </agenda>
</agendas>`

const sampleHemicicloXML = `<?xml version="1.0" encoding="UTF-8"?>
<hemiciclo legislatura="15" fecha_informe="15/01/2025">
  <escaños>
    <escaño>
      <número></número>
      <nombre>Elena</nombre>
      <apellidos>Navarro Díaz</apellidos>
      <partido_político>PP</partido_político>
      <fecha_designación>17/08/2023</fecha_designación>
      <sexo>M</sexo>
      <legislatura>15</legislatura>
      <procedencia>Designado</procedencia>
      <circunscripción>Madrid</circunscripción>
      <comunidad_autónoma>Comunidad de Madrid</comunidad_autónoma>
    </escaño>
    <escaño>
      <número>115</número>
      <nombre>Luis</nombre>
      <apellidos>Ortega</apellidos>
      <partido_político>PSOE</partido_político>
      <fecha_designación>17/08/2023</fecha_designación>
      <sexo>H</sexo>
      <legislatura>15</legislatura>
      <procedencia>Electo</procedencia>
      <circunscripción>Sevilla</circunscripción>
      <comunidad_autónoma>Andalucía</comunidad_autónoma>
    </escaño>
  </escaños>
</hemiciclo>`

func TestValidateLoopbackBaseURL(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    string
		wantErr bool
	}{
		{name: "localhost http", raw: "http://localhost:8080/", want: "http://localhost:8080"},
		{name: "mixed case LOCALHOST canonicalized", raw: "HTTP://LOCALHOST:9090", want: "http://localhost:9090"},
		{name: "ipv4 loopback", raw: "http://127.0.0.1:1234", want: "http://127.0.0.1:1234"},
		{name: "ipv6 loopback", raw: "https://[::1]:8443", want: "https://[::1]:8443"},
		{name: "empty fails closed", raw: "", wantErr: true},
		{name: "whitespace fails closed", raw: "   ", wantErr: true},
		{name: "non-loopback rejected", raw: "https://www.senado.es", wantErr: true},
		{name: "unlisted loopback 127.0.0.2 rejected", raw: "http://127.0.0.2:8080", wantErr: true},
		{name: "credentials rejected", raw: "http://user:pass@localhost:8080", wantErr: true},
		{name: "query rejected", raw: "http://localhost:8080?foo=bar", wantErr: true},
		{name: "fragment rejected", raw: "http://localhost:8080#frag", wantErr: true},
		{name: "empty port rejected", raw: "http://localhost:", wantErr: true},
		{name: "unbracketed ipv6 rejected", raw: "http://::1", wantErr: true},
		{name: "control char rejected", raw: "http://localhost:8080/\x00", wantErr: true},
		{name: "invalid utf8 rejected", raw: "http://localhost/\xff", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ValidateLoopbackBaseURL(tt.raw)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error for %q, got %q", tt.raw, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", tt.raw, err)
			}
			if got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestValidationHelpers(t *testing.T) {
	if _, err := ValidateFilterText("\u0301", "query"); err == nil {
		t.Fatal("expected empty-folding combining mark filter to be rejected")
	}
	if _, err := ValidateFilterText("   ", "query"); err == nil {
		t.Fatal("expected blank filter to be rejected")
	}
	if _, err := ValidateFilterText("bad\x1btext", "query"); err == nil {
		t.Fatal("expected control char filter to be rejected")
	}
	if _, _, err := ValidateISODate("2024-02-30", "from"); err == nil {
		t.Fatal("expected invalid calendar date 2024-02-30 to be rejected")
	}
	if _, err := ValidateSessionsOptions(SessionsOptions{Legislature: 15, From: "2024-05-02", Until: "2024-05-01"}); err == nil {
		t.Fatal("expected from > until to be rejected")
	}
	if _, err := ValidateLegislature(21); err == nil {
		t.Fatal("expected legis=21 to be rejected")
	}
	if _, err := ParseStrictBase10Int("015"); err == nil {
		t.Fatal("expected leading zero 015 to be rejected")
	}
	if v, err := ParseExactJSONInt64([]byte("200.0")); err != nil || v != 200 {
		t.Fatalf("expected 200.0 -> 200, got %d err=%v", v, err)
	}
	if _, err := ParseExactJSONInt64([]byte("1e-5")); err == nil {
		t.Fatal("expected non-integer 1e-5 to be rejected")
	}
}

func TestParsersAllEightDatasets(t *testing.T) {
	ctx := context.Background()

	t.Run("tipoFich=4 groups and parties with honest warnings", func(t *testing.T) {
		res, err := ParseGroupsXML(ctx, []byte(sampleGroupsXML))
		if err != nil {
			t.Fatalf("ParseGroupsXML: %v", err)
		}
		if len(res.Groups) != 2 {
			t.Fatalf("expected 2 groups, got %d", len(res.Groups))
		}
		g0 := res.Groups[0]
		if g0.Acronym != "GPP" || g0.ConstitutionDate != "2023-08-17" || g0.TotalSenators == nil || *g0.TotalSenators != 144 {
			t.Fatalf("unexpected group 0: %+v", g0)
		}
		if len(g0.Parties) != 1 || g0.Parties[0].URL != "www.pp.es" {
			t.Fatalf("unexpected group 0 parties: %+v", g0.Parties)
		}
		// Unparseable total must be nil (never 0) and unsafe javascript: URL omitted with warnings.
		g1 := res.Groups[1]
		if g1.TotalSenators != nil {
			t.Fatalf("expected nil TotalSenators for badnum, got %d", *g1.TotalSenators)
		}
		if len(g1.Parties) != 1 || g1.Parties[0].URL != "" {
			t.Fatalf("expected unsafe party URL to be omitted, got %+v", g1.Parties)
		}
		if len(res.Warnings) < 2 {
			t.Fatalf("expected warnings for bad integer and unsafe URL, got %v", res.Warnings)
		}
	})

	t.Run("tipoFich=5 organigrama", func(t *testing.T) {
		res, err := ParseOrganigramaXML(ctx, []byte(sampleOrganigramaXML))
		if err != nil {
			t.Fatalf("ParseOrganigramaXML: %v", err)
		}
		if len(res.Units) != 2 || res.Units[0].Level == nil || *res.Units[0].Level != 1 || res.Units[0].Code != "SG01" {
			t.Fatalf("unexpected organigrama: %+v", res.Units)
		}
	})

	t.Run("tipoFich=7 committees", func(t *testing.T) {
		res, err := ParseCommitteesXML(ctx, []byte(sampleCommitteesXML))
		if err != nil {
			t.Fatalf("ParseCommitteesXML: %v", err)
		}
		if res.LegislatureXML != "15" || len(res.Committees) != 2 || res.Committees[0].Code != "S011001" {
			t.Fatalf("unexpected committees: %+v", res)
		}
	})

	t.Run("tipoFich=9 initiatives", func(t *testing.T) {
		res, err := ParseInitiativesXML(ctx, []byte(sampleInitiativesXML))
		if err != nil {
			t.Fatalf("ParseInitiativesXML: %v", err)
		}
		if len(res.Initiatives) != 1 {
			t.Fatalf("expected 1 initiative, got %d", len(res.Initiatives))
		}
		it := res.Initiatives[0]
		if it.ExpedientType != "621" || !strings.HasPrefix(it.PageURL, "https://www.senado.es/") {
			t.Fatalf("unexpected initiative: %+v", it)
		}
		if len(it.Files) != 1 || len(it.Amendments) != 1 || len(it.VoteFileURLs) != 1 {
			t.Fatalf("expected files/amendments/votes, got %+v", it)
		}
	})

	t.Run("tipoFich=10 historical senators preserves shifted columns", func(t *testing.T) {
		res, err := ParseSenatorsXML(ctx, []byte(sampleSenatorsXML))
		if err != nil {
			t.Fatalf("ParseSenatorsXML: %v", err)
		}
		if len(res.Senators) != 2 {
			t.Fatalf("expected 2 senators (non-numeric grupoCod must not be dropped), got %d", len(res.Senators))
		}
		if res.Senators[0].GroupCode != "Designado: Asamblea de Madrid" || res.Senators[0].GroupAcronym != "800" || res.Senators[0].GroupName != "GPS" {
			t.Fatalf("shifted columns were not preserved verbatim: %+v", res.Senators[0])
		}
	})

	t.Run("tipoFich=14 plenary sessions", func(t *testing.T) {
		res, err := ParseSessionsXML(ctx, []byte(sampleSessionsXML))
		if err != nil {
			t.Fatalf("ParseSessionsXML: %v", err)
		}
		if len(res.Sessions) != 2 || res.Sessions[0].SessionNumber == nil || *res.Sessions[0].SessionNumber != 1 || res.Sessions[0].StartDate != "2023-08-17" {
			t.Fatalf("unexpected sessions: %+v", res.Sessions)
		}
	})

	t.Run("tipoFich=19 agenda", func(t *testing.T) {
		res, err := ParseAgendaXML(ctx, []byte(sampleAgendaXML))
		if err != nil {
			t.Fatalf("ParseAgendaXML: %v", err)
		}
		if res.ReportDate != "2025-01-15" || len(res.Entries) != 2 || res.Entries[0].Date != "2025-01-20" {
			t.Fatalf("unexpected agenda: %+v", res)
		}
	})

	t.Run("tipoFich=20 hemiciclo accented XML tags and empty seat number", func(t *testing.T) {
		res, err := ParseHemicicloXML(ctx, []byte(sampleHemicicloXML))
		if err != nil {
			t.Fatalf("ParseHemicicloXML: %v", err)
		}
		if res.Legislature != "15" || res.ReportDate != "2025-01-15" || len(res.Seats) != 2 {
			t.Fatalf("unexpected hemiciclo: %+v", res)
		}
		if res.Seats[0].SeatNumber != "" || res.Seats[0].AutonomousCommunity != "Comunidad de Madrid" {
			t.Fatalf("expected empty seat number preserved as empty and community parsed, got %+v", res.Seats[0])
		}
		if res.Seats[1].SeatNumber != "115" || res.Seats[1].Party != "PSOE" {
			t.Fatalf("unexpected seat 1: %+v", res.Seats[1])
		}
	})
}

func TestXMLSecurityGuards(t *testing.T) {
	ctx := context.Background()

	t.Run("wrong root rejected", func(t *testing.T) {
		if _, err := ParseGroupsXML(ctx, []byte(`<?xml version="1.0"?><html/>`)); err == nil {
			t.Fatal("expected wrong root error")
		}
	})
	t.Run("trailing garbage after root rejected", func(t *testing.T) {
		if _, err := ParseGroupsXML(ctx, []byte(`<GruposYpartidos></GruposYpartidos>trailing`)); err == nil {
			t.Fatal("expected trailing data error")
		}
	})
	t.Run("nesting depth > 64 rejected", func(t *testing.T) {
		var sb strings.Builder
		sb.WriteString("<GruposYpartidos>")
		for i := 0; i < 70; i++ {
			sb.WriteString("<a>")
		}
		for i := 0; i < 70; i++ {
			sb.WriteString("</a>")
		}
		sb.WriteString("</GruposYpartidos>")
		if _, err := ParseGroupsXML(ctx, []byte(sb.String())); err == nil {
			t.Fatal("expected depth-64 rejection")
		}
	})
}

func newMockSenadoServer(t *testing.T, hits *atomic.Int32, checkUA *string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits != nil {
			hits.Add(1)
		}
		if checkUA != nil && *checkUA == "" {
			*checkUA = r.Header.Get("User-Agent")
		}
		if r.URL.Path != PathOpenData {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/xml; charset=UTF-8")
		switch r.URL.Query().Get("tipoFich") {
		case "4":
			_, _ = w.Write([]byte(sampleGroupsXML))
		case "5":
			_, _ = w.Write([]byte(sampleOrganigramaXML))
		case "7":
			_, _ = w.Write([]byte(sampleCommitteesXML))
		case "9":
			_, _ = w.Write([]byte(sampleInitiativesXML))
		case "10":
			_, _ = w.Write([]byte(sampleSenatorsXML))
		case "14":
			_, _ = w.Write([]byte(sampleSessionsXML))
		case "19":
			_, _ = w.Write([]byte(sampleAgendaXML))
		case "20":
			_, _ = w.Write([]byte(sampleHemicicloXML))
		default:
			http.NotFound(w, r)
		}
	}))
}

func TestClientAllEndpointsAndCachingAndFilters(t *testing.T) {
	var hits atomic.Int32
	var gotUA string
	srv := newMockSenadoServer(t, &hits, &gotUA)
	defer srv.Close()

	now := time.Date(2026, 12, 17, 20, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}

	c := NewClient(
		WithBaseURL(srv.URL),
		WithMinInterval(0),
		WithRetryDelay(0),
		WithCacheTTL(10*time.Minute),
		WithNowFunc(clock),
	)
	ctx := context.Background()

	// 1. Groups + cache hit check
	g1, err := c.Groups(ctx, GroupsOptions{Legislature: 15, Query: "socialista"})
	if err != nil {
		t.Fatalf("Groups: %v", err)
	}
	if g1.Count != 1 || g1.Cached || gotUA != userAgent {
		t.Fatalf("unexpected groups result: count=%d cached=%v ua=%q", g1.Count, g1.Cached, gotUA)
	}
	g2, err := c.Groups(ctx, GroupsOptions{Legislature: 15, Query: "pp"})
	if err != nil {
		t.Fatalf("Groups cached: %v", err)
	}
	if !g2.Cached || g2.Count != 1 || hits.Load() != 1 {
		t.Fatalf("expected cache hit on same tipoFich=4&legis=15: cached=%v hits=%d", g2.Cached, hits.Load())
	}

	// Advance clock past TTL -> must re-fetch
	clockMu.Lock()
	now = now.Add(11 * time.Minute)
	clockMu.Unlock()
	g3, err := c.Groups(ctx, GroupsOptions{Legislature: 15})
	if err != nil {
		t.Fatalf("Groups post-TTL: %v", err)
	}
	if g3.Cached || hits.Load() != 2 {
		t.Fatalf("expected cache expiry re-fetch: cached=%v hits=%d", g3.Cached, hits.Load())
	}

	// 2. Senators filtering by Roman/Arabic legis and shifted group
	sen, err := c.Senators(ctx, SenatorsOptions{Legislature: 15, Group: "gps"})
	if err != nil {
		t.Fatalf("Senators legis 15: %v", err)
	}
	if sen.Count != 1 || sen.Senators[0].FirstName != "María" {
		t.Fatalf("unexpected senators legis 15: %+v", sen)
	}
	sen14, err := c.Senators(ctx, SenatorsOptions{Legislature: 14})
	if err != nil {
		t.Fatalf("Senators legis 14 (Roman XIV): %v", err)
	}
	if sen14.Count != 1 || !sen14.Cached || sen14.Senators[0].FirstName != "Carlos" {
		t.Fatalf("expected Roman XIV match from cache, got %+v", sen14)
	}

	// 3. Hemiciclo low-seat transition note (< 200 seats)
	hemi, err := c.Hemiciclo(ctx, HemicicloOptions{})
	if err != nil {
		t.Fatalf("Hemiciclo: %v", err)
	}
	if hemi.TotalInDataset != 2 || hemi.Count != 2 {
		t.Fatalf("unexpected hemiciclo counts: %+v", hemi)
	}
	foundTransitionNote := false
	for _, n := range hemi.Notes {
		if strings.Contains(n, "fewer than 200") {
			foundTransitionNote = true
		}
	}
	if !foundTransitionNote {
		t.Fatalf("expected low-seat transition note for 2 seats, got notes=%v", hemi.Notes)
	}

	// 4. Sessions date filter
	sess, err := c.Sessions(ctx, SessionsOptions{Legislature: 15, From: "2024-01-01", Until: "2024-12-31"})
	if err != nil {
		t.Fatalf("Sessions: %v", err)
	}
	if sess.Count != 1 || sess.Sessions[0].StartDate != "2024-03-12" {
		t.Fatalf("unexpected sessions date filter: %+v", sess)
	}

	// 5. Agenda senator + date filter
	ag, err := c.Agenda(ctx, AgendaOptions{Senator: "sanchez", From: "2025-01-01", Until: "2025-01-31"})
	if err != nil {
		t.Fatalf("Agenda: %v", err)
	}
	if ag.Count != 1 || ag.Entries[0].FirstName != "Laura" {
		t.Fatalf("unexpected agenda filter: %+v", ag)
	}

	// 6. Organigrama level filter
	lv := 1
	org, err := c.Organigrama(ctx, OrganigramaOptions{Level: &lv})
	if err != nil {
		t.Fatalf("Organigrama: %v", err)
	}
	if org.Count != 1 || org.Units[0].Code != "SG01" {
		t.Fatalf("unexpected organigrama level filter: %+v", org)
	}

	// 7. Committees + Initiatives
	cm, err := c.Committees(ctx, CommitteesOptions{Legislature: 15, Query: "exteriores"})
	if err != nil || cm.Count != 1 {
		t.Fatalf("unexpected committees: %+v err=%v", cm, err)
	}
	in, err := c.Initiatives(ctx, InitiativesOptions{Legislature: 15, ExpedientType: "621", Query: "presupuestos"})
	if err != nil || in.Count != 1 {
		t.Fatalf("unexpected initiatives: %+v err=%v", in, err)
	}
}

func TestClientOriginPacerRespectsCrawlDelay(t *testing.T) {
	var hits atomic.Int32
	srv := newMockSenadoServer(t, &hits, nil)
	defer srv.Close()

	var mu sync.Mutex
	now := time.Date(2026, 12, 17, 20, 0, 0, 0, time.UTC)
	var slept []time.Duration

	c := NewClient(
		WithBaseURL(srv.URL),
		WithMinInterval(60*time.Second),
		WithCacheTTL(0),
		WithNowFunc(func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}),
		WithSleepFunc(func(ctx context.Context, d time.Duration) error {
			mu.Lock()
			slept = append(slept, d)
			now = now.Add(d)
			mu.Unlock()
			return nil
		}),
	)

	// Two consecutive uncached requests to different tipoFich with generous deadline must sleep 60s.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if _, err := c.Groups(ctx, GroupsOptions{Legislature: 15}); err != nil {
		t.Fatalf("first call: %v", err)
	}
	if _, err := c.Committees(ctx, CommitteesOptions{Legislature: 15}); err != nil {
		t.Fatalf("second call: %v", err)
	}
	if len(slept) != 1 || slept[0] != 60*time.Second {
		t.Fatalf("expected 1 pacer sleep of 60s, got %v", slept)
	}

	// Third uncached call with short 5s deadline must fail fast with DeadlineExceeded without sleeping.
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shortCancel()
	_, err := c.Initiatives(shortCtx, InitiativesOptions{Legislature: 15})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded when crawl-delay > remaining timeout, got %v", err)
	}
	if len(slept) != 1 {
		t.Fatalf("expected no additional sleep on short deadline, got %v", slept)
	}
}

func TestClientRedirectsAndRetryPolicy(t *testing.T) {
	t.Run("blocks cross-origin, path-change, and query-change redirects", func(t *testing.T) {
		cases := []struct {
			name     string
			location string
		}{
			{name: "cross-origin", location: "https://evil.example/web/ficopendataservlet?tipoFich=4&legis=15"},
			{name: "path-change", location: "/web/other?tipoFich=4&legis=15"},
			{name: "query-change", location: "/web/ficopendataservlet?tipoFich=10"},
			{name: "fragment", location: "/web/ficopendataservlet?legis=15&tipoFich=4#frag"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Location", tc.location)
					w.WriteHeader(http.StatusFound)
				}))
				defer srv.Close()

				c := NewClient(WithBaseURL(srv.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(0))
				_, err := c.Groups(context.Background(), GroupsOptions{Legislature: 15})
				if err == nil {
					t.Fatalf("expected redirect %q to be blocked", tc.location)
				}
				if strings.Contains(err.Error(), "evil.example") || strings.Contains(err.Error(), "/web/other") {
					t.Fatalf("error leaked raw redirect URL: %v", err)
				}
			})
		}
	})

	t.Run("allows exact same-origin+path+query redirect", func(t *testing.T) {
		var count atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if count.Add(1) == 1 {
				w.Header().Set("Location", PathOpenData+"?tipoFich=4&legis=15")
				w.WriteHeader(http.StatusFound)
				return
			}
			_, _ = w.Write([]byte(sampleGroupsXML))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(0))
		res, err := c.Groups(context.Background(), GroupsOptions{Legislature: 15})
		if err != nil || res.Count != 2 {
			t.Fatalf("expected same-origin+path+query redirect to succeed, got res=%+v err=%v", res, err)
		}
	})

	t.Run("no retries on 403, 429, 404, 500, 502, 504; single retry on 503 with bounded Retry-After", func(t *testing.T) {
		for _, status := range []int{403, 429, 404, 500, 502, 504} {
			t.Run(strconv.Itoa(status), func(t *testing.T) {
				var hits atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					w.WriteHeader(status)
				}))
				defer srv.Close()

				c := NewClient(WithBaseURL(srv.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(0))
				_, err := c.Groups(context.Background(), GroupsOptions{Legislature: 15})
				if err == nil {
					t.Fatalf("expected error for HTTP %d", status)
				}
				if hits.Load() != 1 {
					t.Fatalf("HTTP %d should not retry, got %d hits", status, hits.Load())
				}
				if status == 404 {
					var nf *NotFoundError
					if !errors.As(err, &nf) {
						t.Fatalf("expected NotFoundError for 404, got %T: %v", err, err)
					}
				}
				if status == 403 || status == 429 {
					var up *UpstreamError
					if !errors.As(err, &up) || !up.Blocked {
						t.Fatalf("expected Blocked UpstreamError for %d, got %v", status, err)
					}
				}
			})
		}

		// 503 with valid Retry-After: 0 retries once and succeeds.
		var hits503 atomic.Int32
		srv503 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hits503.Add(1) == 1 {
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte(sampleGroupsXML))
		}))
		defer srv503.Close()
		c503 := NewClient(WithBaseURL(srv503.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(0))
		if _, err := c503.Groups(context.Background(), GroupsOptions{Legislature: 15}); err != nil || hits503.Load() != 2 {
			t.Fatalf("expected 503 single retry to succeed: hits=%d err=%v", hits503.Load(), err)
		}

		// 503 with conflicting or blank Retry-After must fail closed with zero retries.
		for _, hdrs := range [][]string{{""}, {"1", "2"}, {"60"}} {
			var h atomic.Int32
			srvBadRA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				h.Add(1)
				for _, v := range hdrs {
					w.Header().Add("Retry-After", v)
				}
				w.WriteHeader(http.StatusServiceUnavailable)
			}))
			cBadRA := NewClient(WithBaseURL(srvBadRA.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(0))
			_, err := cBadRA.Groups(context.Background(), GroupsOptions{Legislature: 15})
			srvBadRA.Close()
			if err == nil || h.Load() != 1 {
				t.Fatalf("Retry-After=%v expected fail-closed 1 hit, got hits=%d err=%v", hdrs, h.Load(), err)
			}
		}
	})

	t.Run("malformed XML is not cached", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hits.Add(1) == 1 {
				_, _ = w.Write([]byte(`<html>Maintenance</html>`))
				return
			}
			_, _ = w.Write([]byte(sampleGroupsXML))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(10*time.Minute))
		if _, err := c.Groups(context.Background(), GroupsOptions{Legislature: 15}); err == nil {
			t.Fatal("expected error on maintenance HTML")
		}
		res, err := c.Groups(context.Background(), GroupsOptions{Legislature: 15})
		if err != nil || res.Cached || hits.Load() != 2 {
			t.Fatalf("expected second call to re-fetch after malformed XML, hits=%d err=%v", hits.Load(), err)
		}
	})

	t.Run("all-unparseable dates fail with UpstreamError when filtering by date", func(t *testing.T) {
		badDatesXML := `<?xml version="1.0"?><listaSesionesPlenarias><sesionPlenaria><sesionTitulo>No Date</sesionTitulo><sesionFechaInicio>TBD</sesionFechaInicio></sesionPlenaria></listaSesionesPlenarias>`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(badDatesXML))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithMinInterval(0), WithRetryDelay(0), WithCacheTTL(0))
		_, err := c.Sessions(context.Background(), SessionsOptions{Legislature: 15, From: "2024-01-01"})
		var up *UpstreamError
		if !errors.As(err, &up) {
			t.Fatalf("expected UpstreamError when all dates unparseable during date filter, got %v", err)
		}
	})
}

// TestLiveGroups performs a single lightweight live check against www.senado.es (tipoFich=4&legis=15)
// when SENADO_LIVE=1 is set, strictly honoring robots.txt Crawl-delay: 60.
func TestLiveGroups(t *testing.T) {
	if os.Getenv("SENADO_LIVE") != "1" {
		t.Skip("set SENADO_LIVE=1 to run opt-in live Senado de España check")
	}
	c := NewClient()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	res, err := c.Groups(ctx, GroupsOptions{Legislature: DefaultLegislature})
	if err != nil {
		t.Fatalf("live Groups(legis=15) failed: %v", err)
	}
	if res.Count == 0 || len(res.Groups) == 0 {
		t.Fatalf("expected non-empty live parliamentary groups, got %+v", res)
	}
	if res.License != LicenseAttribution {
		t.Fatalf("unexpected license: %q", res.License)
	}
	t.Logf("live tipoFich=4&legis=15 succeeded: %d groups (first: %s / %s)", res.Count, res.Groups[0].Acronym, res.Groups[0].Name)
}

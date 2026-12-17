# senado-cli

[senado-cli](https://github.com/AbrahamCete/senado-cli), de AbrahamCete (MIT): consulta los
conjuntos XML oficiales de Datos Abiertos del Senado de España (`www.senado.es`, CC-BY 4.0), con
salida JSON por defecto, modo `--human` saneado y códigos de salida estables (`0/1/2/3`). Cubre
sesiones plenarias (`sessions`), comisiones (`committees`), iniciativas legislativas
(`initiatives`), histórico de senadores desde 1977 (`senators`), grupos parlamentarios y partidos
(`groups`), agenda parlamentaria (`agenda`), composición actual del hemiciclo (`hemiciclo`),
organigrama (`organigrama`) y servidor MCP por stdio (`mcp`). Genera binarios autónomos de Go
(`CGO_ENABLED=0`) sin dependencias externas para Linux, macOS y Windows; para uso local, consulta
su README.

No requiere cuenta ni clave de API y no guarda sesiones, cookies ni ficheros locales. Solo realiza
peticiones HTTP `GET` de solo lectura: ninguna orden modifica datos ni instala servicios en segundo
plano, bloquea redirecciones fuera del mismo origen, ruta o consulta canónica, y nunca intenta
sortear CAPTCHAs ni controles anti-bot.

`senado mcp` expone por stdio seis herramientas de solo lectura (`readOnlyHint: true`,
`destructiveHint: false`, `idempotentHint: true`, `openWorldHint: true`): `senado_list_sessions`,
`senado_list_committees`, `senado_list_initiatives`, `senado_list_senators`, `senado_list_groups` y
`senado_list_agenda`. Un agente lo arranca en local con `{"command": "senado", "args": ["mcp"]}`.

## Límites y fuente de datos

- **Fuente y licencia**: portal oficial de Datos Abiertos del Senado de España
  (`https://www.senado.es/web/ficopendataservlet?tipoFich=<N>[&legis=<L>]`), bajo licencia
  **CC-BY 4.0** (atribución: Senado de España). Soporta legislaturas `1..20` (por defecto `15`).
- **`robots.txt` (`Crawl-delay: 60`) y caché MCP**: respeta `Crawl-delay: 60` con un `User-Agent`
  honesto (`senado-cli/0.1`), un espaciador compartido por origen (`>= 60 s` entre descargas no
  cacheadas en un mismo proceso) y una caché XML en memoria de solo lectura (TTL de 10 minutos,
  máximo 16 entradas y 8 MiB) para que consultas MCP repetidas no sobrecarguen `www.senado.es`.
  Invocaciones CLI independientes deben espaciarse externamente.
- **Peculiaridades de origen**: `tipoFich=10` devuelve todos los senadores desde 1977 y se filtra
  en local; conserva intactos los registros con columnas desplazadas en origen sin descartarlos.
  `tipoFich=20` informa el recuento exacto del hemiciclo sin asumir 265 escaños y añade una nota
  cuando hay menos de 200 (por ejemplo, en periodos de disolución o transición de las Cortes).
- **Seguridad y red**: respeta `HTTPS_PROXY`/`HTTP_PROXY` en tráfico real; `SENADO_BASE_URL` solo
  admite `localhost`, `127.0.0.1` o `[::1]` sin proxy y falla cerrado (código `2`) si está vacío.
  Limita respuestas a 16 MiB con validación XML en streaming hasta `EOF`, mapea HTTP `404` a código
  `3`, reintenta como máximo una vez en `503` (con `Retry-After <= 5 s` no ambiguo) o fallo de red
  respetando la pausa de origen, y no reintenta en `403`, `429`, `500`, `502` ni `504`.

## Solapes y complementariedad

No existe otro servidor MCP ni CLI mantenida del Senado de España en `packages/` ni en `clis/`. Es
complementaria a las herramientas del Congreso de los Diputados (`congreso`), cubriendo la Cámara
Alta de las Cortes Generales.

## Qué obliga a actualizarla

- Cambios en las rutas, códigos `tipoFich`, esquemas XML o política `robots.txt` de `www.senado.es`.
- Al revisar actualizaciones de `upstream/`, verificar que `internal/mcp/server.go` y
  `internal/senado/client.go` mantienen únicamente peticiones `GET` de solo lectura y que `go.mod`
  sigue sin dependencias externas.

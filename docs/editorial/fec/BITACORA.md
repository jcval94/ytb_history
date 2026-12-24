# Bitácora de C1

| Campo | Valor |
|---|---|
| Responsable | Claude Opus 5.6 (la tarea preveía Opus 5.5) |
| Fecha | 24 de diciembre de 2026 |
| Rama | `editorial/fec-partes` |
| Base | `93012658925e783544fd0ca9d527ef4eba90ed57` |
| Costo | 0 llamadas a APIs de modelos, 0 descargas de medios |
| Rutas tocadas | `docs/editorial/fec/`, `tests/editorial/test_fec_indice.py` |

## Pasos

1. Lectura de #65, #102 con su actualización, PR #101 y PR #103 de DataCollectionMov, `AGENTS.md` de este repo y PR abiertos (#9, #60, #67). Ninguno toca estas rutas.
2. Búsqueda literal sin tildes de «futuro en construccion» en TXT y segmentos: 11 coincidencias, igual que el conteo de Astra.
3. Búsqueda de rótulos en los 161 textos del canal. Fuera de los 11 no apareció ninguno. Una coincidencia, `rok3xsLD5ek`, es un recorte de Internet y su «capítulo final» es figurado.
4. Lectura completa de los 11 textos. En los seis con ambas fuentes se leyeron los segmentos y se compararon con el TXT por alineación.
5. Anotación de 65 partes. Las anclas se localizaron por texto y se guardaron por índice y tiempo.
6. Revisión del código de transcripción para explicar el recorte.

## Intentos y correcciones

- La búsqueda de «Parte + número» no veía «Parte casi final». Se añadió al detector.
- Se asumió que un TXT que llega al final es completa. Es falso: IA y Polarización pierden rótulos por dentro. Se separó «recortado» de «omitido».
- El hueco de la parte 2 de Internet que amabas empezaba, según el silencio, después de texto inventado. Se corrigió al final de la última frase confirmada por las dos fuentes.
- Perros fue el primer candidato a principal. Se cambió al ver que dura casi lo mismo que Polarización y que su apertura no regresa.

## Diferencias con #102

| En #102 | Aquí |
|---|---|
| Polarización, partes 1–3 | También tiene «parte casi final», final y bonus |
| Internet, segmentos con 1, 2, 4, 5 y final | La parte 3 existe en el TXT, entre 8:02 y 8:09 |
| Perros, partes 1–5 | También tiene final en 18:58 y bonus en 21:07 |
| 161 textos asociados a Bilinkis | 161 transcritos de 209 registrados |

## Límites

- Un solo lector asignó funciones y puntuaciones. Falta una segunda lectura ciega.
- No se vio ni escuchó ningún video. Los tiempos son de whisper-1 y no son capítulos oficiales.
- Seis episodios con tiempos de un autor no alcanzan para una regla general ni dicen qué retiene a la audiencia.
- No se verificaron los datos científicos citados por el autor.
- El criterio de inclusión es la frase literal. Pueden faltar episodios del programa donde el transcriptor la escribió de otro modo.

## Para A2 (índice reproducible del corpus)

- `cobertura()` y `rotulos_en_texto()` se pueden reutilizar desde `verificar_fec.py`.
- Conviene guardar tres estados por fuente: completa, recortada, con omisiones internas.
- Hay que agrupar los Shorts con su episodio de origen antes de contar ejemplos.
- Positivo difícil: `OtbHrLODinY`. Negativos: `p7d2Lii7uVM` (entrevista larga) y `rok3xsLD5ek` (recorte con uso figurado).

## Para C2 (partes)

- Partir de [ADN.md](ADN.md), reglas FEC-R1 a FEC-R7. Son hipótesis.
- C2 sigue bloqueada hasta que A1, A2 y #101 estén disponibles. No se inició.

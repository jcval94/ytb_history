# Integridad de las transcripciones

Revisión de datos: `93012658925e783544fd0ca9d527ef4eba90ed57`. Para repetir la medición: `python docs/editorial/fec/verificar_fec.py --integridad`.

## Universo

- 546 carpetas con TXT; 358 tienen además segmentos con tiempo.
- El canal suma 209 videos registrados y 161 transcritos. El número 161 de #102 corresponde a los transcritos.
- 11 contienen «Futuro en Construcción»: 6 tienen TXT y segmentos, 5 solo TXT.
- 32 textos breves del mismo canal comparten al menos el 30 % de sus secuencias de ocho palabras con alguno de los 11. Son probables recortes para Shorts. **No deben contarse como ejemplos independientes.** Por ejemplo, `rok3xsLD5ek` repite un tramo de Internet.

## TXT frente a segmentos

El porcentaje compara palabras alineadas, sin tildes, mayúsculas ni puntuación.

| Episodio | El TXT llega a | La voz llega a | TXT hallado en segmentos | Segmentos hallados en TXT | Estado del TXT |
|---|---:|---:|---:|---:|---|
| `I_KGgQAM1iU` Polarización | 23:49 | 23:51 | 99.2 % | 99.0 % | Completo |
| `4_jn_5aEKos` IA | 23:57 | 24:08 | 96.2 % | 97.4 % | Completo |
| `iShwCkbqWyY` Perros | 10:46 | 23:06 | 97.2 % | 41.6 % | Recortado |
| `OtbHrLODinY` Internet | 9:54 | 21:01 | 97.4 % | 46.5 % | Recortado |
| `IRN1524MV00` Odio | 10:27 | 20:33 | 96.1 % | 47.4 % | Recortado |
| `SFAzkUfK4OY` Internet que amabas | 10:15 | 19:18 | 97.3 % | 51.3 % | Recortado |

De los cinco sin segmentos, cuatro acaban a mitad de frase cerca de los 9 000 caracteres. `ef6zSLS9IJQ` llega al final, pero pierde texto en al menos dos uniones entre fragmentos.

## Por qué se recorta

`_transcribe_with_segmentation_fallback`, en `src/ytb_history/services/transcription_runner_service.py`, divide el audio en tramos de 600 s **solo si la API rechaza el archivo por tamaño**. Si lo acepta, guarda lo que devuelva y registra éxito, sin comparar con la duración.

- **Comprobado en el código:** la condición que activa la división y la falta de control posterior.
- **Comprobado en los datos:** los TXT recortados miden entre 8 569 y 9 205 caracteres; en los tres largos, cada fragmento de 600 s mide entre 8 348 y 8 958 y solo el último es menor.
- **Hipótesis:** el modelo tiene un tope de salida cercano a ese tamaño. Si es así, dividir en 600 s tampoco basta, lo que explicaría las pérdidas en las uniones. No se comprobó, porque exigiría llamar a la API.

En todo el repositorio, 41 de los 358 videos con ambas fuentes tienen un TXT con menos del 80 % de las palabras de sus segmentos, contando solo los de más de 200 palabras. No hay ningún caso inverso. No se tocó el monitor: queda como hallazgo para su responsable.

## Rótulos perdidos

| Episodio | Rótulo | Falta en | Está en | Dónde cae |
|---|---|---|---|---|
| IA | Parte 1 | segmentos | TXT | hueco de 1:10 a 1:17 |
| IA | Parte 4 | TXT | segmentos | 11:11 |
| Internet | **Parte 3** | segmentos | TXT | hueco de 8:02 a 8:09 |
| Internet | Parte 1 | TXT | segmentos | 2:11 |
| Internet que amabas | Parte 2 | segmentos | TXT | entre 3:27 y 3:36, tapada por texto inventado |
| Internet que amabas | Parte 3 | segmentos | TXT | hueco de 6:25 a 6:31 |
| Polarización | Bonus track | segmentos | TXT | hueco de 21:44 a 21:55 |
| Polarización | Parte casi final | TXT | segmentos | 16:58 |
| Polarización | Parte final | TXT | segmentos | 18:47 |

El salto de Internet queda resuelto. No hay que inventar un capítulo ni suponer un error del autor: la voz dijo «Parte 3. Somos el motor» y el transcriptor de segmentos la omitió.

Los cinco rótulos ausentes de los segmentos caen en huecos de voz o texto falso. Un hueco largo ayuda a sospechar, pero no prueba nada: solo 10 de los 35 rótulos presentes tienen 3 s o más de silencio antes, y otros 30 huecos así no llevan rótulo.

## Texto inventado por el transcriptor

Presente en los segmentos y ausente en el TXT del mismo tramo:

| Episodio | Tiempo | Qué ocurre | Riesgo |
|---|---|---|---|
| Perros | 7:19 | Una frase extra atribuye a *Nature* que los perros sienten la misma emoción que los humanos. La siguiente frase, que sí está en ambas fuentes, habla de sincronización de estrés | **Alto: evidencia falsa** |
| Odio | 5:18 | Una frase extra da un porcentaje de apoyo a la selección. La cifra que está en ambas fuentes habla de la composición de la población | **Alto: cifra falsa** |
| Perros | 2:07 | Una pregunta repetida seis veces | Bajo |
| Internet que amabas | 3:27 | Frases sin relación, probablemente sobre música | Bajo |
| IA | 6:39 | Balbuceo repetido | Bajo |
| Perros, Internet, IA | final | Crédito de subtítulos de una comunidad externa | Bajo: no es el cierre |

«Inventado» se deduce de que solo una fuente lo contiene. Confirmarlo exige escuchar el audio. También hay nombres mal escritos: Berns, Sherif y Bilinkis aparecen con otras grafías.

## Reglas para citar este corpus

1. Usar los segmentos para el tiempo y el TXT para la redacción del rótulo.
2. No declarar un salto de numeración sin revisar las dos fuentes.
3. No deducir un final desde el último carácter del TXT.
4. No tomar una cifra o un estudio que esté en una sola fuente. En la segunda mitad de los episodios recortados solo hay una, así que toda cifra de ahí necesita comprobación externa.
5. Excluir los créditos automáticos antes de analizar cierres.

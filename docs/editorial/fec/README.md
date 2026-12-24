# Futuro en Construcción · ADN narrativo de los videos divididos en partes

Tarea C1 de [DataCollectionMov#102](https://github.com/jcval94/DataCollectionMov/issues/102). Estudia cómo Santiago Bilinkis divide sus episodios en «Parte 1, Parte 2, Parte 3» y qué ejemplos conviene guardar en nuestro corpus. Es material para aprender estructura. No autoriza a imitar su texto ni a usar sus medios.

## Qué se encontró

1. **El rótulo no sostiene la atención por sí solo.** Lo hace la frase anterior. De 58 cortes hacia una parte o hacia el final, 56 llegan después de una pregunta, una promesa o una afirmación que deja algo pendiente.
2. **El título casi nunca repite esa pregunta.** En 40 de los 58 cortes empieza a contestarla, y en 7 la cambia por otra mejor.
3. **Los mejores episodios contestan una parte pronto y guardan otra.** Polarización dice en la parte 1 cómo ya no mueren las democracias y tarda unos 17 minutos más en decir qué las mata.
4. **Un salto en los segmentos no es un salto en el video.** A Internet le falta la parte 3 en los segmentos, pero el TXT la conserva: «Somos el motor».
5. **Ninguna de las dos fuentes basta.** Los segmentos perdieron 5 rótulos y el TXT perdió 4, además de los 13 que quedaron tras su recorte. Whisper también inventó frases, entre ellas una con un estudio atribuido a *Nature*. Ver [INTEGRIDAD.md](INTEGRIDAD.md).

## Selección

| Uso en el corpus | Episodio | Duración | Por qué |
|---|---|---:|---|
| Principal | [Polarización](fichas/01-polarizacion.md) · `I_KGgQAM1iU` | 23:51 | Mejor cierre: retoma las preguntas iniciales y las contesta. Fuentes concordantes al 99 %. |
| Principal | [El negocio del odio](fichas/02-negocio-del-odio.md) · `IRN1524MV00` | 20:33 | Mejor revelación dosificada. Separa al final lo que se sabe de lo que nunca se sabrá. |
| Control difícil | [Internet y la fama](fichas/03-internet-control.md) · `OtbHrLODinY` | 21:01 | Obliga a cruzar las dos fuentes para no inventar un salto. |
| Complemento | [Conciencia de la IA](fichas/04-complementarios.md#conciencia-de-la-ia) · `4_jn_5aEKos` | 24:08 | Mejor manejo de una pregunta sin respuesta. |
| Complemento | [Perros](fichas/04-complementarios.md#perros) · `iShwCkbqWyY` | 23:06 | Relevo más claro entre pregunta y título. |
| Contraejemplo | [Internet que amabas](fichas/05-contraejemplos.md) · `SFAzkUfK4OY` | 19:18 | Buenos títulos, apertura sin pregunta y cierre genérico. |
| Contraejemplo | [Decisiones](fichas/05-contraejemplos.md) · `ef6zSLS9IJQ` | sin tiempos | Demasiadas partes; los puentes se vuelven fórmula. |
| Descartados | [Música, prisa, memoria, hijos](fichas/05-contraejemplos.md#descartados-por-integridad) | sin tiempos | El texto se corta antes del final. No se les puede juzgar el cierre. |

La selección provisional de Astra tenía a Perros como caso principal. Aquí baja a complemento por dos razones: dura casi lo mismo que Polarización, y la tarea pide duraciones distintas; y su historia inicial no vuelve en el cierre.

## Archivos

- [ADN.md](ADN.md): apertura, cortes, incertidumbre, evidencia y cierre, con reglas para probar en C2.
- [INTEGRIDAD.md](INTEGRIDAD.md): comparación entre TXT y segmentos, causa del recorte y cómo citar.
- [fichas/](fichas): análisis por episodio.
- [indice_fec.json](indice_fec.json): 65 partes de 11 episodios con anclas, funciones y puntuación.
- [verificar_fec.py](verificar_fec.py): comprueba el índice contra los datos, sin red.
- [BITACORA.md](BITACORA.md): decisiones, intentos y límites.

## Comprobar

Python 3.11, desde la raíz. No hace falta instalar nada para el primer comando.

```bash
python docs/editorial/fec/verificar_fec.py --estricto
python -m pytest -q tests/editorial
```

Resultado esperado del primero: `11 episodios, 0 errores, 0 obsoletos`.

## Qué es dato y qué es lectura

- **Voz transcrita:** palabras del rótulo, posición y tiempo. Se comprueban con el verificador.
- **Rótulo observado:** ninguno. No se vio imagen ni se escuchó audio, así que no se afirma que haya cartelas, cortinillas o música.
- **Inferencia:** pregunta pendiente, función del título, primer cambio, resolución y puntuación. Las hizo un solo lector, Claude.
- **Sin comprobar:** los datos científicos que menciona Bilinkis. Antes de usar uno hay que ir a su fuente primaria.

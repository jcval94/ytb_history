# A2 · Índice externo de Futuro en Construcción

Responsable técnico Astra. [Plan y alcances](https://github.com/jcval94/DataCollectionMov/issues/102). [C1 y fichas de Claude](https://github.com/jcval94/ytb_history/tree/e0af0def38894d550f8f383ca5b8903870f8f72d/docs/editorial/fec). El archivo fec-9301265.json es consultable por video_id sin ejecutar el monitor. Todo el contenido se considera referencia externa. Las notas de un lector de C1 están separadas de los votos de JC y de los experimentos del piloto. No autoriza reutilizar textos o medios.

## Reproducción

Desde la raíz con Git y Python 3.11+. Si aún no se tienen los objetos, recuperar las dos revisiones de este mismo repositorio con acceso de lectura. La segunda contiene el mismo árbol de transcripciones que la primera. No se importa ni ejecuta código de C1 al generar el índice.

```sh
git fetch --depth=1 origin 93012658925e783544fd0ca9d527ef4eba90ed57
git fetch --depth=1 origin e0af0def38894d550f8f383ca5b8903870f8f72d
python scripts/editorial/corpus.py
python scripts/editorial/test_corpus.py -v
```

Las dos pruebas funcionan sin red una vez disponibles los objetos. Para pytest usar `python -m pytest -q scripts/editorial`. El comando por defecto regenera en memoria y compara el índice. Para un corte nuevo, revisar el commit de datos, su árbol data/transcripts, el commit editorial, su blob docs/editorial/fec/indice_fec.json, controles y ruta de salida, y crear con --write. No sobrescribe. Si cambia la fuente de una anotación se requiere una revisión de sus anclas. Mantener el índice anterior.

## Lectura y límites

- La búsqueda literal ignora mayúsculas y se limita a los TXT del canal identificado. Los 11 positivos incluyen cuatro descartes por integridad. La selección de C1 conserva Polarización y El negocio del odio como principales, Internet como control y Perros como complemento. Dos negativos adicionales son una entrevista y un fragmento con uso figurado. No inferir ausencia en el resto del canal.
- Cada parte mantiene las posiciones de C1. Los índices de caracteres y segmentos empiezan en cero. Los segundos de segmentos son aproximados. Un intervalo inferido carece de inicio medido. Internet conserva la parte 3 en el TXT, posición 7155, intervalo inferido 482–489 s. No se observaron cartelas. En la procedencia de cada registro, combinar source_commit con data/transcripts/videos/<video_id>/ y el nombre de cada blob.
- El estado editorial del TXT procede de C1. La alerta automática de extensión compara palabras con umbral 80 % y requiere ambas fuentes. Un final sin puntuación es una señal débil. Las omisiones internas se separan de cortes y ausencias de segmentos. No se certifican hechos mencionados en las transcripciones.
- Los duplicados exactos se detectan normalizando espacios. Para posibles recortes se toman ventanas distintas de ocho palabras, normalizadas sin tildes, puntuación ni distinción de mayúsculas. Se compara cada TXT restante del canal con la unión de ventanas TXT y segmentos de cada positivo. Se retiene la mayor coincidencia si cubre al menos 30 % del candidato. Un empate se resuelve por ID descendente. Es una alerta de dependencia, no prueba de autoría. Revisar antes de contar ejemplos separados.

## Bitácora · 24 dic 2026

1. Exploración sobre 9301265. 546 TXT, 161 del canal, 11 coincidencias, seis con tiempos. Primer control sin marcadores. El sondeo por números omitía partes especiales. Tras llegar C1 se reemplazó por sus anotaciones y dos controles más exigentes.
2. C1 e0af0de verificada con verificar_fec.py --estricto en checkout aislado. 11 episodios, cero errores y cero fuentes obsoletas. De 65 partes, 35 tienen ancla temporal de segmento, cinco solo intervalo inferido y 25 únicamente TXT. Cuatro TXT con tiempos son mucho más cortos que sus segmentos. Las inferencias de C1 son de un lector.
3. Cero duplicados exactos. 29 recortes candidatos con TXT, 18 con segmentos y 32 combinando ambas fuentes. JqDv9N1su5M, ZAppBGaEGRE y xoZlPwksaWw cruzan el umbral al añadir segmentos. El control rok3xsLD5ek enlaza con Internet.
4. Python 3.12.16 y Git 2.56.1, siete pruebas locales y repetición exacta. El entorno local carecía de pytest, se usó el ejecutor estándar compatible. El CI del repositorio descubre tests/ y ejecuta después dry-run. Su fallo previo en #71 se localizó en config/channels.py, 693 URL únicas frente a 690 declaradas. El monitor queda intacto aquí. Cero unidades YouTube y cero llamadas de generación.

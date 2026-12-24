# Publicar resultados desde Actions sin repetir el trabajo

`scripts/ci/git_publish.py` sube a `main` los archivos que generó un workflow. Lo usa `Train Model Suite`.

## Qué fallaba

El entrenamiento parte de una versión de `main` y tarda unos seis minutos. Si otro bot sube un commit mientras tanto, Git rechaza el `git push` final.

| Ejecución | Commit que llegó antes | Rechazo |
|---|---|---|
| [50885389186](https://github.com/jcval94/ytb_history/actions/runs/50885389186) | `48df4ce5`, Heatmaps, 21 dic 19:59:03 UTC | 20:00:32 UTC, `rejected (fetch first)` |
| [51633817999](https://github.com/jcval94/ytb_history/actions/runs/51633817999) | `50a80d22`, Heatmaps, 24 dic 17:28:53 UTC | 17:30:11 UTC, `rejected (fetch first)` |

Los permisos y el entrenamiento estaban bien. El modelo se guardaba como artefacto, pero los 28 archivos del registro no. Por eso había que entrenar otra vez para recuperarlos.

## Cómo funciona ahora

1. `train-model` entrena y guarda dos artefactos durante 30 días: el modelo y los archivos por publicar. Ya no tiene permiso para escribir en el repositorio.
2. `publish-registry` descarga esos archivos, lee el `main` más reciente y añade un commit encima. No instala dependencias ni entrena.

| Situación | Qué hace | Código |
|---|---|---|
| Otro commit llegó antes y tocó otros archivos | Publica encima y conserva los dos cambios | 0 |
| Ya estaba publicado, o `main` tiene el mismo contenido | No crea otro commit | 0 |
| Fallo de red, 5xx, límite de uso o choque durante la subida | Reintenta hasta 6 veces: 2, 4, 8, 16 y 32 s, con ±25 % al azar | 5 si se agotan |
| Otro commit cambió uno de los mismos archivos | Se detiene y dice cuáles. No mezcla ni elige | 3 |
| Sin permiso, credencial inválida o rama protegida | Se detiene sin reintentar | 4 |
| Paquete incompleto o alterado | Se detiene | 2 |
| Error de Git que no reconoce | Se detiene sin reintentar | 1 |

Cada commit lleva una línea `Publish-Id`. Si GitHub acepta la subida pero se pierde la respuesta, el siguiente intento la encuentra y no publica dos veces. Nunca se usa force push.

## Si falla

- **Códigos 1, 4 y 5:** corrige la causa si hace falta y elige **Re-run failed jobs**. Se repite solo la publicación. **Re-run all jobs** vuelve a entrenar.
- **Código 3:** revisa los archivos que nombra el error. Los artefactos siguen disponibles. Repetir no lo resuelve; hay que decidir qué versión queda.
- **Código 2:** descarga el artefacto `ytb-registry-update-…` y revisa su `manifest.json`.

Si falla la subida del propio artefacto, los archivos del registro no quedan guardados. Esa acción tiene sus propios reintentos, y el modelo ya se subió en un paso anterior.

Los dos entrenamientos perdidos conservan su modelo hasta el 20 y el 23 de enero de 2027. Este cambio no los recupera: el próximo entrenamiento los reemplaza.

## Usarlo en otro workflow

`heatmaps.yml`, `monitor.yml` y `predict_model.yml` todavía terminan en un `git push` simple y pueden fallar igual. No se cambiaron aquí.

En el trabajo que genera los archivos:

```yaml
- id: pack
  run: |
    git add data/heatmaps/
    python scripts/ci/git_publish.py pack \
      --id "heatmaps-${{ github.run_id }}-${{ github.run_attempt }}" \
      --message "Update heatmaps" --out build/publicar
```

Después sube `build/publicar` como artefacto y copia el trabajo `publish-registry`. Tres condiciones:

- Usa `permissions: contents: write` y `actions: read` solo en el trabajo que publica.
- Pon `run_attempt` en el id y en el nombre del artefacto.
- Añade con `git add` solo los archivos de ese workflow. Si dos workflows escriben el mismo archivo, uno se detendrá con código 3. `data/operations/` es un caso que conviene revisar antes en Heatmaps.

Si el trabajo dura segundos y repetirlo no cuesta, se puede hacer `pack` y `publish` seguidos, sin artefacto.

## Pruebas

```bash
pytest -q tests/unit/test_git_publish.py
```

Usan repositorios Git locales, sin red ni entrenamiento. Cubren el fallo real, un choque entre leer y subir, cortes de red, respuesta perdida, permisos, cambios en el mismo archivo, reintentos agotados, recuperación posterior y paquetes alterados.

Para cambiar qué se reintenta, edita `PATTERNS` y añade el mensaje real a `test_classification`.

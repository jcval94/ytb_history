"""Consistencia del índice editorial de Futuro en Construcción. Sin red ni escritura.

Las pruebas que leen transcripciones se omiten, con motivo, si el archivo se regeneró después del
índice. Así una mejora de los datos no rompe el CI del monitor. `verificar_fec.py --estricto` sí falla.
"""

from __future__ import annotations

import copy
import importlib.util
import json
import re
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[2]
CARPETA = RAIZ / "docs" / "editorial" / "fec"
_spec = importlib.util.spec_from_file_location("verificar_fec", CARPETA / "verificar_fec.py")
assert _spec and _spec.loader
fec = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fec)

INDICE = json.loads((CARPETA / "indice_fec.json").read_text(encoding="utf-8"))
EPISODIOS = {e["video_id"]: e for e in INDICE["episodios"]}


def _vigente(video_id: str) -> dict:
    ep = EPISODIOS[video_id]
    if fec.esta_obsoleto(ep, RAIZ):
        pytest.skip(f"{video_id}: la transcripción cambió después del índice; revisarlo")
    return ep


@pytest.mark.parametrize(
    ("frase", "esperado"),
    [
        ("Parte 1. El megáfono.", "1"),
        ("Parte uno, el pacto milenario.", "1"),
        ("PARTE CUATRO", "4"),
        ("Tercera parte: la prueba", "3"),
        ("Última parte.", "final"),
        ("Parte final, nuestra parte del pacto.", "final"),
        ("Parte casi final.", "casi_final"),
        ("Bonus Track", "bonus"),
        # usos que no son rótulo
        ("De eso vamos a hablar en la parte final.", None),
        ("En la próxima parte, te cuento cómo funciona.", None),
        ("La primera parte del célebre discurso", None),
        ("Primera parte del discurso", None),
        ("Parte de la razón por la que creemos", None),
        ("era el capítulo final de una serie", None),
        ("Vos también sos parte del problema.", None),
        ("Parte finalmente del supuesto", None),
        ("", None),
    ],
)
def test_detector_distingue_rotulos_de_usos_comunes(frase: str, esperado: str | None) -> None:
    assert fec.clase_de_rotulo(frase) == esperado


def test_detector_en_texto_corrido_conserva_la_posicion() -> None:
    texto = "¿Quién fue? Parte 2. Título. Sigue en la parte final. Bonus track. Fin."
    hallados = fec.rotulos_en_texto(texto)
    assert set(hallados) == {"2", "bonus"}
    assert texto[hallados["2"]:].startswith("Parte 2")


def test_estructura_valida() -> None:
    assert fec.comprobar_estructura(INDICE) == []
    assert len(EPISODIOS) == 11


def test_seleccion_pedida() -> None:
    por_decision: dict[str, list[dict]] = {}
    for e in EPISODIOS.values():
        por_decision.setdefault(e["decision"], []).append(e)
    principales = por_decision["principal"]
    assert len(principales) == 2 and len(por_decision["control_dificil"]) == 1
    duraciones = [e["fuentes"]["cobertura"]["segmentos_hasta_s"] for e in principales]
    assert abs(duraciones[0] - duraciones[1]) > 120
    for e in principales:
        assert e["apertura"]["resolucion"] == "si"
        assert {"final", "bonus"} <= {p["parte"] for p in e["partes"]}


def test_un_texto_recortado_no_recibe_nota_de_cierre() -> None:
    for e in EPISODIOS.values():
        sin_final = e["fuentes"]["segmentos"] is None and e["fuentes"]["cobertura"]["estado"] == "recortado"
        assert (e["puntuacion"]["cierre"] is None) == sin_final
        assert (e["apertura"]["resolucion"] == "no_verificable") == sin_final


@pytest.mark.parametrize("cambio", ["salto", "orden", "sin_evidencia"])
def test_la_validacion_detecta_errores(cambio: str) -> None:
    roto = copy.deepcopy(INDICE)
    partes = roto["episodios"][0]["partes"]
    if cambio == "salto":
        del partes[1]
    elif cambio == "orden":
        partes[1]["marcador_segmentos"]["inicio_s"] = 1.0
    else:
        partes[0]["marcador_segmentos"] = partes[0]["marcador_txt"] = None
    assert fec.comprobar_estructura(roto)


@pytest.mark.parametrize("video_id", sorted(EPISODIOS))
def test_anclas_coinciden_con_las_transcripciones(video_id: str) -> None:
    assert fec.comprobar_anclas(_vigente(video_id), RAIZ) == []


@pytest.mark.parametrize("video_id", sorted(v for v, e in EPISODIOS.items() if e["fuentes"]["segmentos"]))
def test_cobertura_reproducible(video_id: str) -> None:
    ep = _vigente(video_id)
    assert fec.cobertura(RAIZ, video_id) == ep["fuentes"]["cobertura"]


def test_control_dificil_la_parte_3_solo_esta_en_el_txt() -> None:
    parte = next(p for p in _vigente("OtbHrLODinY")["partes"] if p["parte"] == "3")
    assert parte["marcador_segmentos"] is None and parte["marcador_txt"]
    inicio, fin = parte["intervalo_inferido_s"]
    segmentos = fec.leer_segmentos(RAIZ, "OtbHrLODinY")
    assert not [s for s in segmentos if s["start_seconds"] < fin and s["end_seconds"] > inicio]


def test_los_no_marcadores_no_se_detectan() -> None:
    for caso in INDICE["no_marcadores"]:
        _vigente(caso["video_id"])
        texto = fec.leer_segmentos(RAIZ, caso["video_id"])[caso["indice"]]["text"]
        assert fec.clase_de_rotulo(texto) is None


@pytest.mark.parametrize("video_id", ["p7d2Lii7uVM", "rok3xsLD5ek"])
def test_control_negativo_sin_partes(video_id: str) -> None:
    if not (RAIZ / "data/transcripts/videos" / video_id / "transcript.txt").is_file():
        pytest.skip("control negativo no disponible")
    assert fec.rotulos_en_texto(fec.leer_texto(RAIZ, video_id)) == {}


def test_el_indice_no_copia_transcripciones() -> None:
    def cadenas(x):
        if isinstance(x, dict):
            for v in x.values():
                yield from cadenas(v)
        elif isinstance(x, list):
            for v in x:
                yield from cadenas(v)
        elif isinstance(x, str):
            yield x

    assert max(map(len, cadenas(INDICE["episodios"]))) < 260
    for e in EPISODIOS.values():
        for p in e["partes"]:
            for m in (p["marcador_segmentos"], p["marcador_txt"]):
                assert m is None or len(m["palabras"]) <= 20


def test_enlaces_locales_y_cobertura_documental() -> None:
    documentos = list(CARPETA.rglob("*.md"))
    todo = "\n".join(d.read_text(encoding="utf-8") for d in documentos)
    for d in documentos:
        for destino in re.findall(r"\]\((?!https?://)([^)#]+)", d.read_text(encoding="utf-8")):
            assert (d.parent / destino).exists(), f"{d.name}: {destino}"
    assert all(v in todo for v in EPISODIOS)

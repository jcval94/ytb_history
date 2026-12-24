"""Comprueba el índice editorial de Futuro en Construcción contra las transcripciones del repositorio.

Solo biblioteca estándar, sin red y sin escribir archivos. Desde la raíz:

    python docs/editorial/fec/verificar_fec.py             # estructura + anclas
    python docs/editorial/fec/verificar_fec.py --estricto  # además falla si cambió una transcripción
    python docs/editorial/fec/verificar_fec.py --metricas  # duración de cada parte
    python docs/editorial/fec/verificar_fec.py --integridad # omisiones de TXT y segmentos

Si una transcripción se regenera, su sha256 deja de coincidir. Ese episodio se marca «obsoleto»
y sus anclas no se comprueban hasta revisar el índice.
"""

from __future__ import annotations

import argparse
import difflib
import hashlib
import json
import re
import sys
import unicodedata
from pathlib import Path
from typing import Any

AQUI = Path(__file__).resolve().parent
RAIZ = AQUI.parents[2]
INDICE = AQUI / "indice_fec.json"

NUMEROS = {
    "uno": "1", "dos": "2", "tres": "3", "cuatro": "4", "cinco": "5",
    "seis": "6", "siete": "7", "ocho": "8", "nueve": "9", "diez": "10",
}
ORDINALES = {
    "primera": "1", "segunda": "2", "tercera": "3", "cuarta": "4", "quinta": "5",
    "sexta": "6", "septima": "7", "octava": "8", "ultima": "final",
}
# El rótulo abre la frase. «La primera parte del discurso» o «en la parte final» no lo abren.
_NUMERO = r"\d{1,2}|" + "|".join(NUMEROS)
_ROTULO = re.compile(
    rf"(?:parte\s+(?P<n>casi\s+final|final|{_NUMERO})\b"
    rf"|(?P<o>{'|'.join(ORDINALES)})\s+parte(?=\s*(?:[.:,]|$))"
    r"|(?P<b>bonus\s+track)\b)"
)
_INICIO_FRASE = re.compile(r"(?:^|(?<=[.?!…»])\s+|\n+\s*)(?=[A-ZÁÉÍÓÚ])")

DECISIONES = {"principal", "control_dificil", "complementario", "contraejemplo", "descartado"}
FUNCIONES = {"nombra_tema", "metafora", "promete_respuesta", "tesis", "giro", "pregunta", "accion"}
RELACIONES = {"responde", "desplaza", "aplaza", "ordena", "amplia"}
PUENTES = {"pregunta_explicita", "promesa", "afirmacion_puente", "ninguna"}
CRITERIOS = {"integridad", "claridad_cortes", "pregunta_titulo", "giro", "cierre"}


def sin_acentos(texto: str) -> str:
    """Minúsculas sin tildes, con la misma longitud que la entrada para conservar posiciones."""
    salida = []
    for c in texto:
        base = unicodedata.normalize("NFD", c)[0].lower()
        salida.append(base if len(base) == 1 else c)
    return "".join(salida)


def palabras(texto: str) -> list[str]:
    return re.sub(r"[^a-z0-9%]+", " ", sin_acentos(texto)).split()


def clase_de_rotulo(frase: str) -> str | None:
    """Devuelve '1'…, 'casi_final', 'final' o 'bonus' si la frase abre con un rótulo; si no, None."""
    m = _ROTULO.match(sin_acentos(frase.strip()))
    if not m:
        return None
    if m["b"]:
        return "bonus"
    if m["o"]:
        return ORDINALES[m["o"]]
    valor = re.sub(r"\s+", "_", m["n"])
    return NUMEROS.get(valor, valor)


def rotulos_en_segmentos(segmentos: list[dict[str, Any]]) -> dict[str, int]:
    hallados: dict[str, int] = {}
    for i, s in enumerate(segmentos):
        clase = clase_de_rotulo(s["text"])
        if clase:
            hallados.setdefault(clase, i)
    return hallados


def rotulos_en_texto(texto: str) -> dict[str, int]:
    hallados: dict[str, int] = {}
    for m in _INICIO_FRASE.finditer(texto):
        clase = clase_de_rotulo(texto[m.end():m.end() + 40])
        if clase:
            hallados.setdefault(clase, m.end())
    return hallados


def _carpeta(raiz: Path, video_id: str) -> Path:
    return raiz / "data" / "transcripts" / "videos" / video_id


def leer_texto(raiz: Path, video_id: str) -> str:
    return (_carpeta(raiz, video_id) / "transcript.txt").read_bytes().decode("utf-8-sig")


def leer_segmentos(raiz: Path, video_id: str) -> list[dict[str, Any]] | None:
    ruta = _carpeta(raiz, video_id) / "transcript_segments.jsonl"
    if not ruta.is_file():
        return None
    return [json.loads(x) for x in ruta.read_bytes().decode("utf-8-sig").splitlines() if x.strip()]


def _alinear(raiz: Path, video_id: str):
    txt = palabras(leer_texto(raiz, video_id))
    segmentos = leer_segmentos(raiz, video_id) or []
    seg: list[str] = []
    tiempo: list[float] = []
    for s in segmentos:
        w = palabras(s["text"])
        seg += w
        tiempo += [s["start_seconds"]] * len(w)
    return txt, seg, tiempo, segmentos, difflib.SequenceMatcher(None, txt, seg, autojunk=False)


def cobertura(raiz: Path, video_id: str) -> dict[str, Any]:
    """Cuánto del episodio cubre cada fuente. «recortado»: el TXT acaba más de 60 s antes que la voz."""
    txt, seg, tiempo, segmentos, m = _alinear(raiz, video_id)
    bloques = m.get_matching_blocks()
    comunes = sum(b.size for b in bloques)
    ultimo = max((b for b in bloques if b.size >= 4), key=lambda b: b.b)
    hasta = tiempo[ultimo.b + ultimo.size - 1]
    fin = segmentos[-1]["end_seconds"]
    return {
        "estado": "recortado" if fin - hasta > 60 else "completo",
        "txt_hasta_s": round(hasta, 1),
        "segmentos_hasta_s": round(fin, 1),
        "palabras_txt": len(txt),
        "palabras_segmentos": len(seg),
        "txt_presente_en_segmentos": round(comunes / len(txt), 3),
        "segmentos_presentes_en_txt": round(comunes / len(seg), 3),
    }


def omisiones(raiz: Path, video_id: str, minimo: int = 8) -> list[dict[str, Any]]:
    """Tramos de `minimo` palabras o más que solo aparecen en una fuente. Da tiempos y conteos, no texto."""
    _, _, tiempo, _, m = _alinear(raiz, video_id)
    salida = []
    for tipo, a, b, c, d in m.get_opcodes():
        if tipo != "equal" and max(b - a, d - c) >= minimo:
            salida.append({
                "inicio_s": round(tiempo[min(c, len(tiempo) - 1)], 1),
                "solo_txt": b - a,
                "solo_segmentos": d - c,
            })
    return salida


def comprobar_estructura(indice: dict[str, Any]) -> list[str]:
    errores: list[str] = []
    if indice.get("esquema") != "fec.indice.v1":
        errores.append("esquema desconocido")
    vistos: set[str] = set()
    for ep in indice["episodios"]:
        v = ep["video_id"]
        if v in vistos:
            errores.append(f"{v}: repetido")
        vistos.add(v)
        if ep["decision"] not in DECISIONES or not ep["motivo"]:
            errores.append(f"{v}: decisión sin justificar")
        if set(ep["puntuacion"]) != CRITERIOS:
            errores.append(f"{v}: criterios incompletos")
        if any(p is not None and p not in (0, 1, 2) for p in ep["puntuacion"].values()):
            errores.append(f"{v}: puntuación fuera de 0-2")
        numeros = [p["parte"] for p in ep["partes"]]
        ordinales = [int(n) for n in numeros if n.isdigit()]
        if ordinales != list(range(1, len(ordinales) + 1)):
            errores.append(f"{v}: numeración con saltos {ordinales}")
        cola = [n for n in numeros if not n.isdigit()]
        if cola != [n for n in ("casi_final", "final", "bonus") if n in cola] or numeros != [str(n) for n in ordinales] + cola:
            errores.append(f"{v}: orden de partes inválido")
        anterior = -1.0
        for p in ep["partes"]:
            pid = f"{v}/{p['parte']}"
            if not p["marcador_segmentos"] and not p["marcador_txt"]:
                errores.append(f"{pid}: sin evidencia en ninguna fuente")
            if p["funcion_titulo"] not in FUNCIONES or p["relacion_con_pendiente"] not in RELACIONES:
                errores.append(f"{pid}: categoría desconocida")
            if p["puente"]["tipo"] not in PUENTES or not p["puente"]["pendiente"]:
                errores.append(f"{pid}: puente incompleto")
            if not p["primer_cambio"]["descripcion"]:
                errores.append(f"{pid}: falta el primer cambio")
            if not ep["fuentes"]["segmentos"]:
                continue
            if p["marcador_segmentos"]:
                t = p["marcador_segmentos"]["inicio_s"]
            elif p.get("intervalo_inferido_s"):
                t = p["intervalo_inferido_s"][0]
            else:
                errores.append(f"{pid}: sin tiempo ni intervalo inferido")
                continue
            if t <= anterior:
                errores.append(f"{pid}: tiempo no creciente")
            anterior = t
            if "inicio_s" in p["puente"] and p["puente"]["inicio_s"] > t:
                errores.append(f"{pid}: la pregunta pendiente es posterior al corte")
            if p["primer_cambio"]["inicio_s"] < t:
                errores.append(f"{pid}: el primer cambio es anterior al corte")
    return errores


def esta_obsoleto(ep: dict[str, Any], raiz: Path) -> bool:
    base = _carpeta(raiz, ep["video_id"])
    for clave, nombre in (("txt", "transcript.txt"), ("segmentos", "transcript_segments.jsonl")):
        fuente, ruta = ep["fuentes"][clave], base / nombre
        if fuente is None:
            if ruta.exists():
                return True  # aparecieron segmentos que antes no había
        elif not ruta.is_file() or hashlib.sha256(ruta.read_bytes()).hexdigest() != fuente["sha256"]:
            return True
    return False


def comprobar_anclas(ep: dict[str, Any], raiz: Path) -> list[str]:
    """El índice debe registrar exactamente los rótulos presentes en cada fuente, ni uno más ni uno menos."""
    errores: list[str] = []
    v = ep["video_id"]
    texto, segmentos = leer_texto(raiz, v), leer_segmentos(raiz, v)
    esperado_txt = {p["parte"]: p["marcador_txt"]["posicion"] for p in ep["partes"] if p["marcador_txt"]}
    if rotulos_en_texto(texto) != esperado_txt:
        errores.append(f"{v}: TXT {rotulos_en_texto(texto)} != índice {esperado_txt}")
    if segmentos is None:
        return errores
    esperado = {p["parte"]: p["marcador_segmentos"]["indice"] for p in ep["partes"] if p["marcador_segmentos"]}
    if rotulos_en_segmentos(segmentos) != esperado:
        errores.append(f"{v}: segmentos {rotulos_en_segmentos(segmentos)} != índice {esperado}")
    for p in ep["partes"]:
        for ancla in (p["marcador_segmentos"], p["puente"], p["primer_cambio"]):
            if ancla and "indice" in ancla and abs(segmentos[ancla["indice"]]["start_seconds"] - ancla["inicio_s"]) > 0.06:
                errores.append(f"{v}/{p['parte']}: tiempo distinto en el segmento {ancla['indice']}")
    ap = ep["apertura"]
    for campo, t in zip(("indice_pregunta_o_promesa", "indice_retoma", "indice_respuesta"), ap["segundos"]):
        if abs(segmentos[ap[campo]]["start_seconds"] - t) > 0.06:
            errores.append(f"{v}: {campo} no coincide")
    return errores


def tramos(ep: dict[str, Any]) -> list[tuple[str, float, float]]:
    """(parte, inicio, fin) en segundos, con la apertura incluida. Un rótulo inferido usa el fin de su hueco."""
    fin = ep["fuentes"]["cobertura"]["segmentos_hasta_s"]
    cortes = [("apertura", 0.0)]
    for p in ep["partes"]:
        m = p["marcador_segmentos"]
        cortes.append((p["parte"], m["inicio_s"] if m else p["intervalo_inferido_s"][1]))
    return [(n, a, b) for (n, a), b in zip(cortes, [c[1] for c in cortes[1:]] + [fin])]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--estricto", action="store_true")
    ap.add_argument("--metricas", action="store_true")
    ap.add_argument("--integridad", action="store_true")
    ap.add_argument("--raiz", type=Path, default=RAIZ)
    args = ap.parse_args(argv)
    indice = json.loads(INDICE.read_text(encoding="utf-8"))
    errores = comprobar_estructura(indice)
    obsoletos = []
    for ep in indice["episodios"]:
        if esta_obsoleto(ep, args.raiz):
            obsoletos.append(ep["video_id"])
            continue
        errores += comprobar_anclas(ep, args.raiz)
        if ep["fuentes"]["segmentos"] and args.metricas:
            print(ep["video_id"], ep["titulo_video"])
            for n, a, b in tramos(ep):
                print(f"  {n:<11}{a:7.1f} → {b:7.1f}  {b - a:6.1f} s  {(b - a) / tramos(ep)[-1][2]:5.1%}")
        if ep["fuentes"]["segmentos"] and args.integridad:
            print(ep["video_id"], json.dumps(cobertura(args.raiz, ep["video_id"]), ensure_ascii=False))
            for o in omisiones(args.raiz, ep["video_id"]):
                print("  ", o)
    for v in obsoletos:
        print("OBSOLETO", v, "· la transcripción cambió; revisar el índice")
    for e in errores:
        print("ERROR", e)
    print(f"{len(indice['episodios'])} episodios, {len(errores)} errores, {len(obsoletos)} obsoletos")
    return 1 if errores or (args.estricto and obsoletos) else 0


if __name__ == "__main__":
    sys.exit(main())

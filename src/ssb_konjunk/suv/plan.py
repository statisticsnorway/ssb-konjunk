"""Leser og validerer en utsendingsplan skrevet som JSON.

Uten webskjemaet er dette det eneste stedet planen kontrolleres, så
reglene som før lå i server.py ligger nå her. En plan med feil gir
PlanFeil og sendes aldri videre. Advarsler (helg, røde dager) stopper
ingenting, men følger med i Config.advarsler.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from dataclasses import field
from datetime import date
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Any

DATOFORMAT = "%d.%m.%Y"

# Malen respondenten kopierer og fyller ut.
EKSEMPEL_PLAN = Path(__file__).with_name("eksempel_plan.json")

# Feltnavnene i JSON-filen. Dette er den eneste definisjonen.
FELT: list[str] = [
    "Vedtak opplysningsplikt",
    "Informasjon om skjema",
    "Hovedutsending skjema",
    "Hovedutsending skjema - svarfrist",
    "Påminnelse",
    "Vedtak om tvangsmulkt",
    "Vedtak om tvangsmulkt - svarfrist",
    "Oversending SI",
]

# (tidligere, senere, melding) — indekser inn i FELT
REKKEFOLGE: list[tuple[int, int, str]] = [
    (0, 2, "Vedtak om opplysningsplikt kan ikke komme etter hovedutsendingen"),
    (2, 3, "Svarfristen kan ikke være før skjemaet sendes ut"),
    (3, 4, "Påminnelsen må komme etter svarfristen"),
    (4, 5, "Vedtak om tvangsmulkt må komme etter påminnelsen"),
    (5, 6, "Tvangsmulktfristen må komme etter vedtaket"),
    (6, 7, "Oversending til SI må komme etter tvangsmulktfristen"),
]


class PlanFeil(ValueError):
    """Planen har feil som gjør at den ikke kan sendes."""

    def __init__(self, feil: list[str], kilde: str = "planen") -> None:
        """Lag feilen.

        Args:
            feil: Én melding per feil i planen.
            kilde: Filnavn eller beskrivelse som vises i meldingen.
        """
        self.feil = feil
        super().__init__(f"{kilde} har {len(feil)} feil:\n  - " + "\n  - ".join(feil))


@dataclass
class Config:
    """En validert utsendingsplan. Datoene er naive datetime kl. 00:00."""

    skjema_id: int
    delregister: int
    opplysningsplikt: datetime
    information_about_form: datetime
    form_send_date: datetime
    form_deadline: datetime
    reminder: datetime
    tvangsmulkt: datetime
    tvangsmulkt_deadline: datetime
    to_si: datetime
    advarsler: list[str] = field(default_factory=list, compare=False)

    @classmethod
    def from_json(cls, data: Any, kilde: str = "planen") -> Config:
        """Valider innholdet i en JSON-fil og lag en Config.

        Args:
            data: Innholdet slik json.load leser det.
            kilde: Filnavn som vises i feilmeldingen.

        Returns:
            Config med eventuelle advarsler i feltet advarsler.

        Raises:
            PlanFeil: Hvis planen har feil.
        """
        feil, advarsler, d = valider(data)
        if feil:
            raise PlanFeil(feil, kilde)
        return cls(
            skjema_id=d["skjema_id"],
            delregister=d["delregister"],
            opplysningsplikt=d["Vedtak opplysningsplikt"],
            information_about_form=d["Informasjon om skjema"],
            form_send_date=d["Hovedutsending skjema"],
            form_deadline=d["Hovedutsending skjema - svarfrist"],
            reminder=d["Påminnelse"],
            tvangsmulkt=d["Vedtak om tvangsmulkt"],
            tvangsmulkt_deadline=d["Vedtak om tvangsmulkt - svarfrist"],
            to_si=d["Oversending SI"],
            advarsler=advarsler,
        )


def load_config(path: str | Path) -> Config:
    """Les og valider en plan fra fil.

    Args:
        path: Sti til JSON-filen.

    Returns:
        Den validerte planen.

    Raises:
        PlanFeil: Hvis filen ikke er gyldig JSON eller planen har feil.
    """
    path = Path(path)
    try:
        with path.open(encoding="utf-8") as f:
            data = json.load(f)
    except json.JSONDecodeError as exc:
        raise PlanFeil(
            [f"Ikke gyldig JSON (linje {exc.lineno}, kolonne {exc.colno}): {exc.msg}"],
            str(path),
        ) from exc
    return Config.from_json(data, kilde=str(path))


# ── Validering ─────────────────────────────────────────────────────────


def _positivt_heltall(verdi: Any) -> int | None:
    """Godtar int eller tallstreng. Avviser bool, flyttall og søppel."""
    if isinstance(verdi, bool):
        return None
    if isinstance(verdi, int):
        return verdi if verdi > 0 else None
    if isinstance(verdi, str) and verdi.strip().isdigit():
        n = int(verdi.strip())
        return n if n > 0 else None
    return None


def valider(data: Any) -> tuple[list[str], list[str], dict[str, Any]]:
    """Kontroller en plan uten å stoppe på første feil.

    Args:
        data: Innholdet slik json.load leser det.

    Returns:
        (feil, advarsler, rensede verdier). Datoene blir datetime.
    """
    feil: list[str] = []
    advarsler: list[str] = []
    if not isinstance(data, dict):
        return (["Forventet et JSON-objekt ({ ... })"], [], {})

    rein: dict[str, Any] = {}
    for navn in ("skjema_id", "delregister"):
        n = _positivt_heltall(data.get(navn))
        if n is None:
            feil.append(f"{navn} mangler eller er ikke et positivt heltall")
        else:
            rein[navn] = n

    for nokkel in FELT:
        raa = data.get(nokkel)
        if raa is None:
            feil.append(f"«{nokkel}» mangler")
        elif not isinstance(raa, str):
            feil.append(f'«{nokkel}» må være en tekst, for eksempel "01.11.2026"')
        else:
            try:
                rein[nokkel] = datetime.strptime(raa.strip(), DATOFORMAT)
            except ValueError:
                feil.append(
                    f"«{nokkel}»: '{raa}' er ikke en gyldig dato på formen dd.mm.åååå"
                )

    if ukjente := set(data) - set(FELT) - {"skjema_id", "delregister"}:
        # Feil, ikke advarsel: et felt med skrivefeil i navnet skal ikke
        # forsvinne stille mens det riktige feltet rapporteres som manglende.
        feil.append(
            "Ukjente felt (skrivefeil i navnet?): " + ", ".join(sorted(ukjente))
        )

    for i, j, melding in REKKEFOLGE:
        a, b = rein.get(FELT[i]), rein.get(FELT[j])
        if a and b and b < a:
            feil.append(melding)

    info, hoved = rein.get(FELT[1]), rein.get(FELT[2])
    if info and hoved and info > hoved:
        advarsler.append("Informasjon om skjema kommer etter hovedutsendingen")

    for nokkel in FELT:
        if (d := rein.get(nokkel)) and (m := merknad(d.date())):
            advarsler.append(f"«{nokkel}» faller på {m} ({d.strftime(DATOFORMAT)})")

    return feil, advarsler, rein


# ── Røde dager ─────────────────────────────────────────────────────────


def paaskedag(aar: int) -> date:
    """Første påskedag etter anonym gregoriansk algoritme.

    Args:
        aar: Årstallet.

    Returns:
        Datoen for første påskedag.
    """
    a = aar % 19
    b, c = divmod(aar, 100)
    d, e = divmod(b, 4)
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = divmod(c, 4)
    ell = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * ell) // 451
    maaned = (h + ell - 7 * m + 114) // 31
    dag = ((h + ell - 7 * m + 114) % 31) + 1
    return date(aar, maaned, dag)


def roede_dager(aar: int) -> dict[date, str]:
    """Norske helligdager i et år.

    Args:
        aar: Årstallet.

    Returns:
        Dato -> navn på helligdagen.
    """
    p = paaskedag(aar)
    return {
        date(aar, 1, 1): "1. nyttårsdag",
        p - timedelta(days=3): "skjærtorsdag",
        p - timedelta(days=2): "langfredag",
        p: "1. påskedag",
        p + timedelta(days=1): "2. påskedag",
        date(aar, 5, 1): "1. mai",
        date(aar, 5, 17): "17. mai",
        p + timedelta(days=39): "Kristi himmelfartsdag",
        p + timedelta(days=49): "1. pinsedag",
        p + timedelta(days=50): "2. pinsedag",
        date(aar, 12, 25): "1. juledag",
        date(aar, 12, 26): "2. juledag",
    }


HALVDAGER = {(12, 24): "julaften", (12, 31): "nyttårsaften"}


def merknad(d: date) -> str | None:
    """Si om en dato er helg, helligdag eller jul-/nyttårsaften.

    Args:
        d: Datoen som sjekkes.

    Returns:
        Navnet på dagen, eller None for en vanlig arbeidsdag.
    """
    if d.weekday() >= 5:
        return "helg"
    if (rd := roede_dager(d.year).get(d)) is not None:
        return rd
    return HALVDAGER.get((d.month, d.day))

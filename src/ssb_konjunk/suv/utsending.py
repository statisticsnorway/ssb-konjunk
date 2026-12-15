"""Sender en utsendingsplan til SUV.

Brukes som funksjon:

    from ssb_konjunk.suv import send_utsendingsplan
    send_utsendingsplan("planer/min_plan.json")                 # tørrkjøring
    send_utsendingsplan("planer/min_plan.json", dry_run=False)  # sender

eller fra terminalen:

    python -m ssb_konjunk.suv planer/min_plan.json            # tørrkjøring
    python -m ssb_konjunk.suv planer/min_plan.json --send     # sender

Standard er tørrkjøring. Da gjøres bare lesekall mot SUV, og ingenting
opprettes eller endres. Løpet ender i vedtak om tvangsmulkt og oversending
til Statens innkrevingssentral, så det skal være et bevisst valg å sende.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable
from dataclasses import dataclass
from dataclasses import field
from datetime import datetime
from pathlib import Path
from typing import Any

from ssb_konjunk.suv.plan import DATOFORMAT
from ssb_konjunk.suv.plan import Config
from ssb_konjunk.suv.plan import PlanFeil
from ssb_konjunk.suv.plan import load_config

# utsendingstype_navn slik SUV-API-et kaller dem → felt i Config.
# NB: «Vedtak tvangsmulkt» er overtatt fra det gamle skriptet og er ikke
# bekreftet mot API-et (JSON-filen sier «Vedtak om tvangsmulkt»).
# Forhåndssjekken under stopper kjøringen før noe skrives hvis et navn
# ikke finnes, så en skrivefeil her gir en tydelig feil, ikke en
# halvkonfigurert pulje.
UTSENDINGSTYPER: dict[str, str] = {
    "Vedtak opplysningsplikt": "opplysningsplikt",
    "Informasjon om skjema": "information_about_form",
    "Påminnelse": "reminder",
    "Vedtak tvangsmulkt": "tvangsmulkt",
}


class SuvFeil(RuntimeError):
    """SUV svarte noe annet enn forventet. Kjøringen er stoppet."""


@dataclass
class Resultat:
    """Hva som ble gjort. Id-ene er None ved tørrkjøring."""

    dry_run: bool
    skjema_id: int
    periode_id: int | None = None
    pulje_id: int | None = None
    utsendinger: dict[str, int] = field(default_factory=dict)
    advarsler: list[str] = field(default_factory=list)


def send_utsendingsplan(
    plan: str | Path | Config,
    *,
    dry_run: bool = True,
    client: Any = None,
    logg: Callable[[str], None] = print,
) -> Resultat:
    """Opprett ny periode i SUV og sett datoene fra planen.

    Args:
        plan: Sti til JSON-fil, eller en ferdig Config.
        dry_run: True (standard) gjør bare lesekall. False oppretter og endrer.
        client: SuvClient eller en stub med samme metoder. Lages hvis None.
        logg: Funksjon som tar imot fremdriftsmeldinger.

    Returns:
        Resultat med id-ene som ble opprettet eller endret.

    Raises:
        SuvFeil: Hvis SUV svarer uventet. Meldingen sier hva som er endret.
    """
    config = plan if isinstance(plan, Config) else load_config(plan)
    for adv in config.advarsler:
        logg(f"Advarsel: {adv}")

    if client is None:
        from dapla_suv_tools.suv_client import SuvClient

        # suppress_exceptions=False: feil fra API-et skal stoppe kjøringen,
        # ikke komme tilbake som en ordbok som ser ut som et svar.
        client = SuvClient(suppress_exceptions=False)

    res = Resultat(
        dry_run=dry_run, skjema_id=config.skjema_id, advarsler=list(config.advarsler)
    )

    # ── Forhåndssjekk (bare lesing) ────────────────────────────────────
    forrige = _siste_periode(client, config.skjema_id)
    logg(f"Siste eksisterende periode: {_periodenavn(forrige)} (id {forrige['id']})")
    _forhaandssjekk_navn(client, forrige["id"], logg)

    if dry_run:
        logg("")
        logg("TØRRKJØRING: ingenting er opprettet eller endret i SUV.")
        logg(f"Ved sending opprettes en ny periode etter {_periodenavn(forrige)} med:")
        logg(f"  delregister             {config.delregister}")
        logg(f"  altinn_tilgjengelig     {_d(config.form_send_date)}")
        logg(f"  altinn_svarfrist        {_d(config.form_deadline)}")
        logg(f"  tvangsmulkt_svarfrist   {_d(config.tvangsmulkt_deadline)}")
        logg(f"  send_si                 {_d(config.to_si)}")
        for navn, attr in UTSENDINGSTYPER.items():
            logg(f"  {navn:<24}{_d(getattr(config, attr))}")
        logg("Kjør med dry_run=False (eller --send) for å sende.")
        return res

    # ── Skriving ───────────────────────────────────────────────────────
    _sjekk_svar(
        client.create_new_periodes(periode_id=forrige["id"], num_new_periodes=1),
        "create_new_periodes",
    )

    ny = _siste_periode(client, config.skjema_id)
    if ny["id"] == forrige["id"]:
        # Uten denne sjekken ville resten av løpet skrevet over forrige periode.
        raise SuvFeil(
            "Ny periode ble ikke opprettet (siste periode er uendret). Ingenting mer er endret."
        )
    res.periode_id = ny["id"]
    logg(f"Opprettet periode {_periodenavn(ny)} (id {ny['id']})")

    _sjekk_svar(
        client.update_periode_by_id(periode_id=ny["id"], delreg_nr=config.delregister),
        "update_periode_by_id",
    )

    puljer = _sjekk_svar(
        client.get_pulje_by_periode_id(periode_id=ny["id"]), "get_pulje_by_periode_id"
    )
    if not isinstance(puljer, list) or len(puljer) != 1:
        raise SuvFeil(
            f"Forventet nøyaktig én pulje i ny periode {ny['id']}, fikk {_antall(puljer)}."
        )
    res.pulje_id = puljer[0]["id"]

    _sjekk_svar(
        client.update_pulje_by_id(
            pulje_id=res.pulje_id,
            altinn_svarfrist=config.form_deadline,
            altinn_tilgjengelig=config.form_send_date,
            tvangsmulkt_svarfrist=config.tvangsmulkt_deadline,
            send_si=config.to_si,
        ),
        "update_pulje_by_id",
    )
    logg(f"Oppdatert pulje {res.pulje_id}")

    utsendinger = _utsendinger_etter_navn(client, res.pulje_id)
    # Sjekk alle navn før første skriving, så vi ikke stopper halvveis.
    if mangler := [n for n in UTSENDINGSTYPER if n not in utsendinger]:
        raise SuvFeil(
            f"Pulje {res.pulje_id} mangler utsendingstype(r) {mangler}. "
            f"Finnes: {sorted(utsendinger)}. Ingen utsendinger er endret, "
            f"men periode {res.periode_id} og pulje {res.pulje_id} er opprettet/oppdatert."
        )

    for navn, attr in UTSENDINGSTYPER.items():
        uts_id = utsendinger[navn]["id"]
        _sjekk_svar(
            client.update_utsending_by_id(
                utsending_id=uts_id, altinn_uts_tidspunkt=getattr(config, attr)
            ),
            f"update_utsending_by_id ({navn})",
        )
        res.utsendinger[navn] = uts_id
        logg(f"  {navn:<24}{_d(getattr(config, attr))}  (utsending {uts_id})")

    logg("Ferdig.")
    return res


# ── Hjelpere ───────────────────────────────────────────────────────────


def _sjekk_svar(svar: Any, kall: str) -> Any:
    """Fanger feilordboken SuvClient gir hvis suppress_exceptions er på."""
    if isinstance(svar, dict) and "error" in svar:
        raise SuvFeil(f"{kall} feilet: {svar['error']}")
    return svar


def _siste_periode(client: Any, skjema_id: int) -> dict[str, Any]:
    perioder = _sjekk_svar(
        client.get_perioder_by_skjema_id(skjema_id=skjema_id),
        "get_perioder_by_skjema_id",
    )
    if not perioder:
        raise SuvFeil(f"Fant ingen perioder for skjema {skjema_id}. Feil skjema_id?")
    return max(perioder, key=lambda p: (p["periode_aar"], p["periode_nr"]))


def _utsendinger_etter_navn(client: Any, pulje_id: int) -> dict[str, dict[str, Any]]:
    svar = _sjekk_svar(
        client.get_utsending_by_pulje_id(pulje_id=pulje_id), "get_utsending_by_pulje_id"
    )
    return {u["utsendingstype_navn"]: u for u in svar}


def _forhaandssjekk_navn(
    client: Any, periode_id: int, logg: Callable[[str], None]
) -> None:
    """Sjekk utsendingstypene i forrige periodes pulje før noe opprettes.

    Ny periode kopieres fra forrige, så navnene der er det beste vi kan
    sjekke mot uten å skrive noe.
    """
    puljer = _sjekk_svar(
        client.get_pulje_by_periode_id(periode_id=periode_id), "get_pulje_by_periode_id"
    )
    if not isinstance(puljer, list) or len(puljer) != 1:
        logg(
            f"Merk: forrige periode har {_antall(puljer)} puljer, så navnene sjekkes først etter opprettelse."
        )
        return
    finnes = _utsendinger_etter_navn(client, puljer[0]["id"])
    if mangler := [n for n in UTSENDINGSTYPER if n not in finnes]:
        raise SuvFeil(
            f"Utsendingstype(r) {mangler} finnes ikke i forrige periodes pulje. "
            f"Finnes: {sorted(finnes)}. Rett UTSENDINGSTYPER i ssb_konjunk/suv/utsending.py. Ingenting er endret."
        )
    logg("Forhåndssjekk OK: alle utsendingstyper finnes.")


def _periodenavn(p: dict[str, Any]) -> str:
    return f"{p['periode_aar']}-{p['periode_nr']}"


def _antall(x: Any) -> int | str:
    return len(x) if isinstance(x, list) else repr(x)


def _d(dt: datetime) -> str:
    return dt.strftime(DATOFORMAT)


# ── Kommandolinje ──────────────────────────────────────────────────────


def cli(argv: list[str] | None = None) -> int:
    """Kommandolinje for python -m ssb_konjunk.suv.

    Args:
        argv: Argumenter. None betyr sys.argv.

    Returns:
        0 ved suksess, 1 ved feil i planen, 2 hvis SUV-kjøringen stoppet.
    """
    p = argparse.ArgumentParser(description="Send en utsendingsplan (JSON) til SUV.")
    p.add_argument("plan", help="Sti til JSON-filen med planen")
    p.add_argument(
        "--send",
        action="store_true",
        help="Send faktisk. Uten dette er det tørrkjøring.",
    )
    p.add_argument(
        "--sjekk",
        action="store_true",
        help="Bare valider filen, ingen kontakt med SUV.",
    )
    a = p.parse_args(argv)

    try:
        config = load_config(a.plan)
    except (PlanFeil, OSError) as exc:
        print(exc, file=sys.stderr)
        return 1
    if a.sjekk:
        for adv in config.advarsler:
            print(f"Advarsel: {adv}")
        print(f"{a.plan} er gyldig.")
        return 0

    try:
        send_utsendingsplan(config, dry_run=not a.send)
    except SuvFeil as exc:
        print(f"STOPPET: {exc}", file=sys.stderr)
        return 2
    return 0

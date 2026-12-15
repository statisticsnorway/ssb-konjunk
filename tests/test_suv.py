"""Tester mot en stubbet SuvClient. Ingen av testene snakker med SUV."""

import json

import pytest

from ssb_konjunk.suv import EKSEMPEL_PLAN
from ssb_konjunk.suv import PlanFeil
from ssb_konjunk.suv import SuvFeil
from ssb_konjunk.suv import load_config
from ssb_konjunk.suv import send_utsendingsplan
from ssb_konjunk.suv.utsending import UTSENDINGSTYPER
from ssb_konjunk.suv.utsending import cli

EKSEMPEL = EKSEMPEL_PLAN
NAVN = list(UTSENDINGSTYPER)


class StubClient:
    """Etterligner de SuvClient-metodene utsending.py bruker, og logger skrivekall."""

    def __init__(self, navn=NAVN, opprett_virker=True, puljer_per_periode=1):
        """Lag en stub med én eksisterende periode."""
        self.perioder = [{"id": 10, "periode_aar": 2026, "periode_nr": 1}]
        self.navn = list(navn)
        self.opprett_virker = opprett_virker
        self.puljer_per_periode = puljer_per_periode
        self.skrivekall = []

    def get_perioder_by_skjema_id(self, *, skjema_id):
        return list(self.perioder)

    def get_pulje_by_periode_id(self, *, periode_id):
        return [{"id": periode_id * 100 + i} for i in range(self.puljer_per_periode)]

    def get_utsending_by_pulje_id(self, *, pulje_id):
        return [
            {"id": pulje_id * 10 + i, "utsendingstype_navn": n}
            for i, n in enumerate(self.navn)
        ]

    def create_new_periodes(self, *, periode_id, num_new_periodes):
        self.skrivekall.append(("create_new_periodes", periode_id))
        if self.opprett_virker:
            self.perioder.append({"id": 11, "periode_aar": 2026, "periode_nr": 2})
        return {"ok": True}

    def update_periode_by_id(self, **kw):
        self.skrivekall.append(("update_periode_by_id", kw))
        return {}

    def update_pulje_by_id(self, **kw):
        self.skrivekall.append(("update_pulje_by_id", kw))
        return {}

    def update_utsending_by_id(self, **kw):
        self.skrivekall.append(("update_utsending_by_id", kw))
        return {}


def stille(_):
    pass


def test_torrkjoring_skriver_ingenting():
    c = StubClient()
    res = send_utsendingsplan(EKSEMPEL, client=c, logg=stille)
    assert res.dry_run
    assert c.skrivekall == []


def test_full_kjoring_mot_stub():
    c = StubClient()
    res = send_utsendingsplan(EKSEMPEL, client=c, dry_run=False, logg=stille)
    assert res.periode_id == 11 and res.pulje_id == 1100
    navn = [k for k, _ in c.skrivekall]
    assert navn[:3] == [
        "create_new_periodes",
        "update_periode_by_id",
        "update_pulje_by_id",
    ]
    assert navn.count("update_utsending_by_id") == 4
    assert c.skrivekall[1][1] == {"periode_id": 11, "delreg_nr": 13701026}


def test_feil_utsendingsnavn_stopper_for_noe_skrives():
    c = StubClient(
        navn=[
            "Vedtak opplysningsplikt",
            "Informasjon om skjema",
            "Påminnelse",
            "Vedtak om tvangsmulkt",
        ]
    )
    with pytest.raises(SuvFeil, match="Vedtak tvangsmulkt"):
        send_utsendingsplan(EKSEMPEL, client=c, dry_run=False, logg=stille)
    assert c.skrivekall == []


def test_stopper_hvis_ny_periode_ikke_ble_opprettet():
    c = StubClient(opprett_virker=False)
    with pytest.raises(SuvFeil, match="ikke opprettet"):
        send_utsendingsplan(EKSEMPEL, client=c, dry_run=False, logg=stille)
    assert [k for k, _ in c.skrivekall] == ["create_new_periodes"]


def test_feilordbok_fra_suvclient_stopper():
    c = StubClient()
    c.update_pulje_by_id = lambda **kw: {
        "result": "An unexpected error occurred",
        "error": "403",
    }
    with pytest.raises(SuvFeil, match="update_pulje_by_id feilet"):
        send_utsendingsplan(EKSEMPEL, client=c, dry_run=False, logg=stille)
    assert not any(k == "update_utsending_by_id" for k, _ in c.skrivekall)


# ── Validering av håndskrevne filer ────────────────────────────────────


def _skriv(tmp_path, endring, fjern=()):
    data = json.loads(EKSEMPEL.read_text(encoding="utf-8"))
    data.update(endring)
    for k in fjern:
        del data[k]
    p = tmp_path / "plan.json"
    p.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    return p


def test_eksempelet_er_gyldig_men_gir_helgeadvarsel():
    cfg = load_config(EKSEMPEL)
    assert cfg.skjema_id == 212
    assert any("helg" in a for a in cfg.advarsler)  # 01.11.2026 er en søndag


def test_skrivefeil_i_feltnavn(tmp_path):
    p = _skriv(tmp_path, {"Paminnelse": "13.11.2026"}, fjern=["Påminnelse"])
    with pytest.raises(PlanFeil) as e:
        load_config(p)
    assert any("Paminnelse" in f for f in e.value.feil)
    assert any("«Påminnelse» mangler" in f for f in e.value.feil)


def test_feil_datoformat_og_rekkefolge(tmp_path):
    p = _skriv(tmp_path, {"Påminnelse": "2026-11-13", "Oversending SI": "01.11.2026"})
    with pytest.raises(PlanFeil) as e:
        load_config(p)
    assert any("dd.mm.åååå" in f for f in e.value.feil)
    assert any("Oversending til SI" in f for f in e.value.feil)


def test_ugyldig_json_gir_linjenummer(tmp_path):
    p = tmp_path / "plan.json"
    p.write_text('{"skjema_id": 212,\n "delregister": 1,,\n}', encoding="utf-8")
    with pytest.raises(PlanFeil, match="linje 2"):
        load_config(p)


def test_cli_sjekk(capsys):
    assert cli([str(EKSEMPEL), "--sjekk"]) == 0
    assert "er gyldig" in capsys.readouterr().out

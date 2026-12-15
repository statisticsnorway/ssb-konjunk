"""Kommandolinje: python -m ssb_konjunk.suv plan.json [--sjekk | --send]."""

from ssb_konjunk.suv.utsending import cli

raise SystemExit(cli())

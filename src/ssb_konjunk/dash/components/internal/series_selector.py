import uuid
from typing import Any

import polars as pl
from ssb_dash_components import Accordion
from ssb_dash_components import Checkbox

from dash import Patch
from dash import no_update
from dash import MATCH
from dash import Input
from dash import Output
from dash import State
from dash import callback
from dash import ctx
from dash import html

from .store import STORE_ID, DataSelection, GlobalState
from .loading_test import DatasetConfig


class SeriesSelector(html.Div):
    """The class handles its own global state.

    This is the state that is passed to components downstream.
    """

    class ids:
        """Generates standardized IDs for the SeriesSelector component."""

        @staticmethod
        def selector_container(aio_id: str) -> dict:
            """ID for the selector-container subcomponent."""
            return {
                "component": "SeriesSelector",
                "subcomponent": "selector-container",
                "aio_id": aio_id,
            }

        @staticmethod
        def checkbox(
            aio_id: str, path: str | Any, col: str | Any, dataset: str | Any
        ) -> dict:
            """ID for a checkbox subcomponent, with dataset and column context."""
            return {
                "component": "SeriesSelector",
                "subcomponent": "checkbox",
                "path": path,
                "aio_id": aio_id,
                "col": col,
                "dataset": dataset,
            }

    def __init__(
        self, datasets: dict[str, DatasetConfig], aio_id: None | str = None
    ) -> None:
        """Expects the datasets.

        Can provide an aio_id if necessary.
        """
        if aio_id is None:
            aio_id = str(uuid.uuid4())
        super().__init__(
            children=[
                html.Div(id=self.ids.selector_container(aio_id)),
            ]
        )

        @callback(
            Output(self.ids.selector_container(aio_id), "children"),
            # Input(self.ids.store(aio_id), "data"),
            Input(STORE_ID(aio_id), "data"),
        )
        def update_selector_view(selected: dict):
            # Renders the new series selector when selected files change
            # Uses stored state so users dont lose settings already entered
            state = GlobalState.from_dict(selected)

            children: list[Accordion] = []
            added = []
            for dataset, path, _, _ in state:
                if path is None:
                    continue

                # Loop does not create unique combinations of data, path so have make a guard.
                if (dataset, path) not in added:
                    added.append((dataset, path))
                else:
                    continue

                entry = state.selections[dataset].get(path) or {}
                schema = pl.read_parquet_schema(path)
                cols: list[Checkbox] = []
                numeric_cols = [
                    col for (col, val) in schema.items() if val.is_numeric()
                ]
                for num_col in numeric_cols:
                    checkbox_val = num_col in entry

                    # If only one series we automatically toogle this series
                    if len(numeric_cols) == 1:
                        checkbox_val = True

                    check_box_id = self.ids.checkbox(aio_id, path, num_col, dataset)

                    box = Checkbox(
                        label=num_col,
                        name=num_col,
                        value=checkbox_val,
                        id=check_box_id,
                    )
                    cols.append(box)

                children.append(Accordion(header=path.split("/")[-1], children=cols))
            return children

        @callback(
            # Output(self.ids.checkbox_store(aio_id, MATCH, MATCH, MATCH), "data"),
            Output(STORE_ID(aio_id), "data", allow_duplicate=True),
            Input(self.ids.checkbox(aio_id, MATCH, MATCH, MATCH), "value"),
            Input(self.ids.checkbox(aio_id, MATCH, MATCH, MATCH), "id"),
            # State(self.ids.checkbox_store(aio_id, MATCH, MATCH, MATCH), "data"),
            State(STORE_ID(aio_id), "data"),
            prevent_initial_call=True,
        )
        def update_checked(
            checked: bool,
            ids: dict[str, str],
            current_state: dict[str, str] | None,
            # files: list[dict[str, str]],
        ):
            # Reacts to inputs in settings and stores them in a store so the user
            # doesn't lose settings when they add another series.
            # print(checked, ids, current_state, files)
            triggered: None | dict = ctx.triggered_id

            patch = Patch()
            state = GlobalState.from_dict(current_state)

            dataset = ids.get("dataset")
            path = ids.get("path")
            col = ids.get("col")

            if not isinstance(triggered, dict):
                return no_update

            if ids["aio_id"] != triggered["aio_id"]:
                return no_update

            if (dataset is None) or (dataset != triggered["dataset"]):
                return no_update

            if (path is None) or (path != triggered["path"]):
                return no_update

            if (col is None) or (col != triggered["col"]):
                return no_update

            entry = state[dataset][path]

            if checked and (col not in entry):
                patch[dataset][path][col] = DataSelection(
                    dataset=dataset, path=path, col=col
                ).to_dict()
                return patch

            if (col in entry) and (not checked):
                del patch[dataset][path][col]
                return patch

            return no_update

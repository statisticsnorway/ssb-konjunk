import uuid
from collections.abc import Iterator
from itertools import cycle
from itertools import product
from typing import Any
from typing import Literal

import plotly.graph_objects as go
import polars as pl

from ssb_dash_components import Button

from dash import Input, clientside_callback, no_update
from dash import Output
from dash import State
from dash import callback
from dash import dcc
from dash import html

from .data_source import GenVisData
from .loading_test import DatasetConfig
from .store import STORE_ID
from .store import GlobalState

GRAPH_COLORS = [
    "#1A9D49",
    "#075745",
    "#1D9DE2",
    "#0F2080",
    "#C78800",
    "#471F00",
    "#C775A7",
    "#A3136C",
    "#909090",
    "#000000",
]


def dict_combinations(d: dict[str, Any]) -> Iterator[dict[str, Any]]:
    """Generates dicts with every possibility of both keys and values.

    If there are lists of values for the same kley, there will now be more dicts that have only one value, and one key.
    """
    keys = d.keys()
    values = d.values()

    for combination in product(*values):
        yield dict(zip(keys, combination, strict=True))


class GraphDisplay(html.Div):
    """The class handles its own global state.

    This is the state that is passed to components downstream.
    """

    class ids:
        """Generates standardized IDs for the GraphDisplay component."""

        @staticmethod
        def settings_store(aio_id: str) -> dict:
            """ID for the settings store subcomponent."""
            return {
                "component": "GraphDisplay",
                "subcomponent": "settings-store",
                "aio_id": aio_id,
            }

        @staticmethod
        def graph(aio_id: str) -> dict:
            """ID for the graph subcomponent."""
            return {
                "component": "GraphDisplay",
                "subcomponent": "graph",
                "aio_id": aio_id,
            }

        @staticmethod
        def graph_popout(aio_id: str) -> dict:
            """ID for the graph subcomponent."""
            return {
                "component": "GraphDisplay",
                "subcomponent": "graph_popout",
                "aio_id": aio_id,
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
                dcc.Store(data=[], id=self.ids.settings_store(aio_id)),
                html.Div(
                    children=[
                        html.Div(
                            children=[
                                html.Span("Floating Panel"),
                                html.Button(
                                    "×",
                                    id="close-btn",
                                    type="button",
                                    style={
                                        "background": "transparent",
                                        "border": "1px solid #00824D",
                                        "fontSize": "18px",
                                        "lineHeight": "1",
                                        "cursor": "pointer",
                                        "padding": "0 4px",
                                    },
                                ),
                            ],
                            style={
                                "border-bottom": "1px solid #00824D",
                                "width": "100%",
                                "display": "flex",
                                "alignItems": "center",
                                "justifyContent": "space-between",
                                "borderTopLeftRadius": "8px",
                                "borderTopRightRadius": "8px",
                                "cursor": "grab",
                                "userSelect": "none",
                                "flexShrink": 0,
                            },
                            id="popout-nav",
                        ),
                        html.Div(
                            dcc.Graph(
                                id=self.ids.graph_popout(aio_id), responsive=True
                            ),
                            id="popout-content",
                            style={
                                "height": "90%",
                            },
                        ),
                        html.Div(
                            id="resize-handle",
                            style={
                                "position": "absolute",
                                "right": "0",
                                "bottom": "0",
                                "width": "16px",
                                "height": "16px",
                                "cursor": "nwse-resize",
                                "background": (
                                    "linear-gradient(135deg, transparent 50%, rgba(0,0,0,0.6) 50%)"
                                ),
                                "borderBottomRightRadius": "8px",
                            },
                        ),
                    ],
                    id="floating-div",
                    style={
                        "position": "fixed",
                        "display": "none",
                        "top": "100px",
                        "left": "100px",
                        "width": "1080px",
                        "height": "540px",
                        "boxSizing": "border-box",  # Keeps padding inside width/height math
                        "padding": "20px",
                        "backgroundColor": "white",
                        "borderRadius": "8px",
                        "boxShadow": "0 4px 12px rgba(0,0,0,0.2)",
                        "cursor": "grab",
                        "userSelect": "none",
                        "overflow": "auto",
                        "zIndex": 1000,
                    },
                ),
                html.Div(
                    children=[
                        html.Div(Button("Popp ut", id="popout-main"), style={"padding-left": "40px"}),
                        dcc.Graph(id=self.ids.graph(aio_id), responsive=True),
                    ],
                    style={"width": "100%", "height": "70vh"},
                ),
            ]
        )

        clientside_callback(
            """
            function(id) {
        const el = document.getElementById(id);
        const topbar = document.getElementById("popout-nav");
        const handle = document.getElementById("resize-handle");
        if (!el || !topbar || !handle || el.dataset.draggableInitialized) {
            return window.dash_clientside.no_update;
        }
        el.dataset.draggableInitialized = "true";

        const minWidth = 140;
        const minHeight = 100;

        let isDragging = false;
        let isResizing = false;
        let offsetX = 0;
        let offsetY = 0;
        let startX = 0;
        let startY = 0;
        let startWidth = 0;
        let startHeight = 0;

        handle.addEventListener("mousedown", function(e) {
            e.stopPropagation();
            isResizing = true;
            startX = e.clientX;
            startY = e.clientY;
            const rect = el.getBoundingClientRect();
            startWidth = rect.width;
            startHeight = rect.height;
        });

        topbar.addEventListener("mousedown", function(e) {
            isDragging = true;
            const rect = el.getBoundingClientRect();
            offsetX = e.clientX - rect.left;
            offsetY = e.clientY - rect.top;
            topbar.style.cursor = "grabbing";
        });

        document.addEventListener("mousemove", function(e) {
            if (isResizing) {
                const newWidth = Math.max(minWidth, startWidth + (e.clientX - startX));
                const newHeight = Math.max(minHeight, startHeight + (e.clientY - startY));
                el.style.width = newWidth + "px";
                el.style.height = newHeight + "px";
                return;
            }
            if (isDragging) {
                el.style.left = (e.clientX - offsetX) + "px";
                el.style.top = (e.clientY - offsetY) + "px";
            }
        });

        document.addEventListener("mouseup", function() {
            isResizing = false;
            if (isDragging) {
                isDragging = false;
                topbar.style.cursor = "grab";
            }
        });

        return window.dash_clientside.no_update;
    }
    """,
            Output("floating-div", "data-drag-init"),
            Input("floating-div", "id"),
        )

        @callback(
            Output(self.ids.graph(aio_id), "figure"),
            Output(self.ids.graph_popout(aio_id), "figure"),
            # Input(self.ids.series_store(aio_id), "data"),
            Input(STORE_ID(aio_id), "data"),
            Input(self.ids.settings_store(aio_id), "data"),
            State(self.ids.graph(aio_id), "figure"),
        )
        def change_graph(
            # series_data: list[dict],
            current_state: dict,
            settings: dict[str, str | Literal["none", "discrete"]],
            old_fig: dict,
        ):
            state = GlobalState.from_dict(current_state)

            # Callback that updates the graph based on changed series settings or
            # graph settings
            base_year: str | None = settings.get("base_year")
            convert_method: Literal["none", "discrete"] = settings.get(
                "convert", "none"
            )  # type: ignore
            fig = go.Figure()
            fig.update_layout(
                template="simple_white",
                title="Graf",
                autosize=True,
            )

            # Cycle for colors to alternative between allowed colors
            GRAPH_CYCLE = cycle(GRAPH_COLORS)

            # if series_data is None:
            #    return fig

            series = {}
            for dataset, path, col, data_settings in state:
                if (
                    (data_settings is None)
                    or (path is None)
                    or (dataset is None)
                    or (col is None)
                ):
                    continue

                # Aggregation settings are optional
                convert_function = data_settings.aggregation
                if convert_function == "":
                    convert_function = None

                # Shortens filepaths for displaying
                short_filename = "/".join(path.split("/")[-2:])
                dataset_config = datasets[dataset]
                dataset_wrapper = GenVisData(
                    path, dataset_config.index_col, dataset_config.index_pattern
                )

                data = dataset_wrapper.data

                if dataset_config.groupby_col is None:
                    groupby_combinations: list[dict[str, Any]] = [{}]
                else:
                    groupby_settings: dict[str, list[str]] = (
                        data_settings.groupby_settings
                    )
                    if any(v is None for _, v in groupby_settings.items()) or (
                        len(groupby_settings) == 0
                    ):
                        groupby_combinations = []
                    else:
                        groupby_combinations = list(dict_combinations(groupby_settings))

                for combination in groupby_combinations:
                    subset = data.clone()
                    for key, value in combination.items():
                        subset = subset.filter(pl.col(key) == value)

                    if (base_year is not None) and (convert_method != "none"):
                        agg_type = dataset_config.agg_type
                        if agg_type is None:
                            agg_type = dataset_config.agg_type_by_col
                        if agg_type is None:
                            agg_type = {}

                        subset = dataset_wrapper.set_base_year(
                            subset,
                            base_year.split("-")[0],
                            col,
                            list(combination.keys()),
                            convert_method,
                            agg_type,
                        )
                    if convert_function is not None:
                        if convert_function == "pct":
                            subset = subset.with_columns(pl.col(col).pct_change())
                        elif convert_function == "ypct":
                            subset = subset.with_columns(pl.col(col).pct_change(12))
                        else:
                            raise NotImplementedError(
                                f"Convert function {convert_function} is not supported"
                            )
                    comb_names = [f"{k}: {v}" for k, v in combination.items()]
                    combination_name = " - ".join(comb_names)
                    series_name = f"{short_filename} - {col} - {combination_name}"

                    series[series_name] = {"data": subset, "col": col}

                for key, value in series.items():
                    fig.add_trace(
                        go.Scatter(
                            x=value["data"][dataset_config.index_col],
                            y=value["data"][value["col"]],
                            name=key,
                            line=dict(color=next(GRAPH_CYCLE)),
                            mode="lines",
                        )
                    )
            # Tries to keep the selected timerange between callbacks
            selected_time_config = {}
            try:
                selected_time_config["range"] = old_fig["layout"]["xaxis"]["range"]
                selected_time_config["autorange"] = old_fig["layout"]["xaxis"][
                    "autorange"
                ]
            except Exception:
                pass

            # Creates shortcuts for selecting timeframes
            fig.update_layout(
                xaxis=dict(
                    rangeselector=dict(
                        buttons=list(
                            [
                                dict(
                                    count=1,
                                    label="1m",
                                    step="month",
                                    stepmode="backward",
                                ),
                                dict(
                                    count=6,
                                    label="6m",
                                    step="month",
                                    stepmode="backward",
                                ),
                                dict(
                                    count=1, label="YTD", step="year", stepmode="todate"
                                ),
                                dict(
                                    count=1,
                                    label="1y",
                                    step="year",
                                    stepmode="backward",
                                ),
                                dict(step="all"),
                            ]
                        )
                    ),
                    rangeslider=dict(visible=True),
                    type="date",
                    **selected_time_config,
                )
            )

            fig.update_layout(
                legend=dict(
                    orientation="h",
                    x=0.5,
                    y=-0.5,  # Adjust depending on x-axis title/labels
                    xanchor="center",
                    yanchor="top",
                )
            )
            return fig, fig

    @callback(
        Output("floating-div", "style", allow_duplicate=True),
        Input("popout-main", "n_clicks"),
        State("floating-div", "style"),
        prevent_initial_call=True,
    )
    def toogle_popout(n_clicks, current_style):
        if not n_clicks:
            return no_update

        style = dict(current_style or {})
        style["display"] = "block" if style.get("display") == "none" else "none"
        return style

    @callback(
        Output("floating-div", "style", allow_duplicate=True),
        Input("close-btn", "n_clicks"),
        State("floating-div", "style"),
        prevent_initial_call=True,
    )
    def toogle_popout_internal(n_clicks, current_style):
        if not n_clicks:
            return no_update

        style = dict(current_style or {})
        style["display"] = "block" if style.get("display") == "none" else "none"
        return style

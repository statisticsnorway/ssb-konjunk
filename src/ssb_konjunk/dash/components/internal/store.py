from typing import Any
from typing import Iterator
from collections import defaultdict
from dataclasses import asdict
from dataclasses import dataclass
from dataclasses import field


def STORE_ID(aio_id: str) -> dict:
    """ID for the tabs subcomponent."""
    return {
        "component": "GenVis",
        "aio_id": aio_id,
    }


@dataclass
class DataSelection:
    dataset: str | None = None
    path: str | None = None
    col: str | None = None
    aggregation: str | None = None
    groupby_settings: dict[str, list[str]] = field(default_factory=defaultdict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "DataSelection":
        return cls(**data)


type _GlobalState = dict[str, dict[str, dict[str, DataSelection]]]


@dataclass
class GlobalState:
    selections: _GlobalState = field(default_factory=dict)

    def __getitem__(self, key: str) -> dict[str, dict[str, DataSelection]]:
        return self.selections[key]

    def __contains__(self, key: str) -> bool:
        return key in self.selections

    def __iter__(
        self,
    ) -> Iterator[tuple[str, str | None, str | None, DataSelection | None]]:
        for dataset, paths in (self.selections or {}).items():
            if not paths:
                yield dataset, None, None, None
                continue
            for path, cols in paths.items():
                if not cols:
                    yield dataset, path, None, None
                    continue
                for col, item in cols.items():
                    yield dataset, path, col, item

    def get(self, key: str) -> dict[str, dict[str, DataSelection]] | None:
        return self.selections.get(key)

    def to_dict(self) -> dict[str, Any]:
        return {
            dataset: {
                path: {
                    column: selection.to_dict()
                    for column, selection in (level3 or {}).items()
                }
                for path, level3 in level2.items()
            }
            for dataset, level2 in self.selections.items()
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> "GlobalState":
        return cls(
            selections={
                a: {
                    b: {
                        c: DataSelection.from_dict(selection)
                        for c, selection in (level3 or {}).items()
                    }
                    for b, level3 in level2.items()
                }
                for a, level2 in (data or {}).items()
            }
        )

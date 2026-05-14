import csv
import os
from typing import Iterator, List, Optional, Tuple, Mapping


DEFAULT_MOSAIC_CSV = os.path.expanduser(
    "~/.cache/kagglehub/datasets/wardac/applicationlayer-ddos-dataset/versions/1/train_mosaic.csv"
)


JSONValue = int | float | str | None


def _coerce(value: str) -> JSONValue:
    if value is None:
        return None
    s = value.strip()
    if s == "":
        return None
    try:
        return int(s)
    except ValueError:
        pass
    try:
        return float(s)
    except ValueError:
        return s


def get_fields(csv_path: Optional[str] = None) -> List[str]:
    path = csv_path or DEFAULT_MOSAIC_CSV
    with open(path, newline="") as f:
        reader = csv.reader(f)
        header = next(reader)
    return header


def iter_rows(csv_path: Optional[str] = None, limit: Optional[int] = None) -> Iterator[Mapping[str, JSONValue]]:
    path = csv_path or DEFAULT_MOSAIC_CSV
    with open(path, newline="") as f:
        reader = csv.DictReader(f)
        count = 0
        for row in reader:
            parsed: dict[str, JSONValue] = {k: _coerce(v) for k, v in row.items()}
            yield parsed
            count += 1
            if limit is not None and count >= limit:
                break


def load(csv_path: Optional[str] = None, limit: Optional[int] = None) -> List[Mapping[str, JSONValue]]:
    return list(iter_rows(csv_path=csv_path, limit=limit))


def iter_features_and_label(
    csv_path: Optional[str] = None,
    label_field: str = "Label",
    limit: Optional[int] = None,
) -> Iterator[Tuple[Mapping[str, JSONValue], JSONValue]]:
    for row in iter_rows(csv_path=csv_path, limit=limit):
        label = row.get(label_field)  # type: ignore[assignment]
        features: dict[str, JSONValue] = {k: v for k, v in row.items() if k != label_field}
        yield features, label


class MosaicDataset:

    def __init__(self, csv_path: Optional[str] = None):
        self.csv_path = csv_path or DEFAULT_MOSAIC_CSV

    @property
    def fields(self) -> List[str]:
        return get_fields(self.csv_path)

    def iter_rows(self, limit: Optional[int] = None) -> Iterator[Mapping[str, JSONValue]]:
        return iter_rows(self.csv_path, limit=limit)

    def iter_features_and_label(
        self, label_field: str = "Label", limit: Optional[int] = None
    ) -> Iterator[Tuple[Mapping[str, JSONValue], JSONValue]]:
        return iter_features_and_label(self.csv_path, label_field=label_field, limit=limit)

    def load(self, limit: Optional[int] = None) -> List[Mapping[str, JSONValue]]:
        return load(self.csv_path, limit=limit)

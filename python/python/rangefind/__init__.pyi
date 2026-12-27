import os
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple, Union

__version__: str
PathLike = Union[str, os.PathLike[str]]
Fetcher = Callable[[str, List[Tuple[int, int]]], Optional[List[bytes]]]

class Index:
    source: str
    def __enter__(self) -> "Index": ...
    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None: ...
    def close(self) -> None: ...
    def call(self, method: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]: ...
    def info(self) -> Dict[str, Any]: ...
    def search(
        self,
        q: str = "",
        *,
        page: int = 1,
        size: int = 10,
        filters: Optional[Dict[str, Any]] = None,
        sort: Optional[Dict[str, Any]] = None,
        geo: Optional[Dict[str, Any]] = None,
        vector: Optional[Iterable[float]] = None,
        vector_field: Optional[str] = None,
        nprobe: Optional[int] = None,
        refine: Optional[bool] = None,
        highlight: Optional[bool] = None,
        typo: Optional[bool] = None,
        shards: Optional[Sequence[str]] = None,
        include_results: bool = True,
    ) -> Dict[str, Any]: ...
    def vector_search(
        self,
        field: str,
        vector: Iterable[float],
        *,
        k: int = 10,
        nprobe: Optional[int] = None,
        refine: Optional[bool] = None,
        filters: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]: ...
    def suggest(
        self,
        q: str,
        *,
        size: int = 10,
        hydrate: bool = False,
        filters: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]: ...
    def count(
        self,
        q: str = "",
        *,
        filters: Optional[Dict[str, Any]] = None,
        geo: Optional[Dict[str, Any]] = None,
        shards: Optional[Sequence[str]] = None,
    ) -> Dict[str, Any]: ...
    def geo_contains(
        self,
        lat: float,
        lon: float,
        *,
        layers: Optional[Sequence[str]] = None,
    ) -> Dict[str, Any]: ...
    def geo_intersects(
        self,
        min_lat: float,
        min_lon: float,
        max_lat: float,
        max_lon: float,
        *,
        layers: Optional[Sequence[str]] = None,
    ) -> Dict[str, Any]: ...
    def osm_search(
        self,
        q: str = "",
        *,
        near: Optional[Dict[str, float]] = None,
        box: Optional[Dict[str, float]] = None,
        radius_meters: Optional[float] = None,
        page: int = 1,
        size: int = 10,
        filters: Optional[Dict[str, Any]] = None,
        shards: Optional[Sequence[str]] = None,
    ) -> Dict[str, Any]: ...
    def osm_reverse(
        self,
        lat: float,
        lon: float,
        *,
        radius_meters: Optional[float] = None,
        size: int = 10,
        filters: Optional[Dict[str, Any]] = None,
        shards: Optional[Sequence[str]] = None,
    ) -> Dict[str, Any]: ...

def open(
    source: PathLike,
    *,
    cache_budget_bytes: Optional[int] = None,
    timeout: float = 30.0,
    allow_redirects: bool = False,
    fetcher: Optional[Fetcher] = None,
) -> Index: ...
def build(
    input_or_docs: Union[PathLike, Iterable[Dict[str, Any]]],
    output: PathLike,
    *,
    config: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]: ...
def build_html(
    input_dir: PathLike,
    output: PathLike,
    *,
    config: Optional[Dict[str, Any]] = None,
    base_url: str = "/",
    exclude: Optional[Sequence[str]] = None,
    cache: Optional[PathLike] = None,
) -> Dict[str, Any]: ...
def build_polygons(
    inputs: Union[Dict[str, PathLike], Sequence[Tuple[str, PathLike]]],
    output: PathLike,
    *,
    leaf_size: int = 32,
    branch_size: int = 32,
    scale: int = 100000,
) -> Dict[str, Any]: ...

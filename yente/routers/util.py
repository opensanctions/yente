from functools import cache
from typing import Annotated

from fastapi import Depends, HTTPException, Path, Query
from nomenklatura.matching import (
    LogicV1,
    NameMatcher,
    NameQualifiedMatcher,
    OFACMatcher,
    RegressionV1,
    ScoringAlgorithm,
)
from nomenklatura.matching.logic_v2.model import LogicV2

from yente import settings
from yente.data import get_available_catalog
from yente.data.dataset import Dataset
from yente.provider import SearchProvider, get_provider

ProviderDep = Annotated[SearchProvider, Depends(get_provider)]

ENABLED_ALGORITHMS: list[type[ScoringAlgorithm]] = [
    LogicV2,
    OFACMatcher,
    NameMatcher,
    NameQualifiedMatcher,
    LogicV1,
    RegressionV1,
]

DatasetPath = Annotated[
    str,
    Path(
        description="Data source or collection name to scope the query to.",
        examples=["default"],
    ),
]
PrefixQuery = Annotated[str, Query(min_length=0, description="Search prefix")]
TS_PATTERN = r"^\d{4}-\d{2}-\d{2}(T\d{2}(:\d{2}(:\d{2})?)?)?$"
ALGO_LIST = ", ".join([a.NAME for a in ENABLED_ALGORITHMS])
ALGO_HELP = f'Scoring algorithm to use, currently "best" is defined as {settings.BEST_ALGORITHM}, options: {ALGO_LIST}'

# Ensure that all hidden algorithms are valid
assert all(
    algo in [a.NAME for a in ENABLED_ALGORITHMS] for algo in settings.HIDDEN_ALGORITHMS
), "Invalid algorithm name in YENTE_HIDDEN_ALGORITHMS"


@cache
def find_algorithm(name: str) -> type[ScoringAlgorithm] | None:
    """Return the scoring algorithm class with the given name, if there is one."""
    name_clean = name.lower().strip()
    if name_clean == "best":
        name_clean = settings.BEST_ALGORITHM
    for a in ENABLED_ALGORITHMS:
        if a.NAME.lower() == name_clean:
            return a
    return None


def get_algorithm_by_name(name: str) -> type[ScoringAlgorithm]:
    """Return the scoring algorithm class with the given name
    or raise an HTTP 400."""
    algorithm = find_algorithm(name)
    if algorithm is None:
        raise HTTPException(400, detail=f"Invalid algorithm: {name}")
    return algorithm


async def get_dataset(name: str) -> Dataset:
    catalog = await get_available_catalog()
    dataset = catalog.get(name)
    if dataset is None:
        raise HTTPException(404, detail="No such dataset.")
    return dataset

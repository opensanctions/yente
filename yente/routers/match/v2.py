import time
from typing import Annotated, Any

from fastapi import APIRouter, Body, Depends, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.openapi.models import Example
from followthemoney import model
from followthemoney.dataset import (
    DatasetQuery,
    parse_query,
    validate_query,
)
from followthemoney.exc import InvalidDatasetQuery
from nomenklatura.matching.types import (
    HeuristicAlgorithm,
    ScoringAlgorithm,
    ScoringConfig,
)
from pydantic_core import ErrorDetails

from yente import settings
from yente.data.common import EntityExample, ErrorResponse, ScoredEntity, TotalSpec
from yente.data.match_v2 import (
    EntityMatches,
    EntityMatchQuery,
    MatcherOptions,
    QueryEntity,
    SearchedDataset,
    ValidationErrorResponse,
)
from yente.logs import get_logger
from yente.provider import SearchProvider
from yente.provider.exc import SearchProviderUnavailableError
from yente.routers.match import (
    build_match_query,
    candidate_count,
    search_candidates,
)
from yente.routers.util import ProviderDep, find_algorithm
from yente.scoring import score_results
from yente.search.indexed_catalog import (
    SEARCHED_INDICES_AGGREGATION,
    AmbiguousDatasetsError,
    DatasetsNotIndexedError,
    IndexedCatalog,
    get_indexed_catalog,
    searched_indices,
)
from yente.search.queries import FilterSpec
from yente.search.search import result_entities

log = get_logger(__name__)
router = APIRouter(prefix="/v2")

# How many times a search is repeated when an index joins the alias while a
# request is served, before the request fails.
MAX_SEARCH_REPEATS = 2

# How old the indexed catalog must be before a query selecting datasets not
# indexed yet rebuilds it, to check whether they've been indexed since.
NOT_INDEXED_REBUILD_SECONDS = 5

QUERY_PERSON = {
    "schema": "Person",
    "properties": {
        "name": ["John Doe"],
        "birthDate": ["1975-04-21"],
        "nationality": ["us"],
    },
}
# Request samples for the API docs.
MATCH_EXAMPLES: dict[str, Example] = {
    "defaults": {
        "summary": "Using the defaults",
        "description": (
            "Match a person against the default datasets, with the default "
            "algorithm, threshold and limit."
        ),
        "value": {"query": QUERY_PERSON},
    },
    "options": {
        "summary": "With filters and matcher options",
        "description": (
            "Match a company against everything in the `default` collection "
            "except PEP lists, changed since the start of 2026, with "
            "custom scoring."
        ),
        "value": {
            "query": {
                "schema": "Company",
                "properties": {
                    "name": ["Acme Trading Ltd"],
                    "jurisdiction": ["gb"],
                    "registrationNumber": ["01234567"],
                    "address": ["1 Example Street, London"],
                },
            },
            "threshold": 0.8,
            "limit": 10,
            "matcher": {
                "name": "logic-v2",
                "weights": {"address_match": 0.2},
                "config": {"nm_number_mismatch": 0.4},
            },
            "filters": {
                "datasets": "default & #list.sanction",
                "topics": ["sanction"],
                "changed_since": "2026-01-01",
                "exclude_entities": ["NK-abc123"],
            },
        },
    },
}


def no_query_params(request: Request) -> None:
    """All options go in the request body, so reject any in the query string."""
    errors = [
        ErrorDetails(
            type="extra_forbidden",
            loc=("query", name),
            msg="Extra inputs are not permitted; options go in the request body",
            input=value,
        )
        for name, value in request.query_params.multi_items()
    ]
    if errors:
        raise RequestValidationError(errors)


def check_query_entity(
    entity: QueryEntity, drop_invalid: bool
) -> tuple[QueryEntity, list[ErrorDetails]]:
    """Check the query entity against the FollowTheMoney model.

    Unknown properties and values that the property's type can't parse are
    errors. With drop_invalid, the invalid values are dropped instead, and returned as
    warnings. The entity is returned without the invalid values.
    If no valid values are left, the invalid values are treated as errors.
    """
    loc: tuple[str | int, ...] = ("body", "query")
    schema = model.get(entity.schema_)
    if schema is None or not (schema.matchable or schema.name == settings.BASE_SCHEMA):
        reason = "Unknown" if schema is None else "Non-matchable"
        error = ErrorDetails(
            type="invalid_schema",
            loc=(*loc, "schema"),
            msg=f"{reason} schema: {entity.schema_!r}",
            input=entity.schema_,
        )
        raise RequestValidationError([error])

    problems: list[ErrorDetails] = []  # warnings or errors
    properties: dict[str, list[str]] = {}
    for name, values in entity.properties.items():
        prop = schema.get(name)
        if prop is None:
            problems.append(
                ErrorDetails(
                    type="unknown_property",
                    loc=(*loc, "properties", name),
                    msg=f"Unknown property for {schema.name}: {name!r}",
                    input=values,
                )
            )
            continue
        for index, value in enumerate(values):
            # Clean the same way the query entity is built, so that values
            # like "Russia" for a country are accepted.
            if prop.type.clean_text(value, fuzzy=True, format=prop.format) is None:
                problems.append(
                    ErrorDetails(
                        type="invalid_value",
                        loc=(*loc, "properties", name, index),
                        msg=f"Invalid {prop.type.label.lower()} value: {value!r}",
                        input=value,
                    )
                )
            else:
                properties.setdefault(name, []).append(value)
    non_droppable = any(p["type"] != "invalid_value" for p in problems)
    if problems and (not drop_invalid or non_droppable or not properties):
        # Report every problem, not just the ones that can't be dropped.
        raise RequestValidationError(problems)
    checked = QueryEntity(schema=entity.schema_, properties=properties)
    return checked, problems


def parse_dataset_query(datasets: DatasetQuery) -> DatasetQuery:
    """The request's dataset query, parsed. In the parsed form, a string is a
    single dataset name or tag."""
    try:
        query = parse_query(datasets) if isinstance(datasets, str) else datasets
        validate_query(query)
    except InvalidDatasetQuery as exc:
        error = ErrorDetails(
            type="invalid_dataset_query",
            loc=("body", "filters", "datasets"),
            msg=f"Invalid dataset query: {exc}",
            input=datasets,
        )
        raise RequestValidationError([error])
    return query


def resolve_datasets(
    catalog: IndexedCatalog, query: DatasetQuery
) -> dict[str, set[str]]:
    """The names of the leaf datasets selected by a parsed dataset query, by
    index. A dataset that can't be queried is an error, including in
    settings.DEFAULT_DATASET.
    """
    try:
        return catalog.resolve(query)
    except InvalidDatasetQuery as exc:
        # The query is well-formed, so evaluating it only fails on an unknown
        # dataset.
        error = ErrorDetails(
            type="unknown_dataset",
            loc=("body", "filters", "datasets"),
            msg=str(exc),
            input=query,
        )
        raise RequestValidationError([error])
    except (AmbiguousDatasetsError, DatasetsNotIndexedError) as exc:
        raise HTTPException(status_code=503, detail=str(exc))


async def resolve_indexed_datasets(
    provider: SearchProvider,
    query: DatasetQuery,
    outdated: IndexedCatalog | None = None,
) -> tuple[IndexedCatalog, dict[str, set[str]]]:
    """The indexed catalog and the names of the leaf datasets a query selects
    in it, by index."""
    indexed = await get_indexed_catalog(provider, outdated)
    # A query selecting datasets not indexed yet fails before it searches, so
    # it can't find that an index containing them has since joined the alias.
    # The catalog is rebuilt instead, at most every NOT_INDEXED_REBUILD_SECONDS
    # while the datasets aren't indexed.
    age = time.monotonic() - indexed.built_at
    if indexed.awaits_indexing and age > NOT_INDEXED_REBUILD_SECONDS:
        try:
            indexed.resolve(query)
        except DatasetsNotIndexedError:
            indexed = await get_indexed_catalog(provider, outdated=indexed)
        except (InvalidDatasetQuery, AmbiguousDatasetsError):
            pass
    return indexed, resolve_datasets(indexed, query)


def get_matcher_algorithm(name: str) -> type[ScoringAlgorithm]:
    """The scoring algorithm named by matcher.name."""
    algorithm = find_algorithm(name)
    if algorithm is None:
        error = ErrorDetails(
            type="unknown_algorithm",
            loc=("body", "matcher", "name"),
            msg=f"Unknown algorithm: {name!r}",
            input=name,
        )
        raise RequestValidationError([error])
    return algorithm


def check_matcher_options(
    algorithm: type[ScoringAlgorithm], matcher: MatcherOptions
) -> None:
    """Check that the matcher's weights and config keys are ones the algorithm
    supports."""
    loc: tuple[str | int, ...] = ("body", "matcher")
    features: set[str] = set()
    if issubclass(algorithm, HeuristicAlgorithm):
        features = {f.name for f in algorithm.features}
    for name, weight in matcher.weights.items():
        if name not in features:
            error = ErrorDetails(
                type="unknown_weight",
                loc=(*loc, "weights", name),
                msg=f"Unknown feature for {algorithm.NAME}: {name!r}",
                input=weight,
            )
            raise RequestValidationError([error])
    for name, value in matcher.config.items():
        if name not in algorithm.CONFIG:
            error = ErrorDetails(
                type="unknown_config",
                loc=(*loc, "config", name),
                msg=f"Unknown configuration parameter for {algorithm.NAME}: {name!r}",
                input=value,
            )
            raise RequestValidationError([error])


@router.post(
    "/match",
    summary="Query by example matcher (v2)*",
    tags=["Matching"],
    response_model=EntityMatches,
    dependencies=[Depends(no_query_params)],
    responses={
        400: {"model": ErrorResponse, "description": "Invalid query"},
        422: {"model": ValidationErrorResponse, "description": "Invalid request"},
        500: {"model": ErrorResponse, "description": "Server error"},
        503: {
            "model": ErrorResponse,
            "description": "Temporarily unavailable, e.g. while the indexes "
            "change, or before the datasets the query needs are indexed. The "
            "request can be retried.",
        },
    },
)
async def match(
    provider: ProviderDep,
    match: Annotated[EntityMatchQuery, Body(openapi_examples=MATCH_EXAMPLES)],
) -> EntityMatches:
    """***Beta:** This endpoint is released for wider testing and is not yet recommended
    for production use. We welcome feedback. Its interface may change without announcement.

    Match entities based on a complex set of criteria, like name, date of birth
    and nationality of a person. This works by submitting an entity formatted like
    those returned by the API.

    Tutorials:
    * [Using the matching API](https://www.opensanctions.org/docs/api/matching/)
    * [Configuring the scoring system](https://www.opensanctions.org/docs/api/scoring/)

    Each request matches a single entity. For example, the following would be a
    valid request:

    ```json
    {
        "query": {
            "schema": "Person",
            "properties": {
                "name": ["John Doe"],
                "birthDate": ["1975-04-21"],
                "nationality": ["us"]
            }
        },
        "filters": {
            "datasets": ["#list.sanction"]
        }
    }
    ```

    The response contains the scored results and the query entity as it was
    understood by the matcher:

    ```json
    {
        "query": {},
        "results": [...],
        "total": {"value": 1, "relation": "eq"},
        "warnings": []
    }
    ```

    The precision of the results will be dependent on the amount of detail submitted
    with each example. The following properties are most helpful for particular types:

    * **Person**: ``name``, ``birthDate``, ``nationality``, ``idNumber``, ``address``
    * **Organization**: ``name``, ``country``, ``registrationNumber``, ``address``
    * **Company**: ``name``, ``jurisdiction``, ``registrationNumber``, ``address``,
      ``incorporationDate``

    The datasets to match against are selected using a
    [dataset query](https://followthemoney.tech/docs/metadata/#dataset-query-dsl).
    This is either a string such as `"default & #list.sanction"`, or its structured
    form: a list of dataset names, collection names and `#tag` selectors, or a
    combination of them using `or`, `and` and `not`, e.g.
    `{"and": ["default", {"not": "#list.pep"}]}`. If no datasets are given, the
    `default` collection is used, unless the yente instance is configured otherwise.

    The query entity is checked against the FollowTheMoney model: the schema must
    be matchable, every property must exist in the schema, and every value must
    be valid for the property's type, e.g. `1975-04-21` for a date. An invalid
    request results in a 422 response indicating each problem and its location.
    With `"invalid_values": "drop"`, invalid values are dropped instead, and each
    is listed in the response `warnings` in the same form. Unknown properties are
    still rejected, and so is a request with no valid values left.

    Each problem in a 422 response, and each warning, has these fields:

    * `type`: the kind of problem
    * `loc`: where the problem is in the request, as a path, starting with
      `body` for the request body or `query` for the query string.
    * `msg`: a description of the problem that can be shown to users.
    * `input`: the value that caused the problem.

    Some problems also have a `ctx` with more details, such as the limit that
    a value exceeded.

    For example, if the query entity is built from a form, a problem whose `loc`
    starts with `["body", "query", "properties", ...]` is about the property named
    next, so its `msg` can be shown beside the form field that populated that property.

    Each request is logged with the following fields. The query entity's
    property values and the results are not logged.

    * From the request: the query entity's `schema`, `matcher.name` as given
      (e.g. `best`), `threshold`, `limit`, `invalid_values`, and the dataset
      query used, whether from `filters.datasets` or the default.
    * From the response: the number of matching results and the number of
      warnings.
    * About the HTTP request: the method, the URL including any query string,
      the user agent, the client IP address, the referer, the status code and
      the latency.
    """
    filters = match.filters
    query_entity, warnings = check_query_entity(
        match.query, drop_invalid=match.invalid_values == "drop"
    )
    datasets_query: DatasetQuery = settings.DEFAULT_DATASET
    if filters.datasets is not None:
        datasets_query = parse_dataset_query(filters.datasets)
    weights, config = match.matcher.weights, match.matcher.config
    algorithm = get_matcher_algorithm(match.matcher.name)
    check_matcher_options(algorithm, match.matcher)
    topic_filters: list[FilterSpec] = [("topics", t) for t in filters.topics]
    example = EntityExample(
        id=None,
        schema=query_entity.schema_,
        properties=dict[str, str | list[Any]](query_entity.properties),
    )

    # The datasets are selected per index as the indexed catalog describes the
    # indexes, but the search runs against whatever indexes are behind the
    # alias then. If it ran against an index the catalog doesn't describe,
    # e.g. one that replaced an index while the request was served, the
    # selection can be wrong, so the search is repeated with the catalog
    # rebuilt.
    indexed, selected = await resolve_indexed_datasets(provider, datasets_query)
    for repeat in range(MAX_SEARCH_REPEATS + 1):
        entity, query = build_match_query(
            example=example,
            dataset_names=set().union(*selected.values()),
            filters=topic_filters,
            exclude_schema=filters.exclude_schemata,
            changed_since=filters.changed_since,
            exclude_entity_ids=filters.exclude_entities,
        )
        search_result = await search_candidates(
            provider,
            query,
            candidate_count(match.limit),
            metric_attributes={"endpoint": "match_v2"},
            aggregations=SEARCHED_INDICES_AGGREGATION,
        )
        searched = searched_indices(search_result)
        # indexed.describes doesn't consider indexes the search didn't list a trigger
        # to invalidate the indexed catalog. The search doesn't list empty indexes.
        # This means we detect and refresh an invalid catalog immediately if a new
        # index shows up, but we only detect the removal of an index, i.e. removal of
        # a loaded scope, the next time the available catalog is refreshed.
        # This is a trade-off between polling the alias on every request, adding
        # match latency, and detecting the normal case of an index update as part of
        # a candidate search when multiple yente processes use the same elasticsearch.
        if indexed.describes(searched):
            break
        log.info(
            "Search ran against indexes not in the indexed catalog",
            indices=sorted(searched - set(indexed.indices)),
            repeat=repeat,
        )
        indexed, selected = await resolve_indexed_datasets(
            provider, datasets_query, outdated=indexed
        )
    else:
        raise SearchProviderUnavailableError(
            "The indexes changed while the request was served."
        )
    total, scored = await score_results(
        algorithm,
        entity,
        result_entities(search_result),
        threshold=match.threshold,
        cutoff=0.0,  # fetch everything within `limit`
        limit=match.limit,
        config=ScoringConfig(weights=weights, config=config),
    )
    # Return up to `limit` matching results. That's where score >= threshold,
    # compared to v1's score > cutoff.
    results: list[ScoredEntity] = [result for result in scored if result.match]
    # PII: query entities describe people. Before logging another field,
    # consider whether it could contain personal data from the request, or make
    # it easier to infer, like a result ID.
    # The endpoint docs document the logged fields. Keep in sync.
    log.info(
        "/v2/match",
        action="match",
        schema=entity.schema.name,
        results=total,
        threshold=match.threshold,
        datasets=datasets_query,
        limit=match.limit,
        # Log the algorithm passed in the request, which may be "best"
        algorithm_param=match.matcher.name,
        invalid_values=match.invalid_values,
        warnings=len(warnings),
    )
    return EntityMatches(
        results=results,
        total=TotalSpec(value=total, relation="eq"),
        query=QueryEntity(
            schema=entity.schema.name, properties=dict(entity.properties)
        ),
        warnings=warnings,
        searched=[
            SearchedDataset(name=name, version=version)
            for name, version in indexed.searched(datasets_query, selected)
        ],
    )

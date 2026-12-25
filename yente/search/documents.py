"""Turns entities into the documents that are stored in the search index."""

from typing import Any

from followthemoney import registry
from followthemoney.exc import FollowTheMoneyException
from followthemoney.names import entity_names
from followthemoney.namespace import Namespace

from yente.data.entity import Entity
from yente.data.util import (
    address_token_variants,
    address_tokens,
    deletion_variants,
    entity_weak_names,
    expand_dates,
    index_symbols,
)
from yente.logs import get_logger
from yente.search.mapping import (
    ADDRESS_TOKENS_FIELD,
    ADDRESS_VARIANTS_FIELD,
    NAME_JOINED_FIELD,
    NAME_PART_FIELD,
    NAME_SYMBOLS_FIELD,
    NAME_VARIANTS_FIELD,
)

log = get_logger(__name__)


def build_entity_action(
    index: str,
    op_code: str,
    entity_data: dict[str, Any],
    dataset_names: frozenset[str],
    dataset_name: str,
    namespace: Namespace | None,
) -> dict[str, Any] | None:
    """Build a single bulk action dict from a raw entity op, or None on error."""
    if op_code == "DEL":
        return {
            "_op_type": "delete",
            "_index": index,
            "_id": entity_data["id"],
        }
    try:
        entity = Entity.from_dict(entity_data)
        entity.datasets = entity.datasets.intersection(dataset_names)
        if not len(entity.datasets):
            entity.datasets.add(dataset_name)
        if namespace is not None:
            entity = namespace.apply(entity)
        return {
            "_index": index,
            "_id": entity.id,
            "_source": build_indexable_entity_doc(entity),
        }
    except FollowTheMoneyException as exc:
        log.error(f"Invalid entity: {exc}", data=entity_data)
        return None


def build_indexable_entity_doc(entity: Entity) -> dict[str, Any]:
    doc = entity.to_dict(matchable=True)
    entity_id = doc.pop("id")
    doc["entity_id"] = entity_id

    # Total number of values in the entity, used to up-score on
    # large (i.e. important) entities.
    doc["entity_values_count"] = sum([len(v) for v in doc["properties"].values()])

    name_parts: set[str] = set()
    name_symbols: set[str] = set()
    name_joined: set[str] = set()
    name_variants: set[str] = set()
    names = entity_names(
        entity, infer_initials=False, phonetics=False, consolidate=False
    )
    for name in names:
        name_symbols.update(index_symbols(name.symbols))
        comparables = [part.comparable for part in name.parts]
        for comparable in comparables:
            if comparable not in name_parts:
                name_parts.add(comparable)
                name_variants.update(deletion_variants(comparable))
        if len(comparables) > 0:
            name_joined.add("".join(comparables))

    for weak in entity_weak_names(entity):
        name_parts.add(weak)

    doc[NAME_PART_FIELD] = list(name_parts)
    doc[NAME_SYMBOLS_FIELD] = list(name_symbols)
    doc[NAME_JOINED_FIELD] = list(name_joined)
    doc[NAME_VARIANTS_FIELD] = list(name_variants)
    tokens = address_tokens(entity)
    doc[ADDRESS_TOKENS_FIELD] = list(tokens)
    doc[ADDRESS_VARIANTS_FIELD] = list(address_token_variants(tokens))
    if registry.date.group is not None:
        doc[registry.date.group] = expand_dates(doc.pop(registry.date.group, []))
    doc["text"] = entity.pop("indexText")
    return doc

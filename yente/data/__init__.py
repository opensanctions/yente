import asyncio

import httpx
import structlog
from structlog.stdlib import BoundLogger

from yente import settings
from yente.data.manifest import Catalog, Manifest
from yente.exc import YenteConfigError
from yente.provider import get_provider

log: BoundLogger = structlog.get_logger(__name__)
lock = asyncio.Lock()
_available_catalog: Catalog | None = None


async def get_available_catalog() -> Catalog:
    global _available_catalog
    if _available_catalog is None:
        async with lock:
            if _available_catalog is None:
                manifest = await Manifest.load(settings.MANIFEST)
                _available_catalog = await Catalog.load(manifest)
    # Silence mypy, which doesn't understand the double if block:
    assert _available_catalog is not None, "Catalog should be initialized"
    return _available_catalog


async def refresh_catalog() -> None:
    global _available_catalog
    log.info("Refreshing manifest/catalog...", catalog=_available_catalog)
    # Imported here because the indexed catalog depends on this module.
    from yente.search.indexed_catalog import check_indexed_scopes

    try:
        manifest = await Manifest.load(settings.MANIFEST)
        catalog = await Catalog.load(manifest)
        await check_indexed_scopes(await get_provider(), catalog)
        _available_catalog = catalog
    except httpx.HTTPError as exc:
        log.exception(f"Metadata fetch error ({exc.request.url})")
    except YenteConfigError:
        # Without a catalog from an earlier refresh, yente can't serve
        # anything, so an invalid manifest stops it from starting.
        if _available_catalog is None:
            raise
        log.exception("Invalid manifest, keeping the previous catalog")
    except (Exception, KeyboardInterrupt):
        log.exception("Metadata fetch error")

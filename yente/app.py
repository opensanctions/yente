from collections.abc import AsyncGenerator, Callable, Coroutine
from contextlib import asynccontextmanager
from typing import Any

import aiocron  # type: ignore
from fastapi import FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse
from followthemoney.exc import InvalidData
from pydantic import ValidationError
from starlette.middleware.base import RequestResponseEndpoint

from yente import settings
from yente.data import refresh_catalog
from yente.data.entity import Entity
from yente.data.metrics import update_metrics
from yente.exc import QueryTermTooLongError, YenteError
from yente.logs import get_logger
from yente.middleware import (
    MaxURLLengthMiddleware,
    RequestLogMiddleware,
    TraceContextMiddleware,
)
from yente.provider import close_provider, with_provider
from yente.provider.exc import SearchProviderError, SearchProviderUnavailableError
from yente.routers import admin, reconcile, search
from yente.routers.match import v1 as match_v1
from yente.routers.match import v2 as match_v2
from yente.routers.util import ENABLED_ALGORITHMS
from yente.search.indexer import update_index_threaded

log = get_logger("yente")
ExceptionHandler = Callable[[Request, Any], Coroutine[Any, Any, Response]]


async def refresh_catalog_cron_task() -> None:
    await refresh_catalog()
    if settings.AUTO_REINDEX:
        update_index_threaded()


async def update_metrics_task() -> None:
    async with with_provider() as provider:
        await update_metrics(provider)


async def warm_up() -> None:
    """Warm up the application by loading the catalog and updating the index."""
    log.info("Warming up application...")
    await refresh_catalog()
    if settings.AUTO_REINDEX:
        update_index_threaded()
    await update_metrics_task()

    log.debug("Warming up matcher algorithms...")
    # This is the pragmatic and easy way to warm up the matcher algorithms. If anyone feels the call to
    # do it the elegant way, implement a warm up function in each of the algorithms that in turn calls
    # some eager loading functions in rigour, don't let this stop you, hack away!
    fake_person = Entity.from_dict(
        {
            "schema": "Person",
            "id": "warm-up-person",
            "properties": {"name": ["Mrs. Warm Up"], "country": ["United States"]},
        }
    )
    fake_company = Entity.from_dict(
        {
            "schema": "Company",
            "id": "warm-up-company",
            "properties": {
                "name": ["Warm-Up Company"],
                # Using the country name instead of the ISO code to trigger loading the country names data
                "country": ["Russia"],
            },
        }
    )
    for entity in [fake_person, fake_company]:
        for algo in ENABLED_ALGORITHMS:
            config = algo.default_config()
            algo.compare(entity, entity, config)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    await warm_up()
    log.info(
        "Setting up background refresh",
        crontab=settings.CRONTAB,
        auto_reindex=settings.AUTO_REINDEX,
    )
    settings.CRON = aiocron.crontab(settings.CRONTAB, func=refresh_catalog_cron_task)
    # Local handle keeps the cron alive for the lifetime of the lifespan context.
    _metrics_cron = aiocron.crontab("* * * * *", func=update_metrics_task)
    yield
    await close_provider()


async def json_exception_middleware(
    request: Request, call_next: RequestResponseEndpoint
) -> Response:
    try:
        response = await call_next(request)
    except Exception:
        log.exception("Exception during request")
        response = JSONResponse(status_code=500, content={"status": "error"})
    return response


async def ftm_error_handler(req: Request, exc: InvalidData) -> Response:
    body = {"detail": str(exc), "errors": exc.errors}
    return JSONResponse(status_code=400, content=body)


async def yente_error_handler(req: Request, exc: YenteError) -> Response:
    log.exception(f"App error 500: {exc.detail}")
    return JSONResponse(status_code=500, content={"detail": exc.detail})


async def search_provider_error_handler(
    req: Request, exc: SearchProviderError
) -> Response:
    # An unavailable provider can serve the same request after a delay, so the
    # client gets a 503 and can retry. Any other provider error is not known to
    # pass on a retry, so the client gets a 500. This includes an invalid query:
    # by default, yente built that query, so the fault is yente's. An endpoint
    # that passes client input into the query answers 400 for it itself.
    status = 503 if isinstance(exc, SearchProviderUnavailableError) else 500
    log.exception(f"App error {status}: {exc}")
    return JSONResponse(status_code=status, content={"detail": str(exc)})


async def query_term_too_long_handler(
    req: Request, exc: QueryTermTooLongError
) -> Response:
    return JSONResponse(status_code=400, content={"detail": str(exc)})


async def validation_error_handler(req: Request, exc: ValidationError) -> Response:
    log.warning(f"Validation error: {exc}")
    body = {"detail": exc.title, "errors": exc.errors()}
    return JSONResponse(status_code=400, content=body)


HANDLERS: dict[type[Exception] | int, ExceptionHandler] = {
    ValidationError: validation_error_handler,
    YenteError: yente_error_handler,
    SearchProviderError: search_provider_error_handler,
    QueryTermTooLongError: query_term_too_long_handler,
    InvalidData: ftm_error_handler,
}


def create_app() -> FastAPI:
    app = FastAPI(
        title=settings.TITLE,
        description=settings.DESCRIPTION,
        version=settings.VERSION,
        contact=settings.CONTACT,
        openapi_tags=settings.TAGS,
        exception_handlers=HANDLERS,
        docs_url=None,
        redoc_url=None,
        lifespan=lifespan,
        # New behavior in FastAPI 0.132.0 that requires Content-Type to be set for JSON requests
        # That's cool, but we might have customers depending on it, so we disable it for now.
        strict_content_type=False,
        # The opentelemetry-instrument wrapper configures the OTel providers and
        # their exporters. FastAPI's own OTLP setup would add a second exporter
        # to those providers and send everything twice.
        telemetry={"auto_configure": False},
    )
    app.middleware("http")(json_exception_middleware)
    app.add_middleware(RequestLogMiddleware)
    app.add_middleware(TraceContextMiddleware)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.add_middleware(GZipMiddleware, minimum_size=500)
    app.add_middleware(MaxURLLengthMiddleware)
    app.include_router(match_v1.router)
    app.include_router(match_v2.router)
    app.include_router(search.router)
    app.include_router(reconcile.router)
    app.include_router(admin.router)
    return app

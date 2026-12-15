import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

_exporter = InMemorySpanExporter()
_provider = TracerProvider()
_provider.add_span_processor(SimpleSpanProcessor(_exporter))
trace.set_tracer_provider(_provider)


@pytest.fixture(autouse=True)
def span_exporter():
    """Provide the in-memory span exporter, clearing spans between tests."""
    _exporter.clear()
    yield _exporter


@pytest.mark.asyncio
@pytest.mark.usefixtures("zala_test_dataset")
async def test_search_provider_creates_spans(search_provider, span_exporter):
    """Verify that SearchProvider operations produce OTEL spans."""
    from yente import settings

    # Drop the spans of the indexing done by the dataset fixture.
    span_exporter.clear()
    result = await search_provider.search(
        index=settings.ENTITY_INDEX,
        query={"match_all": {}},
        size=1,
    )
    assert result is not None

    spans = span_exporter.get_finished_spans()
    spans = [s for s in spans if s.name == "search"]
    assert len(spans) == 1, f"Expected 1 search span, got: {[s.name for s in spans]}"

    span = spans[0]
    assert span.attributes["db.system.name"] in ("elasticsearch", "opensearch")
    assert span.attributes["db.operation.name"] == "search"


@pytest.mark.asyncio
@pytest.mark.usefixtures("zala_test_dataset")
async def test_search_provider_records_errors_in_spans(search_provider, span_exporter):
    """Verify that SearchProvider errors are recorded in OTEL spans."""
    from yente.provider.exc import SearchProviderError

    fake_index = "nonexistent-index-otel-test"
    with pytest.raises(SearchProviderError):
        await search_provider.refresh(fake_index)

    spans = span_exporter.get_finished_spans()
    error_spans = [s for s in spans if s.status.status_code == trace.StatusCode.ERROR]
    assert len(error_spans) >= 1, f"Expected error span, got: {[s.name for s in spans]}"


def test_http_request_telemetry(span_exporter):
    """Verify that FastAPI records a server span and the request duration metric."""
    from .conftest import client, metric_reader

    res = client.get("/healthz")
    assert res.status_code == 200

    spans = span_exporter.get_finished_spans()
    server_spans = [s for s in spans if s.kind == trace.SpanKind.SERVER]
    assert [s.name for s in server_spans] == ["GET /healthz"]
    assert server_spans[0].attributes["http.route"] == "/healthz"
    assert server_spans[0].attributes["http.response.status_code"] == 200

    points = [
        point
        for resource_metrics in metric_reader.get_metrics_data().resource_metrics
        for scope_metrics in resource_metrics.scope_metrics
        for metric in scope_metrics.metrics
        if metric.name == "http.server.request.duration"
        for point in metric.data.data_points
    ]
    assert any(p.attributes.get("http.route") == "/healthz" for p in points)


@pytest.mark.asyncio
@pytest.mark.usefixtures("zala_test_dataset")
async def test_search_entities_records_query_duration(search_provider):
    """Verify that search_entities records its duration with the metric attributes."""
    from yente.search.search import _QUERY_DURATION_BUCKETS, search_entities

    from .conftest import metric_reader

    await search_entities(
        search_provider, {"match_all": {}}, metric_attributes={"endpoint": "test"}
    )

    points = [
        point
        for resource_metrics in metric_reader.get_metrics_data().resource_metrics
        for scope_metrics in resource_metrics.scope_metrics
        for metric in scope_metrics.metrics
        if metric.name == "yente.search.query_duration"
        for point in metric.data.data_points
        if point.attributes.get("endpoint") == "test"
    ]
    assert len(points) == 1
    assert points[0].count >= 1
    assert list(points[0].explicit_bounds) == _QUERY_DURATION_BUCKETS

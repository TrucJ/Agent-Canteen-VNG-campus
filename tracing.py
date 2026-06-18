"""OpenTelemetry setup for canteen-campus.

Reads standard OTEL env vars (may be auto-injected by AgentBase Runtime):
  OTEL_EXPORTER_OTLP_ENDPOINT  — collector URL, e.g. http://collector:4317 (gRPC)
                                  or http://collector:4318 (HTTP/protobuf)
  OTEL_EXPORTER_OTLP_PROTOCOL  — "grpc" (default) or "http/protobuf"
  OTEL_SERVICE_NAME            — defaults to "canteen-campus"
  OTEL_EXPORTER_OTLP_HEADERS   — "key=val,key2=val2" auth headers (HTTP only)

When OTEL_EXPORTER_OTLP_ENDPOINT is not set, falls back to ConsoleSpanExporter
so traces still appear in runtime logs.
"""
import os

from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, ConsoleSpanExporter
from opentelemetry.sdk.resources import Resource, SERVICE_NAME


def setup_tracing() -> TracerProvider:
    service_name = os.environ.get("OTEL_SERVICE_NAME", "canteen-campus")
    resource = Resource(attributes={SERVICE_NAME: service_name})
    provider = TracerProvider(resource=resource)

    otlp_endpoint = os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "").strip()
    protocol = os.environ.get("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc").strip().lower()

    # Log all OTEL_* env vars at startup so we can see what the platform injects
    otel_env = {k: v for k, v in os.environ.items() if k.startswith("OTEL_")}
    if otel_env:
        print(f"[tracing] OTEL env vars: {otel_env}")

    if otlp_endpoint:
        if protocol == "http/protobuf":
            from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter as HttpExporter
            headers_raw = os.environ.get("OTEL_EXPORTER_OTLP_HEADERS", "")
            headers = {}
            for pair in headers_raw.split(","):
                if "=" in pair:
                    k, v = pair.split("=", 1)
                    headers[k.strip()] = v.strip()
            exporter = HttpExporter(
                endpoint=f"{otlp_endpoint.rstrip('/')}/v1/traces",
                headers=headers,
            )
            print(f"[tracing] OTLP/HTTP exporter → {otlp_endpoint}")
        else:
            # Default: gRPC (what AgentBase platform collector expects).
            # gRPC endpoint must be host:port without scheme — strip http:// if present.
            from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter as GrpcExporter
            grpc_endpoint = otlp_endpoint
            for scheme in ("http://", "https://"):
                if grpc_endpoint.startswith(scheme):
                    grpc_endpoint = grpc_endpoint[len(scheme):]
                    break
            exporter = GrpcExporter(endpoint=grpc_endpoint, insecure=True)
            print(f"[tracing] OTLP/gRPC exporter → {grpc_endpoint}")
    else:
        exporter = ConsoleSpanExporter()
        print("[tracing] no OTEL_EXPORTER_OTLP_ENDPOINT — exporting to stdout")

    provider.add_span_processor(BatchSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    return provider


def instrument_fastapi(app):
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    FastAPIInstrumentor.instrument_app(app)


def instrument_httpx():
    from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
    HTTPXClientInstrumentor().instrument()

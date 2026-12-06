"""Pure stdlib ThreadingHTTPServer exposing swap feature pipeline and WAL state routes."""

from __future__ import annotations

import argparse
import json
import os
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Sequence
from urllib.parse import parse_qs, urlparse

from charging_rec_feats import SwapFeaturePipeline
from charging_rec_feats.station_schema_evolver import OptimisticLockConflictError

REGISTERED_ROUTES: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Service and SQLite WAL liveness check"},
    {"method": "GET", "path": "/routes", "summary": "List available HTTP endpoints"},
    {"method": "GET", "path": "/api/schema", "summary": "Inspect active WAL schema generation and history"},
    {"method": "POST", "path": "/api/schema/evolve", "summary": "Advance operator schema generation with CAS lock"},
    {"method": "POST", "path": "/api/features/build", "summary": "Assemble fenced, normalized, fallback-ready feature batch"},
    {"method": "POST", "path": "/api/cache/sweep", "summary": "Sweep stale-generation or expired edge cache rows"},
    {"method": "GET", "path": "/api/journal/recent", "summary": "Read recent reconciled feature batch lineage records"},
)


class SwapFeatureHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer bound to a shared SwapFeaturePipeline instance."""

    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        pipeline: SwapFeaturePipeline,
    ) -> None:
        self.pipeline = pipeline
        super().__init__(server_address, SwapFeatureRequestHandler)


class SwapFeatureRequestHandler(BaseHTTPRequestHandler):
    """JSON HTTP handler for swap feature serving, schema evolution, and lineage inspection."""

    server: SwapFeatureHTTPServer

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
        body = (json.dumps(payload, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
        self.send_response(int(status))
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict[str, Any]:
        raw_len = int(self.headers.get("Content-Length") or "0")
        if raw_len <= 0:
            return {}
        raw_bytes = self.rfile.read(raw_len)
        decoded = json.loads(raw_bytes.decode("utf-8"))
        if not isinstance(decoded, dict):
            raise ValueError("Request body must be a JSON object.")
        return decoded

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        route = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)
        pipeline = self.server.pipeline

        if route == "/healthz":
            snap = pipeline.current_schema()
            self._send_json(
                HTTPStatus.OK,
                {
                    "status": "ok",
                    "journal_mode": pipeline.store.journal_mode(),
                    "active_generation": snap.generation,
                    "param_digest": snap.param_digest,
                    "cache_stats": pipeline.cache_service.cache_stats(),
                },
            )
            return

        if route == "/routes":
            self._send_json(HTTPStatus.OK, {"routes": list(REGISTERED_ROUTES)})
            return

        if route == "/api/schema":
            self._send_json(
                HTTPStatus.OK,
                {
                    "active": pipeline.current_schema().to_dict(),
                    "history": pipeline.schema_service.history(),
                },
            )
            return

        if route == "/api/journal/recent":
            limit = int((query.get("limit") or ["20"])[0])
            batches = pipeline.journal_service.list_recent_batches(limit=limit)
            self._send_json(
                HTTPStatus.OK,
                {"count": len(batches), "batches": [b.to_dict() for b in batches]},
            )
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"route not found: {route}"})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        route = parsed.path.rstrip("/") or "/"
        pipeline = self.server.pipeline

        try:
            body = self._read_json_body()
        except (ValueError, json.JSONDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"invalid json body: {exc}"})
            return

        if route == "/api/schema/evolve":
            try:
                expected_gen = int(body["expected_generation"])
                schema_version = str(body["schema_version"])
                operator_params = dict(body.get("operator_params") or {})
                outcome = pipeline.evolve_schema(
                    expected_generation=expected_gen,
                    schema_version=schema_version,
                    operator_params=operator_params,
                    change_note=str(body.get("change_note") or "http evolution"),
                    updated_by=str(body.get("updated_by") or "http-client"),
                    now_ts=body.get("now_ts"),
                )
                self._send_json(HTTPStatus.OK, outcome)
            except OptimisticLockConflictError as exc:
                self._send_json(
                    HTTPStatus.CONFLICT,
                    {
                        "error": "optimistic_lock_conflict",
                        "expected_generation": exc.expected_generation,
                        "actual_generation": exc.actual_generation,
                        "detail": str(exc),
                    },
                )
            except (KeyError, TypeError, ValueError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            return

        if route == "/api/features/build":
            try:
                use_cache = bool(body.get("use_cache", True))
                export = bool(body.get("export", False))
                result = pipeline.build_feature_batch(body, use_cache=use_cache, export=export)
                self._send_json(HTTPStatus.OK, result)
            except (KeyError, TypeError, ValueError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            return

        if route == "/api/cache/sweep":
            snap = pipeline.current_schema()
            now_ts = int(body.get("now_ts") or snap.updated_at)
            report = pipeline.cache_service.invalidate_for_snapshot(snap, now_ts=now_ts)
            self._send_json(HTTPStatus.OK, report.to_dict())
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"route not found: {route}"})


def create_server(
    host: str,
    port: int,
    db_path: str,
    policy_path: str | None = None,
    baselines_path: str | None = None,
    export_dir: str | None = None,
) -> SwapFeatureHTTPServer:
    """Instantiate a configured SwapFeatureHTTPServer (supports port=0 for ephemeral binding)."""
    pipeline = SwapFeaturePipeline(
        db_path=db_path,
        policy_path=policy_path,
        baselines_path=baselines_path,
        export_dir=export_dir,
    )
    return SwapFeatureHTTPServer((host, port), pipeline)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run swap feature recommendation HTTP server.")
    parser.add_argument("--host", default=os.environ.get("SWAP_FEATS_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("SWAP_FEATS_PORT", "8000")))
    parser.add_argument(
        "--db-path",
        default=os.environ.get("SWAP_FEATS_DB_PATH", "/tmp/swap_feature_state.sqlite3"),
    )
    parser.add_argument("--policy-path", default=os.environ.get("SWAP_FEATS_POLICY_PATH", ""))
    parser.add_argument("--baselines-path", default="")
    parser.add_argument("--export-dir", default=os.environ.get("SWAP_FEATS_EXPORT_DIR", ""))
    args = parser.parse_args(argv)

    httpd = create_server(
        host=args.host,
        port=args.port,
        db_path=args.db_path,
        policy_path=args.policy_path or None,
        baselines_path=args.baselines_path or None,
        export_dir=args.export_dir or None,
    )
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

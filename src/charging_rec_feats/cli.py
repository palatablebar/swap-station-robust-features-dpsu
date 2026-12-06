"""Command-line interface for swap station recommendation feature evolution and fallback."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path
from typing import Any, Sequence

from charging_rec_feats import PROJECT_ROOT, SwapFeaturePipeline
from charging_rec_feats.station_schema_evolver import OptimisticLockConflictError

NORMAL_SAMPLE_PATH = PROJECT_ROOT / "sample_data" / "swap_station_events_normal.json"
DEGRADED_SAMPLE_PATH = PROJECT_ROOT / "sample_data" / "swap_station_events_degraded.json"
GUIDANCE_SAMPLE_PATH = PROJECT_ROOT / "sample_data" / "swap_station_events_guidance.json"


def _load_json_file(path: Path) -> dict[str, Any]:
    with open(path, "r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError(f"Expected JSON object in {path}")
    return data


def _load_ranking_policy(path_value: str) -> dict[str, Any] | None:
    if not path_value:
        return None
    return _load_json_file(Path(path_value))


def _add_ranking_entry_options(parser: argparse.ArgumentParser) -> None:
    """Attach the existing feature-build entry's anomaly adjudication knobs."""
    help_text = (
        "Adjudication for a single anomalous reading at the build entry: "
        "'station_fallback' (whole-station M5 cascade, default) or "
        "'partial_confidence' (quarantine the bad reading, keep healthy metrics, "
        "rank at reduced confidence). Aliases such as fallback/partial are accepted."
    )
    parser.add_argument("--anomaly-mode", dest="anomaly_mode", default=None, help=help_text)
    parser.add_argument("--ranking-mode", dest="anomaly_mode", default=None, help="Alias for --anomaly-mode.")
    parser.add_argument("--anomaly-strategy", dest="anomaly_mode", default=None, help="Alias for --anomaly-mode.")
    parser.add_argument(
        "--ranking-policy-path",
        default="",
        help="Optional JSON file with guidance_ranking overrides (weights/confidence/guards).",
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="charging-rec-feats",
        description="Swap station online feature version evolution, time fence, and zone fallback CLI.",
    )
    parser.add_argument("--db-path", default="", help="Path to SQLite WAL state file.")
    parser.add_argument("--policy-path", default="", help="Path to swap_feature_policy.json.")
    parser.add_argument("--baselines-path", default="", help="Path to zone_hourly_baselines.json.")
    parser.add_argument("--export-dir", default="", help="Optional directory for atomic JSON batch export.")

    sub = parser.add_subparsers(dest="command", required=True)

    demo_p = sub.add_parser("demo", help="Run normal swap feature batch demo and print structured JSON.")
    _add_ranking_entry_options(demo_p)
    degraded_p = sub.add_parser("degraded", help="Run dirty/degraded swap feature batch demo and print JSON.")
    _add_ranking_entry_options(degraded_p)
    guidance_p = sub.add_parser(
        "guidance-demo",
        help="Run the guidance ranking demo (missing fields, single anomaly, trend/pressure order).",
    )
    _add_ranking_entry_options(guidance_p)

    build_p = sub.add_parser("build-features", help="Build reconciled feature batch from a JSON input file.")
    build_p.add_argument("--input", required=True, help="Path to input swap events JSON file.")
    build_p.add_argument("--no-cache", action="store_true", help="Disable edge cache lookup/write.")
    build_p.add_argument("--export", action="store_true", help="Export reconciled batch atomically.")
    _add_ranking_entry_options(build_p)

    evolve_p = sub.add_parser("evolve-schema", help="Advance WAL schema generation via CAS optimistic lock.")
    evolve_p.add_argument("--expected-generation", type=int, required=True)
    evolve_p.add_argument("--schema-version", required=True)
    evolve_p.add_argument("--window-sec", type=int, default=None)
    evolve_p.add_argument("--ood-z-threshold", type=float, default=None)
    evolve_p.add_argument("--change-note", default="cli schema evolution")
    evolve_p.add_argument("--updated-by", default="cli-operator")

    hist_p = sub.add_parser("journal-history", help="List recent WAL feature batch lineage entries.")
    hist_p.add_argument("--limit", type=int, default=10)

    return parser


def _ranking_kwargs(args: argparse.Namespace) -> dict[str, Any]:
    return {
        "anomaly_mode": getattr(args, "anomaly_mode", None),
        "ranking_policy": _load_ranking_policy(getattr(args, "ranking_policy_path", "") or ""),
    }


def _run_ephemeral_sample(sample_path: Path, args: argparse.Namespace) -> dict[str, Any]:
    payload = _load_json_file(sample_path)
    ranking_kwargs = _ranking_kwargs(args)
    if args.db_path:
        pipeline = SwapFeaturePipeline(
            db_path=args.db_path,
            policy_path=args.policy_path or None,
            baselines_path=args.baselines_path or None,
            export_dir=args.export_dir or None,
        )
        return pipeline.build_feature_batch(
            payload, use_cache=True, export=bool(args.export_dir), **ranking_kwargs
        )

    with tempfile.TemporaryDirectory(prefix="swap_feats_cli_") as tmpdir:
        tmp_db = Path(tmpdir) / "state.sqlite3"
        tmp_export = Path(tmpdir) / "exports"
        pipeline = SwapFeaturePipeline(
            db_path=tmp_db,
            policy_path=args.policy_path or None,
            baselines_path=args.baselines_path or None,
            export_dir=tmp_export,
        )
        result = pipeline.build_feature_batch(
            payload, use_cache=True, export=True, **ranking_kwargs
        )
        result["lineage"]["export_verified"], result["lineage"]["verify_note"] = (
            pipeline.journal_service.verify_export(payload["batch_id"])
        )
        return result


def run_cli(argv: Sequence[str] | None = None) -> tuple[int, dict[str, Any]]:
    parser = _build_parser()
    args = parser.parse_args(argv)

    try:
        return _dispatch_cli(args)
    except (ValueError, KeyError, json.JSONDecodeError, OSError) as exc:
        return 2, {"error": "invalid_cli_arguments", "detail": str(exc)}


def _dispatch_cli(args: argparse.Namespace) -> tuple[int, dict[str, Any]]:
    if args.command == "demo":
        return 0, _run_ephemeral_sample(NORMAL_SAMPLE_PATH, args)

    if args.command == "degraded":
        return 0, _run_ephemeral_sample(DEGRADED_SAMPLE_PATH, args)

    if args.command == "guidance-demo":
        return 0, _run_ephemeral_sample(GUIDANCE_SAMPLE_PATH, args)

    if not args.db_path:
        with tempfile.TemporaryDirectory(prefix="swap_feats_cmd_") as tmpdir:
            return _execute_persistent_command(args, Path(tmpdir) / "state.sqlite3")
    return _execute_persistent_command(args, Path(args.db_path))


def _execute_persistent_command(args: argparse.Namespace, db_path: Path) -> tuple[int, dict[str, Any]]:
    pipeline = SwapFeaturePipeline(
        db_path=db_path,
        policy_path=args.policy_path or None,
        baselines_path=args.baselines_path or None,
        export_dir=args.export_dir or None,
    )

    if args.command == "build-features":
        payload = _load_json_file(Path(args.input))
        result = pipeline.build_feature_batch(
            payload,
            use_cache=not args.no_cache,
            export=bool(args.export or args.export_dir),
            **_ranking_kwargs(args),
        )
        return 0, result

    if args.command == "evolve-schema":
        params: dict[str, Any] = {}
        if args.window_sec is not None:
            params["window_sec"] = int(args.window_sec)
        if args.ood_z_threshold is not None:
            params["ood_z_threshold"] = float(args.ood_z_threshold)
        try:
            outcome = pipeline.evolve_schema(
                expected_generation=args.expected_generation,
                schema_version=args.schema_version,
                operator_params=params,
                change_note=args.change_note,
                updated_by=args.updated_by,
            )
            return 0, outcome
        except OptimisticLockConflictError as exc:
            return 2, {
                "error": "optimistic_lock_conflict",
                "expected_generation": exc.expected_generation,
                "actual_generation": exc.actual_generation,
                "detail": str(exc),
            }

    if args.command == "journal-history":
        entries = pipeline.journal_service.list_recent_batches(limit=args.limit)
        return 0, {
            "count": len(entries),
            "batches": [item.to_dict() for item in entries],
        }

    return 1, {"error": f"unknown command: {args.command}"}


def main(argv: Sequence[str] | None = None) -> int:
    code, output = run_cli(argv)
    sys.stdout.write(json.dumps(output, ensure_ascii=False, indent=2, sort_keys=True) + "\n")
    return code


if __name__ == "__main__":
    raise SystemExit(main())

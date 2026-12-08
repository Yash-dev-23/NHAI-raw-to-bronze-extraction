#!/usr/bin/env python3
"""
S3 driver for pipeline/d4_missing_pipeline.py -- runs the (unmodified,
env-var-driven) bronze extraction pipeline against every UPC found under an
S3 input prefix, one UPC at a time, entirely via boto3 (no S3 mount
required on EC2).

For each UPC discovered under --input-s3-uri:
  1. Download that UPC's "deliverable" and "backup" subtrees from S3 into a
     local staging directory, laid out as:

         <work-dir>/<run-id>/nsv_downloads/Zone_<Z>/Phase_<P>/Cycle_<C>/<UPC>/deliverable/
         <work-dir>/<run-id>/nsv_downloads/Zone_<Z>/Phase_<P>/Cycle_<C>/<UPC>/backup/

     The "nsv_downloads" anchor name is REQUIRED by
     pipeline/d4_missing_pipeline.py's parse_nsv_root() -- it has nothing
     to do with the real S3 folder names (which may be spelled
     differently, e.g. "nsv-dowloads-raw"); this script only needs to
     build a local tree that satisfies that one function's expectations.

  2. Run pipeline/d4_missing_pipeline.py as a FRESH SUBPROCESS with
     DELIVERABLE_ROOT / BACKUP_ROOT / OUTPUT_ROOT set via environment
     variables (the pipeline script itself is untouched logic-wise --
     see that file's own "Paths" section). Running as a subprocess (not
     an in-process function call) gives per-UPC crash isolation: one
     UPC's unhandled exception (e.g. "no lane workbooks found") can never
     corrupt state for the next UPC, and the batch simply marks that UPC
     FAILED and moves on.

  3. Upload the local OUTPUT_ROOT's contents to --output-s3-uri.
     IMPORTANT: --output-s3-uri should point at the "final_bronze_output"
     level, WITHOUT any "Source=.../Zone=.../" segments appended -- the
     pipeline itself builds "Source=<src>/Zone=/Phase=/Cycle=/UPC=/year=/
     month=/day=/..." underneath OUTPUT_ROOT on its own (see
     build_output_dir() in the pipeline script). Passing an output URI
     that already has those partitions baked in would double them up.

  4. Delete the local staging directory for that UPC (unless --keep-local).

A per-UPC summary (SUCCESS/FAILED, elapsed time, error if any) is printed
at the end and written to <work-dir>/<run-id>/run_summary.csv.

Usage
-----
    python scripts/run_s3_pipeline.py \\
        --input-s3-uri  "s3://bucket/.../Zone_A/" \\
        --output-s3-uri "s3://bucket/.../final_bronze_output/" \\
        [--zone A] [--upc N_01001_01001_HR] [--max-upcs 5] \\
        [--dry-run] [--keep-local] [--work-dir /tmp/nsv_pipeline_work]

Credentials: standard boto3 resolution chain (EC2 instance role,
~/.aws/credentials, env vars, etc.) -- nothing hardcoded here.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import os
import shutil
import subprocess
import sys
import time
import traceback
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath

import boto3
from botocore.exceptions import ClientError

# Mirrors pipeline/d4_missing_pipeline.py's _FILES_FOLDER_NAMES exactly --
# these are the folder names (case-insensitive) that mark a "UPC root".
_FILES_FOLDER_NAMES = {"deliverable", "backup", "deliverable files", "backup files"}
_DELIVERABLE_NAMES = {"deliverable", "deliverable files"}
_BACKUP_NAMES = {"backup", "backup files"}

# How many S3 "folder" levels deep we're willing to recurse while looking
# for UPC roots, starting from --input-s3-uri. Generous headroom over the
# real Zone/Phase/Cycle/UPC depth (4) in case the input URI is given above
# Zone level (e.g. pointed at the whole volume root).
_MAX_DISCOVERY_DEPTH = 10

PIPELINE_SCRIPT_DEFAULT = Path(__file__).resolve().parent.parent / "pipeline" / "d4_missing_pipeline.py"


# ─────────────────────────────────────────────────────────────────────────────
# S3 URI helpers
# ─────────────────────────────────────────────────────────────────────────────

def parse_s3_uri(uri: str) -> tuple[str, str]:
    """'s3://bucket/some/prefix/' -> ('bucket', 'some/prefix/').

    IMPORTANT: internal double slashes are PRESERVED, not collapsed. This
    bucket's raw-data prefix literally contains a double slash
    ('nsv-dowloads-raw//unity-catalog/...') -- the objects only exist under
    that exact key, so collapsing '//' to '/' makes every listing come back
    empty. Only a single trailing slash is normalised here.
    """
    if not uri.startswith("s3://"):
        raise ValueError(f"Not an s3:// URI: {uri!r}")
    rest = uri[len("s3://"):]
    bucket, _, prefix = rest.partition("/")
    if not bucket:
        raise ValueError(f"Could not parse bucket out of: {uri!r}")
    prefix = prefix.rstrip("/")
    if prefix:
        prefix += "/"
    return bucket, prefix


def s3_join(prefix: str, *parts: str) -> str:
    segments = [p for p in prefix.split("/") if p] + [p for p in parts if p]
    return "/".join(segments) + "/"


def list_immediate_subfolders(s3, bucket: str, prefix: str) -> list[str]:
    """Return immediate child "folder" prefixes (full prefixes, trailing /) under `prefix`."""
    folders = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter="/"):
        for cp in page.get("CommonPrefixes", []) or []:
            folders.append(cp["Prefix"])
    return folders


# ─────────────────────────────────────────────────────────────────────────────
# UPC discovery
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class UpcTarget:
    zone: str
    phase: str
    cycle: str
    upc: str
    upc_root_prefix: str              # S3 prefix of the UPC folder itself
    deliverable_prefix: str | None    # S3 prefix of its deliverable folder, or None
    backup_prefix: str | None         # S3 prefix of its backup folder, or None

    @property
    def label(self) -> str:
        return f"Zone_{self.zone}/Phase_{self.phase}/Cycle_{self.cycle}/{self.upc}"


def _parse_zone_phase_cycle(upc_root_prefix: str) -> tuple[str, str, str, str]:
    """
    upc_root_prefix looks like '.../Zone_A/Phase_1/Cycle_1/N_01001_01001_HR/'
    (trailing slash). Returns (zone, phase, cycle, upc) using the LAST 4
    non-empty path segments, same convention as the pipeline's own
    parse_nsv_root() (4 folders between the anchor and deliverable/backup).
    """
    segments = [s for s in upc_root_prefix.split("/") if s]
    if len(segments) < 4:
        raise ValueError(f"Not enough path depth to contain Zone/Phase/Cycle/UPC: {upc_root_prefix!r}")
    zone_folder, phase_folder, cycle_folder, upc = segments[-4:]

    def strip_prefix(folder: str, prefix: str) -> str:
        marker = f"{prefix}_"
        if not folder.casefold().startswith(marker.casefold()):
            raise ValueError(f"Expected folder starting with '{marker}', got {folder!r} in {upc_root_prefix!r}")
        value = folder[len(marker):]
        if not value:
            raise ValueError(f"Empty value after '{marker}' in {folder!r}")
        return value

    zone = strip_prefix(zone_folder, "Zone")
    phase = strip_prefix(phase_folder, "Phase")
    cycle = strip_prefix(cycle_folder, "Cycle")
    if not upc:
        raise ValueError(f"Empty UPC folder in {upc_root_prefix!r}")
    return zone, phase, cycle, upc


def discover_upc_targets(
    s3,
    bucket: str,
    base_prefix: str,
    *,
    only_zone: str | None = None,
    only_upc: str | None = None,
    max_depth: int = _MAX_DISCOVERY_DEPTH,
) -> list[UpcTarget]:
    """
    DFS over S3 "folders" under base_prefix. At each folder, check whether
    any immediate child matches a known deliverable/backup folder name --
    if so, THIS folder is a UPC root (stop descending into it); otherwise
    recurse into every child folder.
    """
    targets: list[UpcTarget] = []

    def visit(prefix: str, depth: int) -> None:
        if depth > max_depth:
            print(f"[WARN] Max discovery depth ({max_depth}) hit at {prefix!r}, not descending further.")
            return

        children = list_immediate_subfolders(s3, bucket, prefix)
        if not children:
            return

        child_names = {PurePosixPath(c.rstrip("/")).name: c for c in children}
        lower_map = {name.casefold(): (name, full) for name, full in child_names.items()}

        deliverable_match = next((lower_map[n] for n in _DELIVERABLE_NAMES if n in lower_map), None)
        backup_match = next((lower_map[n] for n in _BACKUP_NAMES if n in lower_map), None)

        if deliverable_match or backup_match:
            try:
                zone, phase, cycle, upc = _parse_zone_phase_cycle(prefix)
            except ValueError as exc:
                print(f"[SKIP] {prefix!r} looks like a UPC root but path shape is unexpected: {exc}")
                return

            if only_zone and zone.casefold() != only_zone.casefold():
                return
            if only_upc and upc.casefold() != only_upc.casefold():
                return

            targets.append(UpcTarget(
                zone=zone, phase=phase, cycle=cycle, upc=upc,
                upc_root_prefix=prefix,
                deliverable_prefix=deliverable_match[1] if deliverable_match else None,
                backup_prefix=backup_match[1] if backup_match else None,
            ))
            return  # don't descend into deliverable/backup themselves

        for child_prefix in children:
            visit(child_prefix, depth + 1)

    visit(base_prefix, 0)
    return targets


# ─────────────────────────────────────────────────────────────────────────────
# Download / upload
# ─────────────────────────────────────────────────────────────────────────────

def download_prefix(s3, bucket: str, s3_prefix: str, local_dir: Path) -> int:
    """Recursively download every object under s3_prefix into local_dir. Returns file count."""
    local_dir.mkdir(parents=True, exist_ok=True)
    count = 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=s3_prefix):
        for obj in page.get("Contents", []) or []:
            key = obj["Key"]
            if key.endswith("/"):
                continue  # zero-byte "folder marker" object
            rel = key[len(s3_prefix):]
            dest = local_dir / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            s3.download_file(bucket, key, str(dest))
            count += 1
    return count


def upload_dir(s3, local_dir: Path, bucket: str, s3_prefix: str) -> int:
    """Recursively upload every file under local_dir to s3_prefix. Returns file count."""
    count = 0
    if not local_dir.exists():
        return count
    for path in local_dir.rglob("*"):
        if path.is_file():
            rel = path.relative_to(local_dir).as_posix()
            key = s3_prefix + rel
            s3.upload_file(str(path), bucket, key)
            count += 1
    return count


# ─────────────────────────────────────────────────────────────────────────────
# Per-UPC run
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class UpcRunResult:
    target: UpcTarget
    status: str  # "SUCCESS" | "FAILED" | "SKIPPED"
    elapsed_s: float
    files_downloaded: int = 0
    files_uploaded: int = 0
    error: str = ""


def run_one_upc(
    s3,
    bucket: str,
    target: UpcTarget,
    *,
    output_bucket: str,
    output_prefix: str,
    run_root: Path,
    pipeline_script: Path,
    python_executable: str,
    keep_local: bool,
    extra_env: dict,
) -> UpcRunResult:
    t0 = time.time()
    upc_dir = run_root / target.zone / target.phase / target.cycle / target.upc
    local_deliverable = upc_dir / "nsv_downloads" / f"Zone_{target.zone}" / f"Phase_{target.phase}" / f"Cycle_{target.cycle}" / target.upc / "deliverable"
    local_backup      = upc_dir / "nsv_downloads" / f"Zone_{target.zone}" / f"Phase_{target.phase}" / f"Cycle_{target.cycle}" / target.upc / "backup"
    local_output      = upc_dir / "output"

    files_down = 0
    files_up = 0
    error = ""
    pipeline_ok = False

    try:
        print(f"\n{'='*70}\n[{target.label}] downloading from S3...")
        if target.deliverable_prefix:
            files_down += download_prefix(s3, bucket, target.deliverable_prefix, local_deliverable)
        else:
            local_deliverable.mkdir(parents=True, exist_ok=True)
            print(f"  [WARN] no deliverable/ folder on S3 for this UPC -- using empty local folder.")
        if target.backup_prefix:
            files_down += download_prefix(s3, bucket, target.backup_prefix, local_backup)
        else:
            local_backup.mkdir(parents=True, exist_ok=True)
            print(f"  [WARN] no backup/ folder on S3 for this UPC -- using empty local folder.")
        print(f"  downloaded {files_down} file(s).")
    except Exception as exc:
        error = f"download failed: {type(exc).__name__}: {exc}"
        print(f"[{target.label}] FAILED: {error}")
        traceback.print_exc()
        if not keep_local:
            shutil.rmtree(upc_dir, ignore_errors=True)
        return UpcRunResult(target, "FAILED", time.time() - t0, files_down, 0, error)

    # From here on, run the pipeline AND attempt to upload whatever it
    # produced -- even on failure, the Deliverable stage (and any stage
    # before the one that crashed) may have already written real bronze
    # tables + logs locally that are worth pushing to S3 for debugging,
    # rather than silently discarding them.
    try:
        env = os.environ.copy()
        env.update({
            "DELIVERABLE_ROOT": str(local_deliverable),
            "BACKUP_ROOT": str(local_backup),
            "OUTPUT_ROOT": str(local_output),
        })
        env.update(extra_env)

        print(f"[{target.label}] running pipeline subprocess...")
        # Tee the pipeline's stdout+stderr to a persistent, timestamped log
        # OUTSIDE the staging dir (which gets deleted), so the full
        # step-by-step trace is still available after the run.
        _run_logs_dir = run_root / "_run_logs"
        _run_logs_dir.mkdir(parents=True, exist_ok=True)
        _upc_log = _run_logs_dir / f"{target.zone}_{target.phase}_{target.cycle}_{target.upc}.log"
        proc = subprocess.run(
            [python_executable, str(pipeline_script)],
            env=env,
            capture_output=True,
            text=True,
        )
        _captured = (proc.stdout or "") + (("\n" + proc.stderr) if proc.stderr else "")
        _upc_log.write_text(_captured, encoding="utf-8")
        log_path = upc_dir / "pipeline_run.log"
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.write_text(_captured, encoding="utf-8")
        print(f"  full trace log -> {_upc_log}")

        if proc.returncode != 0:
            tail = "\n".join((proc.stderr or proc.stdout or "").splitlines()[-25:])
            error = f"pipeline exited with code {proc.returncode}. Last lines:\n{tail}"
            print(f"[{target.label}] pipeline FAILED (see {log_path}):\n{tail}")
        else:
            pipeline_ok = True
            print(f"[{target.label}] pipeline finished OK. Log: {log_path}")
    except Exception as exc:
        error = f"subprocess launch failed: {type(exc).__name__}: {exc}"
        print(f"[{target.label}] FAILED: {error}")
        traceback.print_exc()

    try:
        print(f"[{target.label}] uploading {'results' if pipeline_ok else 'partial/debug output'} to S3...")
        files_up = upload_dir(s3, local_output, output_bucket, output_prefix)
        print(f"  uploaded {files_up} file(s) -> s3://{output_bucket}/{output_prefix}")
    except Exception as exc:
        upload_err = f"upload failed: {type(exc).__name__}: {exc}"
        print(f"[{target.label}] {upload_err}")
        traceback.print_exc()
        error = f"{error}; {upload_err}" if error else upload_err

    if not keep_local:
        shutil.rmtree(upc_dir, ignore_errors=True)

    status = "SUCCESS" if pipeline_ok and not error else "FAILED"
    return UpcRunResult(target, status, time.time() - t0, files_down, files_up, error)


# ─────────────────────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────────────────────

def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input-s3-uri", required=True, help="S3 prefix to search for UPC folders under, e.g. s3://bucket/.../Zone_A/")
    ap.add_argument("--output-s3-uri", required=True, help="S3 prefix at the 'final_bronze_output' level (no Source=/Zone=... suffix)")
    ap.add_argument("--zone", default=None, help="Only process UPCs in this zone (e.g. A)")
    ap.add_argument("--upc", default=None, help="Only process this specific UPC code")
    ap.add_argument("--max-upcs", type=int, default=None, help="Stop after processing this many UPCs (testing)")
    ap.add_argument("--dry-run", action="store_true", help="Only discover and list UPCs, don't download/process/upload anything")
    ap.add_argument("--keep-local", action="store_true", help="Don't delete local staging dirs after each UPC (debugging)")
    ap.add_argument("--work-dir", default="/tmp/nsv_pipeline_work", help="Local base directory for staging downloads/outputs")
    ap.add_argument("--pipeline-script", default=str(PIPELINE_SCRIPT_DEFAULT), help="Path to d4_missing_pipeline.py")
    ap.add_argument("--python-executable", default=sys.executable, help="Python interpreter to run the pipeline subprocess with")
    args = ap.parse_args()

    bucket, in_prefix = parse_s3_uri(args.input_s3_uri)
    out_bucket, out_prefix = parse_s3_uri(args.output_s3_uri)

    s3 = boto3.client("s3")

    print(f"Discovering UPCs under s3://{bucket}/{in_prefix} ...")
    targets = discover_upc_targets(s3, bucket, in_prefix, only_zone=args.zone, only_upc=args.upc)
    if args.max_upcs is not None:
        targets = targets[: args.max_upcs]

    if not targets:
        print("No UPC folders found (no 'deliverable'/'backup' subfolder detected anywhere under the given prefix).")
        return 1

    print(f"\nFound {len(targets)} UPC(s):")
    for t in targets:
        have = []
        if t.deliverable_prefix:
            have.append("deliverable")
        if t.backup_prefix:
            have.append("backup")
        print(f"  - {t.label}  [{', '.join(have) or 'NEITHER -- unexpected'}]")

    if args.dry_run:
        print("\n--dry-run set, stopping here (nothing downloaded/processed/uploaded).")
        return 0

    run_id = dt.datetime.now().strftime("run_%Y%m%d_%H%M%S")
    run_root = Path(args.work_dir) / run_id
    run_root.mkdir(parents=True, exist_ok=True)
    pipeline_script = Path(args.pipeline_script).resolve()
    if not pipeline_script.is_file():
        print(f"ERROR: pipeline script not found at {pipeline_script}")
        return 1

    results: list[UpcRunResult] = []
    for target in targets:
        result = run_one_upc(
            s3, bucket, target,
            output_bucket=out_bucket,
            output_prefix=out_prefix,
            run_root=run_root,
            pipeline_script=pipeline_script,
            python_executable=args.python_executable,
            keep_local=args.keep_local,
            extra_env={},
        )
        results.append(result)

    summary_path = run_root / "run_summary.csv"
    with open(summary_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["zone", "phase", "cycle", "upc", "status", "elapsed_s", "files_downloaded", "files_uploaded", "error"])
        for r in results:
            writer.writerow([r.target.zone, r.target.phase, r.target.cycle, r.target.upc,
                              r.status, f"{r.elapsed_s:.1f}", r.files_downloaded, r.files_uploaded, r.error])

    n_ok = sum(1 for r in results if r.status == "SUCCESS")
    n_fail = len(results) - n_ok
    print(f"\n{'='*70}\nDONE: {n_ok}/{len(results)} UPC(s) succeeded, {n_fail} failed.")
    print(f"Summary: {summary_path}")
    if n_fail:
        print("Failed UPCs:")
        for r in results:
            if r.status != "SUCCESS":
                print(f"  - {r.target.label}: {r.error}")

    return 0 if n_fail == 0 else 2


if __name__ == "__main__":
    raise SystemExit(main())

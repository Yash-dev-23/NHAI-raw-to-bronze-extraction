# NSV Bronze Extraction Pipeline (EC2 / S3 version)

Converted from `D4_Missing_Current_v1.1.ipynb` (Databricks notebook) to run
on a plain EC2 instance against S3, via AWS SSM Run Command.

## Layout

```
pipeline/d4_missing_pipeline.py   -- the (logic-unchanged) extraction pipeline,
                                      parameterized via environment variables
scripts/run_s3_pipeline.py        -- S3 driver: discovers UPCs, downloads from S3,
                                      runs the pipeline per UPC, uploads results
config/
  schemas_with_patching.xlsx      -- expected column schema per table
  DAHSCAM_Data.xlsx               -- AI dashcam defect detections
  DAMS_Data.csv                   -- field-reported defects (RSA/TSP1/TSP2)
  backup_index/                   -- per-zone backup index workbooks
    Backup_Path._Zone_A.xlsx        (sheet "Zone A")
    Zone_B_Links.xlsx                (sheet "Zone B")
    Zone_C_Links.xlsx                (sheet "Zone C")
    Backup_Path._Zone_D.xlsx        (sheet "Zone D")
    Zone_E_all_link 2.xlsx          (sheet "Zone E")
requirements.txt
```

## How it works

`pipeline/d4_missing_pipeline.py` is the original notebook's logic, unchanged,
except:
- `%pip install` magic removed (see `requirements.txt`).
- `display()` (Databricks builtin) stubbed to `print()`.
- All paths (`DELIVERABLE_ROOT`, `BACKUP_ROOT`, `OUTPUT_ROOT`, `SCHEMA_FILE`,
  `DASHCAM_FILE`, `DAMS_FILE`, `BACKUP_INDEX_DIR`) are read from environment
  variables, falling back to repo-local `config/` files / Databricks-only
  paths that don't exist on EC2 (so a forgotten env var fails loudly).
- The backup-index file/sheet is resolved automatically per Zone via
  `BACKUP_INDEX_MAP` once `ZONE` is parsed out of `BACKUP_ROOT`.

`scripts/run_s3_pipeline.py` is the S3 orchestration layer. It never mounts
S3 -- everything goes through `boto3`. For each UPC found under
`--input-s3-uri`:
1. Downloads that UPC's `deliverable/` + `backup/` subtrees into a local
   staging directory (laid out with an `nsv_downloads/Zone_X/Phase_Y/Cycle_Z/UPC/`
   skeleton, which is what `parse_nsv_root()` inside the pipeline expects --
   unrelated to the real S3 folder names).
2. Runs `pipeline/d4_missing_pipeline.py` as a **fresh subprocess** with
   `DELIVERABLE_ROOT`/`BACKUP_ROOT`/`OUTPUT_ROOT` env vars pointed at that
   staging directory. One UPC's crash can never corrupt another UPC's run.
3. Uploads whatever ended up in the local `OUTPUT_ROOT` to `--output-s3-uri`
   -- even on failure, so partial logs/manifests from a crashed UPC are
   still inspectable in S3.
4. Deletes the local staging directory (unless `--keep-local`).

A `run_summary.csv` (one row per UPC: status/elapsed/error) is written under
the local work directory after each batch.

## Usage

```bash
pip install -r requirements.txt

python scripts/run_s3_pipeline.py \
    --input-s3-uri  "s3://nhai-dhms-uat/nsv-dowloads-raw/.../Zone_A/" \
    --output-s3-uri "s3://nhai-dhms-uat/nsv-extracted-bronze-layer/.../final_bronze_output/" \
    --dry-run            # list discovered UPCs first, without touching anything

# then for real:
python scripts/run_s3_pipeline.py \
    --input-s3-uri  "s3://nhai-dhms-uat/nsv-dowloads-raw/.../Zone_A/" \
    --output-s3-uri "s3://nhai-dhms-uat/nsv-extracted-bronze-layer/.../final_bronze_output/"
```

**Important:** `--output-s3-uri` must point at the `final_bronze_output/`
level, WITHOUT any `Source=.../Zone=.../` suffix -- the pipeline itself
builds `Source=<src>/Zone=/Phase=/Cycle=/UPC=/year=/month=/day=/...`
underneath it automatically. Passing a URI that already has those
partitions baked in would double them up.

Other flags: `--zone A` / `--upc N_01001_01001_HR` (filter to one
zone/UPC), `--max-upcs 5` (testing), `--keep-local` (don't delete staging
dirs, for debugging), `--work-dir /path` (default `/tmp/nsv_pipeline_work`).

Credentials: standard boto3 chain (EC2 instance role / `~/.aws/credentials`
/ env vars) -- nothing hardcoded.

## Known open items

- **Backup-index ambiguity**: `Zone_C_Links.xlsx` also contains "Zone B"
  and "Zone D" sheets (in addition to its own "Zone C"), overlapping with
  the dedicated `Zone_B_Links.xlsx` / `Backup_Path._Zone_D.xlsx` files.
  Both have the same row counts but slightly different columns; which is
  authoritative is pending confirmation. `BACKUP_INDEX_MAP` in
  `pipeline/d4_missing_pipeline.py` currently always uses the dedicated
  per-zone file.
- Only tested so far against a **mocked S3** (moto) covering discovery,
  download, upload, and a failure path end-to-end. Not yet run against
  real S3 data / a real success path (needs real AWS credentials + a real
  UPC with real lane workbooks, which weren't available in the dev
  environment this was built in).

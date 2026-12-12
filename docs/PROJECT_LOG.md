# Project log

What ran on the federal Cloudera environment, what differed from `PLAN.md`, and the results.
Newest last. Times are IST unless marked UTC. No secret values are ever written here.

## 2026-10-08: setup

- Read the reference files of General-DataLakehouse (GDL) and Chest-X-ray-Triage (CXR);
  reuse recorded in [REUSE_INVENTORY.md](REUSE_INVENTORY.md).
- `.env` created from the siblings' `.env` files (identical workload user, CAI host and key,
  Data Visualization key in both), renamed to `OGX_*`; `.env.example` holds placeholders only.
- Read-only discovery with the CDP CLI (`~/.cdp/credentials`): Data Hub `federal-kafka`
  (Streams Messaging Light Duty, CDP 7.3.2, AVAILABLE) with brokers on 9093 (SASL_SSL, PAM),
  Schema Registry and SMM behind its Knox `cdp-proxy-api`; `federal-flink` also exists. The
  environment root CA was fetched (`cdp environments get-root-certificate`) to a local file
  outside the repo. Brokers have public IPs but 9093 is closed from the laptop.
- Public repository, so deployment is simpler than CXR's: CDE uses a **Git repository
  resource** on `https://github.com/partomia/O-G-Asset-Integrity-Lakehouse` (GDL's pattern)
  and the CAI project is created from the same public URL. CXR's deploy key,
  `ci/bootstrap_git.py` and the `git archive` files resource are not carried over.
- Guards for the public repo: `.gitignore` (`.env`, `data/`, `feature_store/`,
  `models/archive/`, `outputs/`, `checkpoints/`, `*.jks`, `*.keytab`, `*.pem`), a gitleaks
  `pre-commit` hook and GDL's `commit-msg` hook (`scripts/install_hooks.sh`).
- Plan correction proposed: Data Visualization PKs 13000+ instead of 9500+ (GDL's visuals reach 9508).
- Answers received: rsingh is admin (add Ranger policies where access is missing), Kafka uses
  SASL PLAIN with the workload password, CDE has no job timeout, CDE executors and memory may
  be raised above the siblings'. Credentials pulled from the siblings' local `.env` files.

## 2026-10-08: phase 0, scaffold and dataset (local)

- Dataset pinned: `LibreYOLO/corrosion-bi3q3` (Roboflow 100 "Corrosion Bi3Q3"), revision
  `d20b5b1e6b21ff7de555bbf848dcf7d30ccf8ee7`, **CC BY 4.0** (allows demo use with attribution).
  1,249 images, 640 x 640, YOLO boxes for Slippage / corrosion / crack. `scripts/fetch_dataset.py`
  (job `ogx-setup-data`) downloads it with a Hugging Face read token from `.env` (anonymous
  downloads hit HTTP 429).
- **Plan change: severity rule.** The plan's "corrosion area >= 15 % = severe" gives 4 severe
  images out of 1,249 (corrosion boxes are small: 90th percentile of per-image area 7 %).
  `features/labels.py` sets severe = corrosion boxes >= 2 % of the frame **or** >= 3 boxes;
  surface = any other corrosion; none = no corrosion box. Balance: train 567 / 111 / 162,
  valid 206 / 34 / 64, test 47 / 29 / 29 (none / surface / severe).
- Drone frame library `assets/frames/` (committed, 3.8 MB): the 105 TEST images at 320 px plus
  one degraded copy each (blur, low light, glare, occlusion, noise), with `frames.csv` (sha256,
  severity) and `ATTRIBUTION.md`. TEST only, so no video frame was seen in training.
- **Plan change: drone video is Motion-JPEG AVI, not MP4**, and every generator and extractor is
  standard library only (minimal PDF / PNG / AVI / SEG-Y / LAS writers and parsers instead of
  reportlab, OpenCV, segyio, lasio), so the CDE jobs need no python-env resource. Keyframes are
  the library JPEGs byte for byte; CAI scoring finds each by sha256.
- **Plan change: OCR is template matching** against the synthetic scanner's 5x7 font
  (`extract/ocr.py`), not a general OCR engine; it reads every scanned report field exactly.
  A production pipeline would put Tesseract or a document AI service in the same slot.

## 2026-10-08 / 09: phases 1 to 7 (local), first live runs

Local (Spark 4.0.1 + Iceberg 1.10, JDBC SQLite catalog, Kafka 3.9.1 on localhost) for the five
business dates 2026-10-04 to 10-08: land, bronze, stream (2.88M readings), extract, silver,
asset master, gold, semantic and recon all pass. Recon flags only the planted faults: corrupt
PDF on 10-05 (MISMATCH), seismic resend (EXPLAINED), work-order trailer on 10-06 (MISMATCH).
The stop/restart drill writes no duplicate (each foreachBatch commit carries
`ogx.stream-batch = <query id>:<batch id>`; a replayed batch is skipped). KPI consistency: 9 of
9 MATCHED on every date.

Live, in order:

- **CAI** project `rsingh-og-asset-integrity` (id `2le3-eze7-5ih7-fj5k`) created from the
  public URL; jobs `ogx-setup-data`, `ogx-stream-producer`, `ogx-00-sync-code`.
  `ogx-setup-data` at 2 vCPU / 8 GB stayed in scheduling for 37 minutes (cluster capacity);
  resized to **1 vCPU / 4 GB** it ran at once and succeeded in 923 s (dataset downloaded,
  requirements installed). The application is also sized 1 vCPU / 4 GB for that reason.
- **Kafka** topics `ogx.sensor.telemetry`, `ogx.scada.alarm`, `ogx.control` created from CDE
  (run 533, Java AdminClient over SASL_SSL PLAIN), which proves the network path, TLS and
  SASL from the CDE vcluster (9093 is closed from the laptop). Schemas registered in Schema
  Registry through Knox, version 1 each.
- **Plan change: the producer runs as a CDE job** (`rsingh-ogx-stream-produce`) as well as a CAI
  job, because CDE reaches the brokers and its Spark Kafka writer is fast: 5-day backfill
  (2.88M readings plus alarms and per-minute control counts) in run 534, about 3.5 minutes.
- **CDE** resource `rsingh-ogx-pipeline` (Git repository on the public URL); jobs
  `rsingh-ogx-{land,bronze,extract,silver,asset,gold,recon,stages}` at driver 2 cores / 4 GB,
  executors 4 cores / 8 GB, 1 to 4 executors. Land and bronze succeeded for all five dates
  (runs 535 to 545).
- **Streaming**: `rsingh-ogx-stream-bronze` run 541 failed at start (`Error parsing '60s' to
  interval`: Spark 3.5 wants "60 seconds"); fixed and restarted as **run 569**, which reads
  Kafka at about 200k readings per micro-batch with nothing quarantined.
  `rsingh-ogx-stream-agg` started as run 573.
- **Plan change: stuck-sensor rule.** The producer samples every 30 s (30 readings per
  15-minute window) but the rule required 90, so no window was ever flagged. The minimum is
  now 24 per 15 minutes (2 per minute); gold also derives stuck windows from the window
  statistics, so the running aggregation job needs no restart to pick it up.
- **Plan change: per-tag breach thresholds.** Wellhead pressure runs about 1,800 psi, above the
  single 1,450 psi limit, so every well window breached. `threshold_overrides` in
  `config/streaming.json` sets PI-W* to 2,500 psi.
- **Plan change: TTR before the model.** Until the equipment_risk scores land, IRE uses the gold
  rule score / 100 as `p_event_30d` (`p_source = 'rule_score'`), and TTR compares the
  risk-ranked worklist against calendar order on the same inspections (severe = wall loss
  >= 20 %). Locally risk order cuts severe-defect review time from about 28 h to 24 h.

## 2026-10-09 morning: live chain, semantic layer, dashboards, app, governance

- **CDE batch chain**: extract and silver per date (runs 570 to 580), then the new
  `rsingh-ogx-stages` job (one Spark session for several stages and dates, to avoid a driver
  start per stage on a busy vcluster): run 581 = silver, asset, gold, recon for 10-04 to 10-06;
  run 587 = 10-07 (then failed on extract 10-08: executors could not import the job module,
  fixed by loading jobs unregistered, as `run_local.py` does); extract 10-08 run 589, then a
  stages run for 10-08. Several runs queued 15 to 25 minutes behind other demos' jobs.
- Live results equal the local ones: recon 10-04 32 MATCHED; 10-05 one MISMATCH (corrupt PDF)
  and one EXPLAINED (seismic resend); 10-06 one MISMATCH (work-order trailer); 10-07 29 MATCHED.
  Golden assets 222 to 251 by date, 1 conflict auto-resolved. `bronze.sensor_reading`
  2,880,000 rows.
- **CDW semantic layer** on Impala (`rsingh_ogx_semantic`): 3 certified KPI views, 4 MIS
  views, 5 dashboard views. KPI consistency 9 of 9 MATCHED on every date; IRE 9.37, 13.96,
  17.33, 21.09 for 10-04 to 10-07, 1 asset abstained (stuck VI-112B) from 10-05.
  Impala reserved words `format` and `method` are escaped or renamed (`object_format`).
- **Data Visualization**: 4 dashboards, 9 datasets, 36 visuals imported on connection
  `federal-impala-1` (export PKs 13000+; the instance assigned dataset ids 54+). `--verify`:
  36 of 36 visuals return rows through the Data API, tiles equal to Impala.
- **CAI**: `ogx-00-sync-code` (2 vCPU / 8 GB) stuck in scheduling; it and the producer job
  resized to 1 vCPU / 4 GB. The stuck run was left alone (stopping OGX CAI runs awaits
  approval), so the code was pushed into the project with the CAI files API instead of a git
  pull. Application **OGX Integrity Workbench** `nk5h-c7u1-c0sr-w54t`, subdomain
  `rsingh-ogx-workbench`, 1 vCPU / 4 GB: APPLICATION_RUNNING; smoke test (Streamlit AppTest
  against live Impala) shows no exception across the four tabs.
- **SDX**: `scripts/governance.py apply`: 4 `OGX_SENSITIVE_*` classifications on 26 columns,
  glossary "OGX Integrity KPIs" with 3 terms on 7 views, Ranger tag masking policies
  `rsingh-ogx-sensitive-{hash,location,subsurface,text}` for federal01 / federal07. `verify: OK`.
- 10-08: extract run 589 and stages run 590 succeeded. KPI consistency 9 of 9 MATCHED, IRE
  23.30 over 223 assets, 1 abstained, coverage 100 %: identical to the local run. All five
  business dates are loaded end to end on CDE, CDW, Data Visualization and the app.
- Live stream for the demo date: `rsingh-ogx-stream-produce --mode live --duration 10800`
  (run 591, 3 hours, stops by itself) feeds `ogx.sensor.telemetry` for the running bronze and
  aggregation streams.
- **CAI corrosion chain** (08:35 to 08:40): `ogx-01-build-features` → `ogx-02-train-validate`
  → `ogx-03-kpi-gate` → `ogx-04-deploy-champion`, all ENGINE_SUCCEEDED at 1 vCPU / 4 GB.
  **Plan change:** colour/texture features (`features/feature_logic.py`, numpy + Pillow) instead
  of ViT-B/16 embeddings, so the chain fits 1 vCPU and the model build is slim
  (`requirements-model.txt`, pinned by the deploy job to the training scikit-learn). Three tree
  ensembles chosen by 5-fold out-of-fold AUROC on train + valid; the threshold comes from the
  out-of-fold scores (VALID alone set it at 0.002 and failed specificity). Champion: gradient
  boosting, TEST severe AUROC 0.862, sensitivity 0.931, specificity 0.513, Brier 0.124; gate
  PASSED. CAI Model `ogx-integrity` (`786c915b-…`), build "built", deployment "deployed"
  at 1 vCPU / 2 GB. The endpoint answers "model busy" (context deadline exceeded) on every
  call; a restart or redeploy awaits approval. The Workbench scores drone keyframes in
  process with the same champion files.
- Not built before the demo: frame_qc and equipment_risk heads, guardrails, lakehouse scoring
  and outcomes. IRE uses the gold rule score until model scores exist (`p_source`).

## 2026-10-09 09:05 - CAI app and model restart (approved)
- Workbench app `nk5h-c7u1-c0sr-w54t` restarted: it had started before the Impala env vars were set, so it showed the
  "OGX Integrity Workbench" fallback page. After restart: APPLICATION_RUNNING; a local render against live Impala reaches
  all four tabs (Worklist, Asset 360, Sensors, Data quality).
- Model deployment `ae268c14` restarted: no longer "model busy", but every call (sha256 or image_b64) returns 400 from
  replica `ogx-integrity-14-32`, i.e. `predict` raises inside the build. Open item: inspect the model build/replica logs
  in the CAI UI. The app scores keyframes in-process with `serve.predict`, so the demo does not depend on the endpoint.

## 2026-10-11 01:00 - NiFi, guardrails, AI Registry versions, retraining loop

- **NiFi** (`federal-nifi`, NiFi 2.6): process group `OGX - SCADA Alarm Router` built by
  `nifi/deploy_flow.py` (a `check` step resolves every property against NiFi's component
  definitions before anything is created). Schema Registry access through Knox with basic auth
  (the service's property is `Schema Registry URL`, singular); `CdpCredentialsProviderControllerService`
  needs CDP access keys, so `PutCDPObjectStore` uses a Kerberos user service instead. Kafka via
  `Kafka3ConnectionService` (SASL_SSL PLAIN) and the existing root truststore-only SSL service
  (referenced only). Other process groups on the canvas (incl. `rsingh-workshop`) untouched.
  NiFi Registry bucket `ogx-flows` created; flow version 1 committed and exported to `nifi/flows/`
  (no sensitive values; a test checks it). First run: 84 alarms consumed, 84 valid and landed in
  `landing/nifi/scada_alarm/2026-10-10/` (2 files), 6 priority alarms published, 0 quarantined.
- Topic `ogx.alarm.priority` created through the SMM REST API (the brokers are not reachable from
  the laptop) and its schema registered; it is kept out of `streaming.json` `topics` so the bronze
  stream (which subscribes to all of them) does not ingest the routed copies.
- **Guardrails** (`guardrails/`, `config/guardrails.yaml`, `docs/GUARDRAILS.md`): frame limits tuned
  on 105 clean + 105 degraded library frames and 300 training images (2 of 105 clean frames
  rejected; glare and low light 100 %, blur 72 %); OOD limit = training q99.5 stored with the model.
  The old placeholder `guardrails.yaml` (read by no code) was replaced; its LLM section kept.
  `serve/predict.py` now returns `{"error": ...}` with the exception instead of an opaque 400.
- **Registry and MLOps**: MLflow run per training, AI Registry version on deploy
  (`serve/registry.py`, copied from CXR), Iceberg tables `rsingh_ogx_ref.model_event`,
  `guardrail_event`, `model_drift` (created on first write). New CAI jobs `ogx-05-nightly-drift`
  (02:00) and `ogx-08-retrain-trigger` (02:30), 1 vCPU. Drift alone retrains at most weekly
  (the drone frames differ from the training set by design: PSI alerts every night).
  `cai-mlops.yml` waits for GitHub secrets `CAI_URL`, `CAI_API_KEY`, `CAI_PROJECT_ID` (not set).
- Code reached the CAI project through the files API (`ci/push_files.py`), not `ogx-00`, so the
  project's git HEAD is still `b1b3ad7` and model versions carry that sha.
- Live: `ogx-05` (40 s): 161 lakehouse keyframes, 150 scored, NA 6.8 %, PSI alert, 17 input +
  23 abstain-band + 3 drift guardrail events, `DRIFT_ALERT`. `ogx-08` with `OGX_RETRAIN_FORCE=1`
  -> `RETRAIN_TRIGGERED` -> `ogx-01` .. `ogx-03`: TRAINED (MLflow run in experiment
  `ogx-integrity`), GATE_PASSED (TEST AUROC 0.862, non-regression vs champion passed).
- Incident: while checking job runs I printed a run's `environment` field to my terminal, which
  showed part of `OGX_HF_TOKEN`. Not written to any file, commit or log; token rotation requested.

## 2026-10-15 01:00 - model endpoint, AI Registry, app, orchestration, platform stop/start

- **Model endpoint "model busy": root cause.** The project runs a PBJ runtime
  (`ml-runtime-pbj-jupyterlab-python3.11-standard`), where the model function must be wrapped by
  `cml.models_v1.cml_model`; without it the replica accepts the first request and never answers
  (restart of deployment `0b779370`: "not reachable", then "context deadline exceeded --- model
  busy" on every call, even for a request that scores nothing). CXR's `predict.py` has the
  decorator; ours did not. `serve/predict.py` now uses it (a no-op outside CAI). The temporary
  diagnostics model `ogx-probe` was never deployed (its build stayed in "pushing"); the API cannot
  delete models (HTTP 501), so delete it in the CAI UI.
- **AI Registry empty: root cause.** Both `ogx-04` runs of 10-10 waited 2,400 s for the
  deployment, timed out and `ROLLED_BACK`; registration came after the deployment, so it never
  ran. `ogx-04` now registers first (the version records what passed the gate) and waits up to
  `cai.deploy_timeout_s` (4,200 s). Run `6frveadxpe1huj2q`: **`ogx-corrosion` version 1, READY**
  (first `ogx-*` entry in Registered Models). Its endpoint build `82d9633c` and the probe build
  stayed in "pushing" (image push) for over an hour; builds took 2 minutes on 10-11. Open item:
  the workspace's image registry (workspace status `modify:finished`), for the CAI admin.
- **Application** going down: the Streamlit child could exit while the CAI kernel lived on (CAI
  showed RUNNING, nothing served), one cached Impala connection was shared by every session and
  never replaced after Impala closed it, and every rerun re-scored 12 keyframes on 1 vCPU.
  `launch_app.py` now restarts the child, `app.py` keeps one connection per script thread and
  reconnects once on error, keyframe scores are cached. Resized **2 vCPU / 8 GB** and restarted
  (`ci/setup_cai.py --app` now resizes an existing app). AppTest against live Impala: 5 tabs, no
  exception, 12 keyframes scored.
- **Retrain trigger** wrote "no drift alert" while ogx-05 raised `DRIFT_ALERT` each night; the
  real reason was the drift cooldown (champion younger than `drift_cooldown_days`). The detail now
  says which rule held.
- **CDE orchestration**: there was none (no DAG, no schedule; every run started by hand).
  `cde/dags/ogx_dag.py` (land -> bronze -> extract -> silver -> asset -> gold -> recon,
  `batch_complete`) registered as `rsingh-ogx-orchestration`. **The GitHub repo is now private**:
  `cde repository sync` fails ("Repository not found"), so the DAG comes from files resource
  `rsingh-ogx-dag`; the Spark jobs keep the 10-09 repository snapshot (job code unchanged since).
  CAI `ogx-00-sync-code` cannot pull either; code reaches CAI with `ci/push_files.py`.
- Validation run 627 (2026-10-08): land run 628 queued in "starting": the virtual cluster was
  full. Ours: `rsingh-ogx-stream-{bronze,agg}` (runs 569, 573) had run idle since the producer
  stopped on 10-09 (no commits after 05:33 UTC that day) and were killed (checkpoints kept;
  `scripts/platform.py start` resumes them). Others: Mule, Spend and Churn orchestration and
  generate-bronze runs "running" since 10-12, not touched.
- **`scripts/platform.py`** (`config/platform.json`): `status | stop | start` at project scope
  (CAI app, model, schedules and runs; CDE runs and streaming; NiFi process group) or platform
  scope with `--yes-shared` (Data Hubs Kafka, NiFi, Flink; CDW `federal-impala-1`; CDE
  `federal-cde-vc`; CAI `federal-cml-ws`), in dependency order. `status --scope platform` verified
  live; stop and start not run.
- **Cursor skill** `cloudera-usecase-builder` (`tools/cursor-skills/`, symlinked into
  `~/.cursor/skills/`) and `docs/USE_CASE_PLAYBOOK.md`: the workflow, conventions and every
  platform lesson of the eight sibling repos.

## 2026-10-15 07:30 - model builds "pushing": root cause; endpoint verified

- **Root cause.** A CAI model build copies every project file that is not git-ignored into the
  image. The project held the workbench's home state: `.local/lib/python3.11/site-packages`
  (torch, torchvision, scipy, pyarrow, scikit-learn: pip `--user` installs by the jobs) and
  `.cache` (pip, matplotlib), several GB, none of it ignored, so the image push never finished
  (build `82d9633c` still "pushing" after 11 h). Workbench capacity was fine (CPU groups 4/8 and
  6/10 nodes) and this project was the only one building. `.gitignore` now lists `.local/`,
  `.cache/`, `.config/`, `.experiments/`, `.ipython/`, `.jupyter/`; the next builds took minutes.
- Second finding: line `models/champion/` (added 10-09) contradicted the header and, once the
  file was uploaded to CAI, dropped the champion from the image (build `53565b1d` answered
  "model_meta.json not found"). Removed; the champion stays out of Git through
  `.git/info/exclude`.
- **Endpoint verified.** Build `6a71fd85` (PBJ `cml_model` fix, slim context, champion),
  deployment `747288ff`, 1 vCPU / 2 GB: deployed in 30 s; keyframes scored in 0.3-0.4 s with the
  full guardrail trace (band P2, "engineer review required"); unknown frame -> `{"error"}`.
- `ogx-04` run `6frveadxpe1huj2q` ended FAILED (its build wait was the stuck `82d9633c`);
  registry version 1 stands.
- CDE: land (628) succeeded; bronze (631) "starting": the VC still holds Mule, Spend and Churn
  runs "running" since 10-12 plus their new nightly runs. Not touched.
- `reference.md` written for the Cursor skill (symptom -> cause -> fix, by service), including
  these two CAI findings.

## 2026-10-15 09:00 - shared resources released to this project (user request)

- On the user's instruction, other projects' resources were stopped so this project has the
  shared capacity:
  - CDE: killed runs 616, 618, 620, 630, 633 (Spark) and 614, 617, 619, 629, 632 (orchestration);
    paused the schedules of `rsingh-{casa-alb,churn-pred,coll-dlq,cxr,mule-acct,spend-anl}-orchestration`.
    Resume with `cde job schedule unpause --name <job>`; unpausing runs the last closed interval at once.
  - CAI: stopped model deployments of rsingh-coll-dlq, rsingh-mule-acct, rsingh-churn-prediction,
    rsingh-casa-alb, rsingh-spend-analytics (2) and rsingh-chest-x-ray-triage. Left running:
    `ogx-integrity`, and `credit-risk-model` in Federal-ML-VIZ-Workshop (not one of ours).
- Within a minute, the VC ran only this project: bronze run 631 moved from "starting" to running.
- `platform.py`: the CDE layer now also handles runs in "starting", pauses and resumes the
  project's Airflow schedules, and kills Spark children before orchestration runs.
  `ogx_dag.py`: `dagrun_timeout` 6 h and per-task `execution_timeout` 90 min (redeploy after 627).

## 2026-10-15 11:30 - forced retrain: experiment run 2, registry v2 deployed

- User asked why the CAI experiment showed one entry: `ogx-integrity` is one experiment with one
  run per training; only the 10-10 training had logged (10-09 predates MLflow logging; the
  trigger skipped since, drift cooldown 7 days and no new labels).
- `ogx-08` with `OGX_RETRAIN_FORCE=1` (run `zny3btn04ch62w2r`) -> `ogx-01` .. `ogx-03` in 5 min:
  TRAINED `gradient_boosting-hc-1.0.0-b1b3ad7-202610150436` (MLflow run 2, TEST AUROC 0.862,
  same data so same numbers), GATE_PASSED, REGISTERED **`ogx-corrosion` v2**.
- `ogx-04` (`ixjxpuh028rr28bn`): build `6b24fbfb` stopped reporting at "building" 92 s in (8 MB
  context, so not the image size this time); timed out at 2,400 s and ROLLED_BACK. Stopping the
  app (quota theory) changed nothing; an identical build from the API finished in 91 s.
  The 10-14 "pushing" build had the same signature (`updated_at` frozen 34 s in): the stall is
  intermittent on the platform side; the multi-GB `.local` context was a real but separate issue.
- Fixes: `deploy_champion.py` replaces a build that has not finished in `build_timeout_s` (600 s),
  up to `build_attempts` (3); `registry.register_version` returns the existing version for the
  same MLflow run (no duplicate on a retry).
- `ogx-04` re-run `akjur3w0uv04wwzc`: registry v2 re-used, build `d253630e` in 82 s, deployment
  `5a51afc1`, DEPLOYED event; 3 min end to end. Endpoint serves registry v2 at 0.4 s per call.
- The 10-09 champion carried no OOD limit; v2 does: across the 210-frame library, NA 72 / P2 118 /
  P1 20; OOD rejects 6 of 105 clean and 21 of 105 degraded frames (the noise/occlusion cases the
  frame checks pass, as GUARDRAILS.md intends). App restarted (stopped during the test).
- CDE DAG run 627 (business date 2026-10-08) **succeeded**: land 628, bronze 631 (waited for the
  VC until the cleanup, then ran), extract 636, silver 637, asset 638, gold 639, recon 640, each
  1-2 min. DAG job `rsingh-ogx-orchestration` redeployed from the (public again) repository
  resource `rsingh-ogx-pipeline` with the timeouts.

## 2026-10-16 13:40 - four nightly runs, then the project stops itself

- User asked why Airflow showed one run and the model stayed v2: the DAG had no schedule, and
  `ogx-08` correctly skipped on 10-15 ("drift ALERT within cooldown (0 of 7 days); 0 of 20 new
  labels; champion 0 of 30 days old"). User asked for nightly runs for four days, then a stop.
- DAG: `30 20 * * *` (02:00 IST), `start_date` 2026-10-15 20:30 UTC, `end_date` 2026-10-18 20:30
  UTC -> four runs, business dates 10-16 .. 10-19 (`data_interval_end` date for scheduled runs,
  `params.business_date` for manual ones). Calendar dates, not 10-09: the producer's event ids are
  `<tag>:<ms>`, so a backfill of 10-09 would duplicate the live readings of that morning.
  Scheduled runs add a stream branch before gold: `stream-produce` backfill of the day,
  `stream-bronze` and `stream-agg` with `--trigger available-now` (both tested from the 10-09
  checkpoints: runs 641, 642 succeeded). `lakehouse.json` `scheduled_dates` feeds `dim_date`.
  CDE shows the schedule (next logical date 2026-10-15T20:30Z). No CAI retrain is expected in the
  window (cooldown ends 10-22); `ogx-05` scores each night's keyframes.
- CAI job `stop-ogx-project` (`ci/project_stop.py`, `0 3 20 10 *` America/Los_Angeles = 10-20
  15:30 IST, after that day's ogx-05/08): `platform.py stop --only cai,nifi`, then pauses itself.
  `platform.py` now runs inside CAI (`CDSW_API_URL` / `CDSW_APIV2_KEY`, no `__file__`, `-f`
  argument, no `sys.exit(0)`). Dry run inside CAI (`OGX_STOP_DRY_RUN=1`) succeeded.

## 2026-10-16 15:55 - project stopped (user request), nightly window cancelled

- `platform.py stop`: app stopped, model deployment `5a51afc1` stopped, NiFi group stopped
  (0 running / 10 stopped), CDE schedule `rsingh-ogx-orchestration` paused (no run tonight), no
  active CDE runs, streaming jobs not running.
- Found while verifying: CAI API v2 accepts `{"paused": true}` and ignores it; the "paused"
  ogx-05/08 schedules were still live. `platform.py` now clears the cron on stop and sets it back
  from `platform.json` on start; schedules of ogx-05, ogx-08 and `stop-ogx-project` are cleared.
- Cursor rule `.cursor/rules/project-start-stop.mdc` (always applied): start/stop/status requests
  go through the script. With it, from the sibling repos' lessons in the skill: renamed to
  `scripts/platform_ctl.py` (`scripts/platform.py` shadowed the stdlib `platform` for scripts run
  from `scripts/` on Linux), and CDE schedules resume with `cde job schedule unpause` (the CLI has
  no `resume`).
- Restart: `python scripts/platform_ctl.py start` (CAI schedules, model, app; NiFi; CDE schedule
  resume; its `end_date` 2026-10-18 20:30 UTC still applies, so move it to run more nights).

## 2026-10-23 19:25 - nightly window moved to 10-23 .. 10-26, project started

- The 10-16 .. 10-19 window never ran (stopped before the first run). DAG `start_date` 2026-10-22
  20:30 UTC, `end_date` 2026-10-25 20:30 UTC -> four runs at 02:00 IST, business dates 10-23 ..
  10-26; `lakehouse.json` `scheduled_dates` to match (feeds `dim_date`). Pushed, then
  `deploy_dag.sh`: CDE shows the new start/end; no run fires on unpause (first interval ends
  2026-10-23 20:30 UTC).
- `platform_ctl.py start` would have started the continuous `stream-bronze` / `stream-agg` runs,
  while each scheduled DAG run starts the same jobs (available-now) on the same checkpoints. Start
  now leaves streaming off while a CDE schedule window is open (end + one daily interval).
- Model restart of `5a51afc1` (stopped 10-16): HTTP 500 `restartModelNotFound`, although API v2
  still lists the deployment. `platform_ctl.py start` now creates a new deployment of the same
  build when that happens: `2cf26d29` on build `d253630e` (registry v2), deployed in ~30 s, a
  keyframe call answers P2 in 0.2 s.
- Status after start: app running, model deployed, ogx-05 `0 2 * * *`, ogx-08 `30 2 * * *`, NiFi
  9 running / 1 stopped ("Hold failures", by design), CDE schedule active, streaming off.
  `ogx-08` may retrain this window: the drift cooldown ended 10-22.

## 2026-11-02 19:50 - Agentic Integrity Monitor built; CAII endpoint loaded but not routing

- New, separate CAI app "OGX Agentic Integrity Monitor" (`agents/`, `agent_app/`), following the
  AMP "Agentic Oil and Gas Site and Well Monitor": pre-screen, three chained agents, ticket drafts,
  LLM guardrails, human review. Not deployed to CAI yet (`ci/setup_cai.py --agent-app`).
  docs/AGENTIC_MONITOR.md. 58 tests pass. Without an LLM it runs rule-based (verified on live Impala).
- CAII: compute cluster `rsingh-ogx-compute`, service `rsingh-ogx-inference` (third attempt),
  GPU group g4dn.2xlarge. g5/g6 do not provision in federal-cdp-env (ap-south-1). Model
  `Qwen/Qwen2.5-7B-Instruct-AWQ` in the AI Registry, endpoint `ogx-llm`.
- The endpoint answered once ("OK", 2.1 s), then every path returns an empty HTTP 503 from
  istio-envoy, with or without a token, although describeEndpoint shows Loaded and 1 ready
  replica. Deleting the endpoint and deploying it again did not help. The EKS API is not reachable
  from the laptop and local AWS credentials are invalid, so the pods have not been inspected.
- Scaling 1 -> 0 -> 1 with updateEndpoint creates new revisions that never get the single GPU node
  while the old revision holds it; delete and deploy instead.
- `platform_ctl.py` gains layer `caii` (stop deletes `ogx-llm`, start deploys it).

## 2026-11-02 21:45 - CAII torn down to stop GPU cost

- Deleted endpoint `ogx-llm`, service `rsingh-ogx-inference` and compute cluster
  `rsingh-ogx-compute` (verified absent). Kept: the two AI Registry models (storage only).
  `config/inference.json` has no domain or endpoint, so the app runs rule-based and the
  `platform_ctl.py` `caii` layer reports "none".
- Next attempt needs, from an AWS admin: which GPU types ap-south-1a/b/c offer to this VPC and the
  G/VT vCPU quota. Then a CPU-only service, a GPU group of an offered Ampere+ type (L4/A10G), and
  the unquantised Qwen2.5-7B (docs/AGENTIC_MONITOR.md).

## 2026-11-02 21:55 - Agentic Integrity Monitor deployed to CAI

- Pushed 0c789f6. The push ran `ogx-integrity-mlops`, whose CAI step only prints a notice (no
  CAI_URL secret), so the code was pulled with a temporary job running `ci/sync_code.py` alone
  (running ogx-00 would have started the ogx-01..04 chain); the job was deleted after.
- `ci/setup_cai.py --agent-app`: application "OGX Agentic Integrity Monitor" (51a5-6xvn-amsk-z8rm,
  subdomain rsingh-ogx-agents, 1 vCPU / 4 GB) RUNNING, Streamlit health ok; rule-based until CAII
  returns. `platform_ctl.py status`: Workbench stopped, model deployed, ogx-05/ogx-08 scheduled.

## 2026-11-05 18:15 - Spark capability notebook

- `notebooks/ogx_spark_demo.ipynb`, after the sibling demos' notebooks: lakehouse and audit, one day of
  drone video bronze to silver, the extractor re-run on the executors (matches silver exactly), the
  wrong-tag flight by GPS distance join, Iceberg snapshots and time travel on production (read-only),
  create / schema evolution / MERGE / rollback on a scratch table, and corrosion scoring with the
  champion and its guardrails through `mapInPandas`.
- Writes only to the scratch Hadoop catalog `ogx_demo` under `rsingh_ogx/notebook_scratch` (outside
  the metastore), deleted by the last cell; starts no jobs, so the pipelines are not disturbed.
- Verified end to end locally (Spark 4.0.1, warehouse of `run_local.py` for 2026-10-04..06, date
  2026-10-06: 25 keyframes scored, 1 NA, 2 P1). Not yet run in a CAI Spark 3.5.4 session.

## 2026-11-16 12:20 - Project stopped ("stop all")

- `platform_ctl.py stop` (project scope, all layers): stopped both CAI apps and model deployment
  `c35a6e90`, cleared the ogx-05/ogx-08 crons, stopped the NiFi alarm router, paused the CDE
  schedule `rsingh-ogx-orchestration`. No CDE runs were active; CAII has no endpoint.
- Status read back: apps APPLICATION_STOPPED, model not deployed, schedules none, NiFi 0 running /
  10 stopped, CDE schedule paused, streaming off. Shared services untouched.
- "start all" = `platform_ctl.py start`: restores the above and starts the two streaming jobs from
  their checkpoints (the DAG window is closed). The producer is not started.

## 2026-11-16 17:25 - Project started ("start all")

- `platform_ctl.py start` (project scope, all layers): CDE schedule unpaused, streaming jobs
  started from their checkpoints (stream-bronze run 1239, stream-agg run 1240), NiFi alarm router
  started, ogx-05/ogx-08 crons set, both CAI apps started.
- Model deployment `c35a6e90` was not restartable (`restartModelNotFound`); start created
  `8d72486e` on the same build `dbd7ea79`.
- Status read back after 2 min: apps APPLICATION_RUNNING, model deployed, schedules set, NiFi
  9 running / 1 stopped ("Hold failures", by design), both streaming runs running, DAG schedule
  active. Producer not started.

## 2026-11-18 01:55 - Project stopped again

- `platform_ctl.py stop` (project scope, all layers): stopped both CAI apps and model deployment
  `9250d073` (build `eb3b5a1c`, newer than the `dbd7ea79` started on 11-16, so a retrain/redeploy
  ran in between), cleared the ogx-05/ogx-08 crons, stopped the NiFi alarm router, paused the CDE
  schedule, killed streaming runs 1239/1240 (checkpoints kept).
- Status read back: apps APPLICATION_STOPPED, model not deployed, schedules none, NiFi 0 running /
  10 stopped, CDE schedule paused, no active runs. Shared services untouched.

## 2026-12-08 20:35 - Project started ("start all") with the live feed

- Before (`status --scope platform`, 20:22): Kafka and NiFi Data Hubs AVAILABLE (NiFi 3 of 3
  nodes CONNECTED, nifi0 back since the 11-26 disconnect), `federal-impala-1` Running, CDE VC
  AppInstalled, CAI workspace upgrade:finished. `federal-flink` was STOPPED; the user started it
  from the UI meanwhile (not this session; Flink is not an OGX dependency). After: all AVAILABLE.
- `platform_ctl.py start` (project scope, all layers): CDE schedule unpaused, streaming runs 1594
  (stream-bronze) and 1595 (stream-agg) resumed from their checkpoints, NiFi alarm router started
  (all queues empty beforehand; "Hold failures" stopped again), both CAI apps started.
- CAI 2.1.0: the cron PATCH failed with HTTP 500 (`engine_or_runtime` check) on jobs migrated with
  `engine_image_id` "0". Fixed in `platform_ctl.py`: the PATCH resends the job's
  `runtime_identifier`; ogx-05/ogx-08 crons set.
- Model deployment `9250d073` not restartable (`restartModelNotFound`); start created `2e6ea57f`
  on the same build `eb3b5a1c`.
- Status read back (20:37): apps APPLICATION_RUNNING, model deployed, crons set, NiFi 9 running /
  1 stopped, runs 1594/1595 running, DAG schedule active (window closed, no runs fire).
- Capacity: VC quota 100 CPU / 300 Gi; only runs 1594/1595 active. Each of the two streams and the
  producer is at most 18 CPU / ~40 Gi (driver 2c/4g + up to 4 executors 4c/8g), ~54 CPU / ~120 Gi
  together. Fits; no size change.
- Live producer: CDE run 1596 (`--mode live --duration 10800`, producer run `live-94ade5e9`),
  started 20:41, feed until about 23:42 IST.
- Proof (event_date 2026-12-08; Kafka offsets via the SMM API, port 9093 closed from the laptop):
  - 20:46: telemetry offsets 5,616,200 -> 5,625,720, alarms 108 -> 114, ogx.alarm.priority
    43 -> 52 (NiFi routed); bronze sensor_reading today 9,323, scada_alarm 6; windows 1-min 598
    (to 15:14 UTC), 15-min 200.
  - 20:55: telemetry offsets 5,648,076, bronze today 30,883, latest event 15:24:50 UTC; windows
    1-min 1,999 (to 15:24 UTC), 15-min 400. Control vs bronze for closed minutes: telemetry
    9,800 = 9,800 (5 minutes), alarms 6 = 6, 0 mismatched minutes.
  - Quarantine empty (`bronze.stream_quarantine` was never written). Older dates unchanged
    (2026-10-04..10-26 sensor_reading and scada_alarm counts identical to the baseline).
  - Workbench Asset 360 and Sensors read the batch tables (gold.fact_sensor_daily,
    dash_sensor_daily), latest business date 2026-10-26: today's live readings show there only
    after a batch run for 2026-12-08.

## 2026-12-08 21:01 - Batch for 2026-12-08 (live day), stage by stage

- Manual DAG run 1597 (`cde job run --name rsingh-ogx-orchestration --config-json
  '{"business_date": "2026-12-08"}'`) "succeeded" in 3 s and did nothing: its logical date
  (2026-12-08) is past the DAG's `end_date` (2026-10-25 20:30 UTC), so Airflow 2.11.2 created 0 task
  instances (read over the Airflow REST API). A manual DAG run only works inside the window;
  `end_date` left as is. DAG docstring and README "Demo day" now point to the stage-by-stage path.
- Ran the DAG's seven stages as CDE jobs, one at a time, with the DAG's arguments
  (`--business-date 2026-12-08 --landing <landing> --db-prefix rsingh_ogx --pipeline-run
  manual-stages-20261208T2107`, bronze `--mode normal`); no stream tasks. Before each stage:
  active runs 1594/1595/1596 only, headroom 46 CPU / 147 Gi vs 18 / 51 per stage at its max.
  land 1598, bronze 1599, extract 1600, silver 1601, asset 1602, gold 1603, recon 1604: all
  succeeded (21:07 - 21:18 IST). Streams 1594/1595 and producer 1596 untouched.
- `run_semantic.py --engine impala --steps views,check --dates 2026-12-08`: views recreated, KPI
  consistency 9 MATCHED, 0 MISMATCH. No INVALIDATE METADATA needed.
- KPIs 2026-12-08 (feed 20:41 - ~21:16 IST at gold time): IRE 27.89 over 223 assets (1 abstained,
  stuck sensor); UNC 100.0 % (34 / 34 objects); TTR 2 severe defects, risk order avg 19.3 h (max
  20.3), calendar order avg 29.1 h (max 30.4). Workbench sources list 2026-12-08 as the latest
  date; dash_sensor_daily 200 sensors, 76,364 readings (1 stuck, 6 breaching, 1 unit change).
- Recon 2026-12-08 (`ref.recon_results`): bronze 12, silver 5, semantic 9, stream 4 MATCHED; one
  MISMATCH, not added to `config/expected_recon.json`: stream / sensor_window / window_records,
  bronze 83,682 vs 1-minute windows 65,881.
  - Cause (defect in `stream_telemetry_agg.py`, live mode only): both window sizes share one
    aggregation with the 10-minute watermark on `w_end`. The 15-minute windows' ends run up to
    15 minutes ahead of event time, so after each quarter hour starts the watermark passes the
    current 1-minute windows and their readings are dropped: minute 1 of each quarter 83 %
    windowed, minutes 2-4 0 %, the rest 99-100 %. 15-minute windows are complete (43,274 of
    43,400 readings to 15:30 UTC), and gold `fact_sensor_daily` reads only those, so the Workbench
    figures hold. The October dates matched because an available-now run aggregates a day in one
    micro-batch before the watermark moves.
  - Fix (not applied; needs a stream-agg restart on a new checkpoint): one aggregation per window
    size, each with its own watermark.
- Rerun plan after producer 1596 ends (~23:42 IST): the same seven stages for 2026-12-08 with a new
  pipeline-run id, then `run_semantic.py --engine impala --steps views,check --dates 2026-12-08`.
  Every stage replaces the date's data (landing folder deleted and rewritten, bronze/extract/
  silver/asset/gold date partitions replaced, silver.erp_asset MERGE touches only changed rows,
  recon replaces its rows), so the rerun is idempotent. Not run yet.

## 2026-12-09 01:10 - Batch for 2026-12-08 rerun on the full live feed

- Producer run 1596 succeeded (CDE 15:11:12 - 18:12:15 UTC, 20:41 - 23:42 IST). Streams caught up
  before the rerun: two reads 3.5 min apart (00:51, 00:55 IST) identical, bronze.sensor_reading
  432,200 rows for 2026-12-08 (last event 18:11:55 UTC), scada_alarm 6; silver last merge 18:13:01
  UTC, last 15-minute window 18:00 - 18:15 merged.
- Seven stages as CDE jobs with the DAG's arguments, pipeline-run `manual-stages-20261209T0056`:
  land 1605, bronze 1606, extract 1607, silver 1608, asset 1609, gold 1610, recon 1611, all
  succeeded (00:55 - 01:08 IST). Headroom before each: active 1594/1595 only, 64 CPU / 198 Gi.
- `run_semantic.py --engine impala --steps views,check --dates 2026-12-08`: KPI consistency 9
  MATCHED, 0 MISMATCH.
- KPIs 2026-12-08 (full feed): IRE 28.43 over 223 assets (1 abstained); UNC 100.0 %; TTR 2 severe
  defects, risk order avg 19.3 h (max 20.3), calendar order avg 29.1 h (max 30.4). Workbench
  latest date 2026-12-08; dash_sensor_daily 200 sensors, 431,317 readings, 2,600 windows (1 stuck,
  6 breaching, 1 unit change, 3,408 late readings).
- Recon 2026-12-08: bronze 12, silver 5, semantic 9, stream 4 MATCHED; one MISMATCH as expected and
  not added to `config/expected_recon.json`: stream / sensor_window / window_records, bronze 432,200
  vs 1-minute windows 339,687.
- Same defect, also in the 15-minute windows: they hold 431,317 of 432,200 readings. Each quarter
  hour loses 57 - 89 readings sent up to 8 min late (max lateness 485 s) that arrive after the
  quarter ends: the shared watermark is 5 min past the closed quarter as soon as the next starts.
  No recon check covers it; gold `fact_sensor_daily` (and the Workbench sensor counts) are short by
  the same 883 (0.2 %). The per-size fix keeps a closed quarter ~9 min (global watermark = the
  minimum, set by the 1-minute branch).

## 2026-12-09 01:25 - stream-agg fix deployed (one aggregation per window size), 12-08 repaired

- Code: merge commit `1d63ce0` (branch `fix/agg-per-size-watermark`, `15e43dd`): one aggregation
  per window size with its own watermark (`spark.lateness` in `config/streaming.json`, 10 min
  each), unioned before the unchanged foreachBatch MERGE; `multipleWatermarkPolicy` min; new
  checkpoint `agg_v2`, `--resume-from agg`; `--repair-date`. `tests/test_stream_agg.py` reproduces
  the live-mode drop (2 passed on Spark 3.5.4 / Iceberg 1.5.2 and 4.0.1 / 1.10.0; skipped in the
  cai-mlops gate). October backfill (10-04..10-08) through main and the branch: 1,536,000 windows
  each, identical in every column but `_updated_at` / `_batch`.
- Cut-over with no data flowing (producer 1596 ended, latest bronze snapshot
  `2845713463807517893` at 18:12:02 UTC): killed only run 1595 (stream-bronze 1594 left running);
  normal merge + push; `cde repository sync` -> resource `rsingh-ogx-pipeline` signature
  `1d63ce081fda` = the merge commit (it was on `fe9a870`, 10-23; nothing the jobs read had changed
  since); `deploy_streaming.sh create`: only the agg job's args changed (bronze and produce
  identical, compared before/after).
- Old checkpoint read through temporary Impala external text tables over `agg/commits` and
  `agg/offsets` (dropped after; no S3 credentials on the laptop): last commit 371, `offsets/371`
  Iceberg offset snapshot `2845713463807517893` position 1 = its added-data-files (read in full).
  Run 1612 (stream-agg on `agg_v2`) logged `resuming after agg batch 371, snapshot
  2845713463807517893`, the same snapshot; `agg_v2/commits/0` written (start offset, no new snapshot
  yet) before anything else ran; `agg` still ends at batch 371.
- Old checkpoint `checkpoints/agg` is superseded and kept (not deleted): batches 271..371 on disk.
- Repair run 1613 (`--repair-date 2026-12-08`, 1-minute windows only, while no snapshots arrived;
  no commit conflict): 1-minute windows 28,999 / 339,687 readings -> 36,200 / 432,200 = bronze.
  The driver stdout of this CDE build is truncated, so the counts come from the table.
- Recon rerun for 2026-12-08 only (run 1614, pipeline-run `manual-recon-20261209T0119`): bronze 12,
  silver 5, semantic 9, stream 5 MATCHED, 0 MISMATCH; window_records 432,200 = 432,200. Unchanged by
  the repair (before/after fingerprints): 15-minute windows (2,600 / 431,317), gold
  `fact_sensor_daily`, `fact_asset_risk_daily`, TTR, dash_sensor_daily; KPI check 9 MATCHED
  (IRE 28.43, UNC 100 %, 2 severe).
- Open: the 883 readings missing from 12-08's 15-minute windows (and gold) are not repaired; that
  needs `--repair-date 2026-12-08 --repair-sizes "15 minutes"` and a gold + semantic + recon rerun.
- Running: stream-bronze 1594, stream-agg 1612.

## 2026-12-09 03:10 - Recon check per window size; 12-08 15-minute windows repaired, gold rerun

- Recon (commit `8b9a97a`): `window_checks` compares bronze readings of the date with the sum of n
  in each window size: `window_records` (1-minute, wording unchanged) and new `window_records_15m`;
  readings missing from a size are LATE when no more are missing than were sent past that size's
  lateness (`spark.lateness`, 10 min), else MISMATCH. `tests/test_recon_windows.py` (plain local
  Spark, 4 tests: complete MATCHED, on-time readings lost from a closed quarter MISMATCH, readings
  past the lateness LATE, more missing than late MISMATCH).
- Local chain (10-04..10-08, `config/ci.yaml`, scratch warehouse): recon from the old code, then
  from the new code on the same warehouse. 0 existing rows changed; one new row per date, all
  MATCHED (`window_records_15m` 576,000 = 576,000). `config/expected_recon.json` does not exist in
  this repo; nothing to change. Found on the way: `run_local.py all` stops at stage `outcomes`
  (`cde/jobs/build_outcomes.py` is not in the repo); the stages were run by name instead. Not fixed.
- Cluster, after `cde repository sync` (signature `8b9a97a`): recon run 1624 for 2026-12-08 showed
  the new check catching the defect: `window_records_15m` MISMATCH, bronze 432,200 vs 431,317
  (`window_records` MATCHED 432,200).
- Repair run 1625 (`--repair-date 2026-12-08 --repair-sizes "15 minutes"`; no producer, latest
  bronze snapshot unchanged, no commit conflict): 15-minute windows 2,600 / 431,317 -> 2,600 /
  432,200; 1-minute windows untouched.
- Gold run 1626 (pipeline-run `manual-gold-20261209T0304`), `run_semantic.py --engine impala
  --steps views,check --dates 2026-12-08` (9 MATCHED), recon run 1627
  (`manual-recon-20261209T0304`): bronze 12, silver 5, semantic 9, stream 6 MATCHED, 0 MISMATCH;
  `window_records_15m` 432,200 = 432,200. Workbench readings 431,317 -> 432,200.
- Before/after (gold, 12-08): readings +883 on 197 of 200 sensors (0 - 14 each), every one of them
  a late reading (late_readings 3,408 -> 4,291, the same +883 per sensor): the recovered readings
  are the ones sent minutes late that the old watermark dropped. bar_readings 2,153 -> 2,161
  (PI-105A unit change). Means moved by at most 0.081; one max changed (VI-115B 2.5792 -> 2.6409,
  still no breach); sum of window slopes 22.54 -> 17.32. Windows (2,600), breach windows (78),
  stuck windows (13) unchanged. No stuck, breach or abstain flag changed (stuck VI-112B; breaching
  CP-PL03-027/041/052, VI-105A, VI-117B, VI-203; abstained OGX-10000096 P-112B). IRE 28.429 over
  223 assets, 1 abstained, unchanged: the rule score uses breach/stuck window counts, wall loss and
  work orders, not readings or means; `fact_asset_risk_daily` identical row for row. UNC 34 / 34
  and TTR (risk avg 19.32 h / max 20.27, calendar 29.07 / 30.37) unchanged.
- Running: stream-bronze 1594, stream-agg 1612 (idle; no producer).

## 2026-12-09 10:38 - Project stopped until the evening demo; run_local "outcomes" removed

- `platform_ctl.py status`, `stop --dry-run`, `stop` (project scope, all layers; the plan shown the
  night before): CAI apps "OGX Integrity Workbench" / "OGX Agentic Integrity Monitor" stopped, model
  `ogx-integrity` deployment `2e6ea57f` stopped, ogx-05 / ogx-08 crons cleared, NiFi "OGX - SCADA
  Alarm Router" 0 running / 10 stopped, DAG schedule paused, runs 1594 (stream-bronze) and 1612
  (stream-agg) killed. Checkpoints (`checkpoints/bronze`, `checkpoints/agg_v2`), data and topics
  kept. Status after: every layer stopped, no active OGX runs. Shared services and the other
  demo's run 1615 (`rsingh-spend-anl-orchestration`, already ended) not touched.
- `scripts/run_local.py`: stage `outcomes` (`build_outcomes.py`, never built; PLAN_REVISED marks
  it NOT BUILT) removed from STAGES and the usage line, so `run_local.py all` no longer stops after
  gold. Also removed from `cde/scripts/deploy_jobs.sh` (it would create a CDE job on a missing file;
  no `rsingh-ogx-outcomes` job exists in CDE). `run_local.py all --dates 2026-10-04` with
  `config/ci.yaml` in a scratch warehouse: exit 0, land, stream, bronze..gold, recon 33 MATCHED /
  0 MISMATCH, semantic 9 MATCHED. pytest: 62 passed, plus the 2 stream-agg Spark tests passed.
- Restart planned ~19:30 IST for the 21:00 IST demo (on request).

## 2026-12-09 14:05 - Project started for the 21:00 IST demo, live feed until 22:30 IST; batch rehearsal

- Preflight (`lakehouse-project-start/scripts/preflight.py`): tree clean, no shared-platform changes
  since the 10:38 stop, `.env` matches `federal.env`, DAG window closed (end 2026-10-25). OGX is not
  in the platform `config/projects.json` (future upgrades will not stop it first).
- `status --scope platform`: federal-kafka, federal-nifi, federal-flink AVAILABLE (Flink not used by
  OGX), CDE VC AppInstalled, federal-impala-1 Running, CAI workspace up (last operation
  renew:finished). None touched.
- `start --dry-run`, `start` (project scope): crons set, NiFi 9 running / 1 stopped, DAG schedule
  unpaused (window closed: fires nothing), streams started: stream-bronze 1640 on `bronze`,
  stream-agg 1641 on `agg_v2`. Model: restart of `2e6ea57f` -> `restartModelNotFound`; the new
  deployment POST answered HTTP 500 "context deadline exceeded" (API gateway 30 s) yet created
  `015cb201`, which failed after 2 min with no reason given; `platform_ctl.py` stopped there, so
  the two apps were started with its own client afterwards. One more deployment of build
  `eb3b5a1c` (1 vCPU / 2 GB, 1 replica): `92393130` deployed in 40 s.
- stream-agg resume: `agg_v2` held only batch 0 (Iceberg start offset, snapshot -1; no snapshot had
  arrived before the 10:38 stop), so `--resume-from agg` applied again, as designed (it is ignored
  only once `agg_v2` has read a snapshot), from the same point: after bronze snapshot
  `2845713463807517893`. CDE driver stdout is truncated, so verified from the tables: 12-08 windows
  unchanged (432,200 both sizes, nothing read twice); `agg_v2` at batch 2 on today's snapshot
  `5340395822046820873`; settled minutes bronze = windows (nothing skipped).
- Headroom: only 1640/1641 active; 2 streams + producer + 1 stage at max = 72 CPU / 204 Gi of
  100 / 300. Producer run 1642 submitted 14:10:21 IST, `--duration 29979` (ends 22:30 IST, plus
  pod start-up), producer_run `live-78533927`, first readings 08:41 UTC (14:11 IST).
- Flow proofs: 14:15 IST bronze 12-09 8,721, windows 600 (1 min) / 200 (15 min); 14:25 IST
  telemetry offsets +24,173, bronze 32,676, windows 2,600 / 400, control vs bronze telemetry
  14,000 = 14,000 (6 minutes), alarms 6 = 6, settled minutes bronze 6,800 = windows 6,800, no
  quarantine, 12-08 unchanged. A minute's control message is held ~8 min (max lateness + 5 s), so
  control totals start ~9 min into the feed. NiFi routed the 6 alarms at the start; alarms are rare.
- Rehearsal for 2026-12-09 (pipeline-run `rehearsal-stages-20261209T1500`): land 1643, bronze 1644,
  extract 1645, silver 1646, asset 1647, gold 1648, recon 1649, all succeeded, 14:59:41 - 15:10:59
  IST (681 s, ~11 min); headroom before each 46 CPU / 147 Gi (active 1640/1641/1642 only).
  Semantic views + check: 9 MATCHED. KPIs: IRE 30.34 over 223 assets (1 abstained); UNC 100 %;
  TTR 2 severe defects, risk order avg 21.0 h (max 24.5), calendar 29.3 h (max 31.0). Workbench
  latest date 2026-12-09, 200 sensors, 133,482 readings at gold time.
- Recon 2026-12-09: bronze 12, silver 5, semantic 9, stream 4 MATCHED; 2 MISMATCH:
  `window_records` and `window_records_15m`, bronze 140,692 vs windows 138,279 each. Cause: recon on
  a live stream counts readings bronze has committed that stream-agg (60 s trigger) has not merged
  yet, about one minute of feed (2,413). Not a loss: settled minutes (before 09:30 UTC) bronze
  117,200 = 1-minute 117,200 = 15-minute 117,200; at 15:12 IST bronze 145,484 vs windows 143,098
  (the newest minute). The window checks have no "still arriving" rule (stream_records has one).
  Fix proposed, not applied.

## 2026-12-12 14:00 IST - Project stopped

- `status`, `stop --dry-run`, `stop`, `status` (project scope). Stopped: both CAI apps, model
  deployment `92393130`, crons of ogx-05/ogx-08 cleared, NiFi alarm router (0 running, 10 stopped),
  DAG schedule `rsingh-ogx-orchestration` paused, stream-bronze 1640 killed. No CDE runs active.
  Shared services not touched. Data, topics and checkpoints kept.
- Live producer 1642 had finished on its own (succeeded, 2026-12-09 17:01 UTC / 22:31 IST).
- stream-agg 1641 had failed on its own 2026-12-11 01:37 UTC: S3 `UnknownHostException`
  (temporary DNS failure resolving the bucket endpoint), not a code fault. Checkpoint `agg_v2` is
  kept, so the next `start` resumes it; check settled minutes bronze = windows after the restart.
- CAII: compute cluster and service absent, as left on 2026-11-02; apps rule-based. The registry
  model, kept at that teardown, now also shows absent in `caii_ctl.py status` (2026-12-09).

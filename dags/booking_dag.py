"""Scrape Booking.com comp-set prices with Playwright, inside a KPO pod.

Shape of this DAG, and why:

    publish_script  ->  scrape[window]  (mapped, one task per date window)

`scrape_booking.py` cannot be imported here. It needs Playwright and a Chromium
build, neither of which is in the Airflow image, and a module-level import of it
would break DAG PARSING in the dag-processor (which only imports files to find
DAG objects — it never runs the scrape). So the scraper runs in the upstream
Playwright image via KubernetesPodOperator, and this file imports only Airflow
and the stdlib.

That raises a delivery problem: a KPO pod is built from the operator's own
arguments and does NOT inherit the executor's worker pod template, so it cannot
see /opt/airflow/dags/repo/dags/ — the git-sync'd folder is a per-pod emptyDir.
`publish_script` bridges the gap. It runs in a worker pod (which CAN read the
synced file) and copies the source into a ConfigMap that the KPO pod mounts.

Git therefore stays the single source of truth: the ConfigMap is a cache
refreshed on every run, keyed by content digest for provenance, and never an
independent copy to be edited by hand.

Requires the RBAC from deployment/templates/rbac-script-configmap.yaml — the
worker ServiceAccount has no configmap access by default.
"""
from __future__ import annotations

import hashlib
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.decorators import dag, task
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import models as k8s

log = logging.getLogger(__name__)

# --------------------------------------------------------------------------- config

# Note the /python in the repository path. Microsoft publishes one image family
# per language binding, and the bare `mcr.microsoft.com/playwright` is the
# Node.js one: it carries the browsers but has no `python` on PATH and no
# playwright Python module, so a pod using it dies at container init with
# `exec: "python": executable file not found in $PATH`.
#
# What these images DO contain: python3, the browser binaries under
# /ms-playwright, and the ~100 apt packages they need. What they do NOT contain:
# the `playwright` Python package itself. Verified by an unbounded `find /` in
# both v1.47.0-jammy and v1.66.0-jammy — Microsoft leaves the thin language
# binding to each project's own pin. So an init container pip-installs it into a
# shared emptyDir and the scraper imports it via PYTHONPATH. A ConfigMap cannot
# carry it: 1MiB cap, and the wheel bundles a Node driver binary.
#
# PLAYWRIGHT_VERSION must match the image tag. The library insists on one exact
# Chromium revision — 1134 for 1.47.0, which is what this image ships — and a
# mismatch fails at launch with "Executable doesn't exist at
# .../chromium_headless_shell-<n>", the same error the desktop hit running
# library 1.49.1 against chromium-1134. Bump the two as a pair, never one alone.
IMAGE = "mcr.microsoft.com/playwright/python:v1.47.0-jammy"
PLAYWRIGHT_VERSION = "1.47.0"
PYLIB_MOUNT = "/pylib"
BROWSERS_PATH = "/ms-playwright"

SCRIPT_NAME = "scrape_booking.py"
SYNCED_SCRIPT = Path("/opt/airflow/dags/repo/dags") / SCRIPT_NAME
CONFIGMAP_NAME = "booking-scraper-src"       # must be listed in values.yaml
SCRIPT_MOUNT = "/opt/scraper"

DESTINATION = "Predeal, Romania"
DEST_SLUG = "predeal"
DATA_ROOT = "/opt/airflow/data/booking"

# One mapped task per window, so a window that comes back short can be retried
# on its own. Format is checkin:checkout, matching the script's --window.
WINDOWS = [
    "2026-12-20:2026-12-27",
    "2027-01-02:2027-01-05",
]


# --------------------------------------------------------------------------- tasks

@task
def publish_script() -> list[list[str]]:
    """Publish the scraper into a ConfigMap and return one argv list per window.

    Returning the full argv matrix — rather than a path for the KPO task to
    interpolate with Jinja — is deliberate. `{{ ti.xcom_pull(...) }}` inside a
    MAPPED task's template resolves relative to that task's own map_index, so it
    finds nothing for an upstream task stored at map_index=-1 and renders the
    literal string "None" into argv. Expanding over this return value instead
    lets Airflow resolve the XComArg natively, and makes the dependency real
    rather than something a template happens to imply.

    The output directory is computed here rather than from `{{ ds }}` because
    Airflow 3 allows runs with a NULL logical_date (and `airflow dags trigger`
    creates one by default), so `ds` is not always available. The scrape date is
    also the more honest key for this data — it is when prices were observed.
    """
    from kubernetes import client, config
    from kubernetes.client.exceptions import ApiException

    source = SYNCED_SCRIPT.read_text(encoding="utf-8")
    digest = hashlib.sha256(source.encode()).hexdigest()[:12]

    config.load_incluster_config()
    namespace = Path(
        "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
    ).read_text().strip()

    body = client.V1ConfigMap(
        metadata=client.V1ObjectMeta(
            name=CONFIGMAP_NAME,
            labels={"app.kubernetes.io/managed-by": "airflow-dag",
                    "scraper-sha": digest},
        ),
        # Single, fixed key, so a strategic-merge patch replaces it cleanly and
        # no stale keys accumulate. Renaming the key would need a delete first.
        data={SCRIPT_NAME: source},
    )

    v1 = client.CoreV1Api()
    try:
        v1.patch_namespaced_config_map(CONFIGMAP_NAME, namespace, body)
        log.info("Patched ConfigMap %s (sha %s)", CONFIGMAP_NAME, digest)
    except ApiException as e:
        if e.status != 404:
            raise
        v1.create_namespaced_config_map(namespace, body)
        log.info("Created ConfigMap %s (sha %s)", CONFIGMAP_NAME, digest)

    scrape_date = datetime.now(timezone.utc).date().isoformat()
    out_dir = f"{DATA_ROOT}/{DEST_SLUG}/{scrape_date}"
    log.info("sha %s -> output directory %s", digest, out_dir)

    return [
        [
            f"{SCRIPT_MOUNT}/{SCRIPT_NAME}",
            "--destination", DESTINATION,
            "--window", window,
            "--out-dir", out_dir,
        ]
        for window in WINDOWS
    ]


# --------------------------------------------------------------------------- dag

@dag(
    dag_id="booking_comp_scrape",
    description="Booking.com comp-set prices for the Vila Dumi comp set",
    # Manual only for now. Give it a cron once a full run has been observed
    # end to end; see the completeness caveat in the README section for this DAG.
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    # One browser at a time. The scraper's own design rules call for low
    # frequency and one browser at a time, and these are 4-core Pis.
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=10),
    },
    tags=["booking", "scraper", "comp-set"],
)
def booking_comp_scrape():
    published = publish_script()

    KubernetesPodOperator.partial(
        task_id="scrape",
        image=IMAGE,
        # The image's entrypoint is not python, so be explicit. `python3`, not
        # `python`: the Ubuntu-based image provides only the versioned name.
        cmds=["python3"],
        # No XCom from the pod: the output path is known to the DAG already, so
        # there is nothing to return. This also means NO xcom sidecar is
        # injected — one less container, and no exec through the API server.
        do_xcom_push=False,
        # Installs the one missing piece before the scraper container starts.
        # Its own container rather than a shell wrapper around cmds, so that an
        # install failure shows up as init:Error instead of masquerading as a
        # scrape failure, and so `arguments` stays a clean per-window list for
        # .expand() below. Same image, so no extra pull.
        init_containers=[
            k8s.V1Container(
                name="install-playwright",
                image=IMAGE,
                command=["pip3", "install", "--no-cache-dir",
                         "--no-warn-script-location",
                         "--target", PYLIB_MOUNT,
                         f"playwright=={PLAYWRIGHT_VERSION}"],
                volume_mounts=[
                    k8s.V1VolumeMount(name="pylib", mount_path=PYLIB_MOUNT),
                ],
                resources=k8s.V1ResourceRequirements(
                    requests={"cpu": "250m", "memory": "256Mi"},
                    limits={"cpu": "1", "memory": "1Gi"}),
            ),
        ],
        env_vars={
            # Where the init container put the library.
            "PYTHONPATH": PYLIB_MOUNT,
            # Without this the library looks in ~/.cache/ms-playwright, finds
            # nothing, and tells you to run `playwright install` — even though
            # the browsers are sitting in the image.
            "PLAYWRIGHT_BROWSERS_PATH": BROWSERS_PATH,
            # uid 50000 owns no home directory in this image; without this both
            # pip and Chromium's crashpad handler complain about unwritable paths.
            "HOME": "/tmp",
            # Chromium refuses its own sandbox when it cannot create user
            # namespaces, which is the case in a pod without SYS_ADMIN. Set
            # only here, so local runs keep the sandbox.
            "BOOKING_CHROMIUM_ARGS": "--no-sandbox",
            # No SCRAPER_SHA here: a `{{ ti.xcom_pull(...) }}` in a MAPPED task
            # resolves against that task's own map_index, finds nothing for an
            # upstream stored at map_index=-1, and renders the literal "None".
            # The digest is recorded in publish_script's log and on the
            # ConfigMap's `scraper-sha` label instead.
        },
        volumes=[
            # Shared between the init container (writes) and the scraper
            # (imports). Per-pod, so each run installs fresh — the data volume
            # stays free of Python packages, at the cost of a ~40MB PyPI
            # download per run. `retries: 1` covers a transient PyPI failure.
            k8s.V1Volume(name="pylib", empty_dir=k8s.V1EmptyDirVolumeSource()),
            k8s.V1Volume(
                name="scraper-src",
                config_map=k8s.V1ConfigMapVolumeSource(name=CONFIGMAP_NAME),
            ),
            k8s.V1Volume(
                name="airflow-data",
                persistent_volume_claim=k8s.V1PersistentVolumeClaimVolumeSource(
                    claim_name="airflow-data"),
            ),
            # Chromium needs real shared memory. A container's default /dev/shm
            # is 64MB, and exceeding it shows up as an opaque browser crash that
            # looks nothing like a memory problem. The alternative flag,
            # --disable-dev-shm-usage, pushes it onto disk — which here is
            # worker1's SD card, so prefer the tmpfs.
            k8s.V1Volume(
                name="dshm",
                empty_dir=k8s.V1EmptyDirVolumeSource(
                    medium="Memory", size_limit="256Mi"),
            ),
        ],
        volume_mounts=[
            k8s.V1VolumeMount(name="pylib", mount_path=PYLIB_MOUNT,
                              read_only=True),
            k8s.V1VolumeMount(
                name="scraper-src", mount_path=SCRIPT_MOUNT, read_only=True),
            k8s.V1VolumeMount(
                name="airflow-data", mount_path="/opt/airflow/data"),
            k8s.V1VolumeMount(name="dshm", mount_path="/dev/shm"),
        ],
        # Match the UID that demonstrably writes to this NFS export already
        # (existing files are 50000:0). A root write would be remapped to
        # nobody if the export has root_squash, which is the default.
        security_context=k8s.V1PodSecurityContext(run_as_user=50000, fs_group=0),
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "500m", "memory": "512Mi"},
            # 2Gi, not 1Gi: a heavy results page with 60+ cards can spike, and
            # the nodes have 16GB each with almost nothing committed. An OOMKill
            # mid-scrape is far more expensive than reserving headroom.
            limits={"cpu": "1500m", "memory": "2Gi"},
        ),
        # Keep failed pods for debugging, drop successful ones. Mirrors the
        # cluster's delete_worker_pods_on_failure: 'False'. These hold a
        # several-hundred-MB image, so sweep them rather than letting them sit.
        on_finish_action="delete_succeeded_pod",
        # The image is large and pulled over WiFi on first use.
        startup_timeout_seconds=600,
    # Expanding over publish_script's return value, not over a literal list with
    # Jinja inside it. This is what makes the dependency real: Airflow resolves
    # the XComArg before fanning out, so the mapped pods cannot start until the
    # ConfigMap has been written, and `--out-dir` arrives as a resolved value
    # rather than a template that can quietly render to "None".
    ).expand(arguments=published)


booking_comp_scrape()

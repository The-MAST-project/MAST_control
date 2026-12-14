import io
import os
import re
import socket
import tomllib
import zipfile
from collections import OrderedDict
from datetime import UTC, datetime
from pathlib import Path

from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse

from common.canonical import CanonicalResponse
from common.config import Config
from common.const import Const
from common.mast_logging import get_logger
from common.models.plans import PlanStage
from common.proxy import ProxyContext

logger = get_logger(__name__)

#: Plan events that end an execution (newest such event gives the execution's outcome).
_TERMINAL_EVENTS = {"completed", "failed", "aborted", "canceled"}
#: Stage display order on the products page (anything unknown sorts after these).
_STAGE_ORDER = {s.value: i for i, s in enumerate(PlanStage)}


def _product_kind(name: str) -> str:
    """How the GUI should render a product file, from its name alone."""
    n = name.lower()
    if n.endswith("-stars.jpg"):
        return "star_map"
    if n.endswith("-shadow.jpg"):
        return "shadow"
    if n == "vcurve.png":
        return "vcurve"
    if n.endswith((".fits", ".fz")):
        return "fits"  # opened in JS9
    if n.endswith(".jsonl"):
        return "guide_log"
    if n.endswith((".png", ".jpg", ".jpeg")):
        return "image"
    if n.endswith(".json"):
        return "json"
    if n.endswith((".txt", ".log")):
        return "text"
    if name == "plan_id":
        return "marker"
    return "other"


def _file(name: str, subpath: str, *, exists: bool, size: int | None, url: str | None) -> dict:
    return {"name": name, "subpath": subpath, "kind": _product_kind(name),
            "bytes": size, "exists": exists, "url": url}


def _share_url(target, share, *, proxied: bool, controller_ipaddr: str) -> str | None:
    """A browser URL for a file under the share, from its resolved path.

    Behind the proxy, a ROOT-RELATIVE ``/mast-share/<rel>`` so the browser resolves it against the
    page's own origin (the FQDN it was opened on). An absolute url via ProxyContext would stamp the
    configured X-Proxy-External-IP, which the 443 server 301-redirects to the FQDN -- a cross-origin
    redirect that breaks JS9's array-buffer FITS fetch. Off-proxy there is no shared origin, so the
    direct :8008 url. ``None`` for anything that resolves outside the share root."""
    try:
        rel = os.path.relpath(Path(target).resolve(), share)
    except OSError:
        return None
    if rel.startswith(".."):
        return None
    rel = rel.replace(os.sep, "/")
    return "/mast-share/" + rel if proxied else f"http://{controller_ipaddr}:8008/{rel}"


class DataServer:
    """
    Singleton service for serving data under /Storage/mast-share.
    All endpoint paths use base_path = Const.BASE_DATA_PATH.
    """

    storage_root = "/Storage/mast-share/MAST/"

    _instance = None
    _initialized = False

    @property
    def name(self) -> str:
        return socket.gethostname()

    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self):
        if self._initialized:
            return
        self._initialized = True

    def autofocus(self, unit_name: str, request: Request) -> CanonicalResponse:
        """
        Returns a tree hierarchy of autofocus sessions and files for the given unit.
        Sorted by date (descending) then by session sequence (descending).
        """
        root = Path(f"{self.storage_root}/{unit_name}")
        # Use OrderedDict to ensure the JSON response preserves newest-first ordering
        result: OrderedDict[str, OrderedDict[str, dict]] = OrderedDict()

        # Helpers to produce sortable keys
        def _date_key(name: str):
            # Accept only folder names of the exact form YYYY-MM-DD.
            # If the name matches, parse and return (0, timestamp) so these sort first.
            # Otherwise return (1, name) so non-matching names sort after valid dates.
            if re.fullmatch(r"\d{4}-\d{2}-\d{2}", name):
                try:
                    dt = datetime.strptime(name, "%Y-%m-%d").replace(tzinfo=UTC)
                    return (0, dt.timestamp())
                except ValueError:
                    # If parsing somehow fails, fall back to treating as non-date
                    return (1, name)
            return (1, name)

        def _seq_key(name: str):
            # Accept only folder names that are exactly four zero-padded digits (e.g. '0001', '0123', '1234').
            # If it matches, return numeric key so sessions sort numerically; otherwise treat as non-sequence.
            if re.fullmatch(r"\d{4}", name):
                try:
                    return (0, int(name))
                except ValueError:
                    return (1, name)
            return (1, name)

        if not root.exists():
            return CanonicalResponse(errors=[f"Unit data not found at '{root}'"])

        # Traverse the directory tree
        # Sort dates then sessions; dict insertion order preserves desired ordering in the result.
        date_dirs = sorted(
            (d for d in root.iterdir() if d.is_dir()),
            key=lambda d: _date_key(d.name),
            reverse=True,
        )
        sites = Config().get_sites()
        site = next((s for s in sites if unit_name in s.deployed_units), None)
        if not site:
            logger.warning(f"Unit '{unit_name}' not found in any configured site")
            return CanonicalResponse(errors=[f"Unit '{unit_name}' not found as deployed in any of the configured sites"])
        controller_host = site.controller_host
        controller_ipaddr = socket.gethostbyname(controller_host)
        proxy = ProxyContext.from_request(request)

        for date_dir in date_dirs:
            autofocus_dir = date_dir / "Autofocus"
            if not autofocus_dir.exists():
                continue
            session_dirs = sorted(
                (s for s in autofocus_dir.iterdir() if s.is_dir()),
                key=lambda s: _seq_key(s.name),
                reverse=True,
            )
            for session_dir in session_dirs:
                session_number = session_dir.name
                fits_files = [f.name for f in session_dir.glob("*.fz")]
                if not fits_files:
                    fits_files = [f.name for f in session_dir.glob("*.fits")]

                folder_url = proxy.rewrite(
                    f"http://{controller_ipaddr}:8008/{unit_name}/{date_dir.name}/Autofocus/{session_number}",
                    base="/mast-share/",
                )

                fits_files = [f"{folder_url}/{f}" for f in fits_files] if fits_files else []
                vcurve_files = [f"{folder_url}/{f.name}" for f in session_dir.glob("vcurve.png")] or None
                status_files = [f"{folder_url}/{f.name}" for f in session_dir.glob("status.json")] or None
                if fits_files or vcurve_files or status_files:
                    result.setdefault(date_dir.name, OrderedDict())
                    result[date_dir.name][session_number] = {
                        "fits": fits_files,
                        "vcurve": vcurve_files,
                        "status": status_files,
                    }
        # logger.debug(f"autofocus: {unit_name=}, status={status}")

        return CanonicalResponse(value=result)

    def plan_products(self, ulid: str, request: Request) -> CanonicalResponse:
        """All executions' products for plan ``ulid``, for the plan-products GUI.

        A pure read of the share's products tree
        (``plans/products/PLAN_<ulid>/<execution>/<Stage>/<producer>/…``): one entry per execution
        (newest first), each with its status/timeline from the copied ``PLAN_<ulid>.toml`` events and
        its Stage -> producer -> files tree. Files are classified by kind and carry a :8008 URL
        (proxy-rewritten to the external origin) built from the *resolved* target, so a still-moving
        (dangling) symlink is reported rather than breaking the listing. No dependency on the live
        Controller, so it serves finished plans too.
        """
        products_root = Path(self.storage_root) / "plans" / "products" / f"PLAN_{ulid}"
        if not products_root.is_dir():
            return CanonicalResponse(errors=[f"no products for plan '{ulid}' at '{products_root}'"])

        share = Path(self.storage_root).resolve()
        proxy = ProxyContext.from_request(request)
        try:
            controller_ipaddr = socket.gethostbyname(Config().local_site.controller_host)
        except Exception:  # noqa: BLE001 -- fall back to this host; the proxy rebases the URL anyway
            controller_ipaddr = socket.gethostbyname(socket.gethostname())

        def _url(target: Path) -> str | None:
            return _share_url(target, share, proxied=proxy.proxied, controller_ipaddr=controller_ipaddr)

        def _walk(producer_dir: Path) -> list[dict]:
            """Every file under a ``<Stage>/<producer>/`` dir, following the symlink(s) into the real
            producer folder(s); ``subpath`` is relative to ``producer_dir`` (so it keeps the link name
            and any nested ``spec-mirror-in`` / ``mast-validation``)."""
            files: list[dict] = []
            seen: set[str] = set()

            def _recurse(d: Path, prefix: str) -> None:
                real = os.path.realpath(d)
                if real in seen:  # cycle guard (symlinks can loop)
                    return
                seen.add(real)
                try:
                    entries = sorted(d.iterdir(), key=lambda p: p.name)
                except OSError:
                    return
                for e in entries:
                    sub = f"{prefix}/{e.name}" if prefix else e.name
                    if e.is_dir():  # follows symlinked dirs; a broken link is not a dir
                        _recurse(e, sub)
                        continue
                    if e.is_symlink() and not e.exists():  # dangling: report it, no bytes/url
                        files.append(_file(e.name, prefix, exists=False, size=None, url=None))
                        continue
                    try:
                        size = e.stat().st_size
                    except OSError:
                        size = None
                    files.append(_file(e.name, prefix, exists=True, size=size, url=_url(e)))

            _recurse(producer_dir, "")
            return files

        def _execution(exec_dir: Path) -> tuple[dict, dict | None]:
            plan_hdr: dict | None = None
            events: list[dict] = []
            outcome = "unknown"
            toml_files = sorted(exec_dir.glob("PLAN_*.toml"))
            if toml_files:
                try:
                    doc = tomllib.loads(toml_files[0].read_text(encoding="utf-8"))
                except (OSError, tomllib.TOMLDecodeError) as ex:
                    logger.warning(f"plan_products: cannot read '{toml_files[0]}': {ex}")
                    doc = {}
                tgt = doc.get("target", {})
                plan_hdr = {
                    "ulid": ulid,
                    "target": tgt.get("name"),
                    "ra_hours": tgt.get("ra_hours"),
                    "dec_degrees": tgt.get("dec_degrees"),
                    "magnitude": tgt.get("magnitude"),
                    "units": doc.get("requested_units"),
                    "autofocus": doc.get("autofocus"),
                    "with_guiding": tgt.get("with_guiding"),
                }
                events = doc.get("events", []) or []
                terminal = [e for e in events if e.get("what") in _TERMINAL_EVENTS]
                outcome = terminal[-1]["what"] if terminal else ("running" if events else "unknown")

            stages: list[dict] = []
            stage_dirs = sorted(
                (d for d in exec_dir.iterdir() if d.is_dir()),
                key=lambda d: (_STAGE_ORDER.get(d.name, len(_STAGE_ORDER)), d.name),
            )
            for sd in stage_dirs:
                producers = [
                    {"producer": pd.name, "files": _walk(pd)}
                    for pd in sorted((p for p in sd.iterdir() if p.is_dir()), key=lambda p: p.name)
                ]
                if producers:
                    stages.append({"stage": sd.name, "producers": producers})

            # The execution starts at its `executing` event -- not the plan's earlier
            # `submitted`/`approved` events, which predate this run.
            started = next((e["when"] for e in events if e.get("what") == "executing"), None)
            execution = {
                "name": exec_dir.name,
                "outcome": outcome,
                "started": started,
                "ended": next((e["when"] for e in reversed(events) if e.get("what") in _TERMINAL_EVENTS), None),
                "events": events,
                "stages": stages,
            }
            return execution, plan_hdr

        exec_dirs = sorted((d for d in products_root.iterdir() if d.is_dir()), key=lambda d: d.name, reverse=True)
        executions: list[dict] = []
        plan_hdr: dict = {"ulid": ulid}
        for ed in exec_dirs:
            execution, hdr = _execution(ed)
            executions.append(execution)
            if hdr is not None and plan_hdr == {"ulid": ulid}:  # header from the newest execution that has one
                plan_hdr = hdr

        return CanonicalResponse(value={"ulid": ulid, "plan": plan_hdr, "executions": executions})

    def get_date_session(self, unit_name: str, date: str, session: str):
        """
        Returns the list of files for the given unit, date, and session.
        Previously returned a CanonicalResponse listing filenames.
        Now returns a ZIP archive (StreamingResponse) containing the .fits and vcurve.png files.
        """
        root = Path(f"{self.storage_root}/{unit_name}/{date}/Autofocus/{session}")

        if not root.exists():
            return CanonicalResponse(errors=[f"Session data not found at '{root}'"])

        fits_paths = list(root.glob("*.fz"))
        if not fits_paths:
            fits_paths = list(root.glob("*.fits"))
        png_paths = list(root.glob("vcurve.png"))
        all_paths = fits_paths + png_paths

        if not all_paths:
            return CanonicalResponse(errors=[f"No fits or vcurve files found at '{root}'"])

        # Build in-memory ZIP and stream it back
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            for p in all_paths:
                try:
                    zf.write(p, arcname=p.name)
                except (OSError, zipfile.LargeZipFile):
                    # skip files we can't read
                    continue
        buf.seek(0)

        archive_name = f"{unit_name}_{date}_{session}.zip"
        headers = {"Content-Disposition": f'attachment; filename="{archive_name}"'}
        return StreamingResponse(buf, media_type="application/zip", headers=headers)

    @property
    def api_router(self) -> APIRouter:
        base_path = Const.BASE_DATA_PATH
        router = APIRouter()

        logger.info(f"Registering DataServer API routes under '{base_path}'")
        tag = "Data Server"

        router.add_api_route(
            base_path + "/autofocus/{unit_name}",
            tags=[tag],
            endpoint=self.autofocus,
            methods=["GET"],
            response_model=CanonicalResponse,
        )

        router.add_api_route(
            base_path + "/plan-products/{ulid}",
            tags=[tag],
            endpoint=self.plan_products,
            methods=["GET"],
            response_model=CanonicalResponse,
        )

        # router.add_api_route(
        #     base_path + "/autofocus/{unit_name}/{date}/{session}",
        #     tags=[tag],
        #     endpoint=self.get_date_session,
        #     methods=["GET"],
        #     response_class=StreamingResponse,
        # )

        return router

"""
Torrent & Direct-Download Telegram Bot — Production-Ready
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import re
import shutil
import sys
import threading
import time
import uuid
import zipfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import timedelta
from enum import Enum, auto
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
from urllib.parse import quote

import aiohttp
import libtorrent as lt          # pip install libtorrent
from dotenv import load_dotenv
from telegram import (
    Bot,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
    Update,
)
from telegram.constants import FileSizeLimit
from telegram.error import NetworkError, RetryAfter, TimedOut
from telegram.ext import (
    Application,
    ApplicationBuilder,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

load_dotenv()

# ─────────────────────────── Logging ────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("bot")

# ─────────────────────────── Config ─────────────────────────────
BOT_TOKEN: str = os.getenv("BOT_TOKEN", "")
DOWNLOAD_DIR: Path = Path(os.getenv("DOWNLOAD_DIR", "./downloads"))
USE_LOCAL_API: bool = os.getenv("USE_LOCAL_API", "false").lower() == "true"
LOCAL_API_URL: str = os.getenv("LOCAL_API_URL", "http://localhost:8081/bot")

ALLOWED_USERS: Set[int] = {
    int(x) for x in os.getenv("ALLOWED_USERS", "").split(",") if x.strip()
}

GLOBAL_MAX_DOWNLOADS: int = int(os.getenv("GLOBAL_MAX_DOWNLOADS", "20"))
MAX_CONCURRENT_PER_USER: int = int(os.getenv("MAX_CONCURRENT_PER_USER", "3"))
MIN_FREE_DISK_MB: int = int(os.getenv("MIN_FREE_DISK_MB", "2048"))

TORRENT_DL_RATE_LIMIT: int = int(os.getenv("TORRENT_DL_RATE_LIMIT", str(50 * 1024 * 1024)))
TORRENT_UL_RATE_LIMIT: int = int(os.getenv("TORRENT_UL_RATE_LIMIT", str(10 * 1024 * 1024)))
TORRENT_METADATA_TIMEOUT: int = int(os.getenv("TORRENT_METADATA_TIMEOUT", "120"))
TORRENT_STALL_TIMEOUT: int = int(os.getenv("TORRENT_STALL_TIMEOUT", "600"))
HTTP_TIMEOUT: int = int(os.getenv("HTTP_TIMEOUT", "1800"))

MAX_DOWNLOAD_SIZE: int = int(os.getenv("MAX_DOWNLOAD_SIZE", str(20 * 1024 * 1024 * 1024)))  # 20GB
MAX_EXTRACT_SIZE: int = int(os.getenv("MAX_EXTRACT_SIZE", str(10 * 1024 * 1024 * 1024)))     # 10GB

if USE_LOCAL_API:
    MAX_UPLOAD_SIZE: int = 2 * 1024 * 1024 * 1024 - 1024 * 1024  # ~2GB
else:
    MAX_UPLOAD_SIZE: int = FileSizeLimit.FILESIZE_UPLOAD  # ~49MB

SPLIT_SIZE: int = MAX_UPLOAD_SIZE - (2 * 1024 * 1024)

PROGRESS_INTERVAL: float = 3.0
MAX_WORKERS: int = GLOBAL_MAX_DOWNLOADS
UPLOAD_PART_DELAY: float = 1.5
PENDING_TTL: int = 900  # seconds before an unanswered ZIP/search session expires

# TPB
TPB_API = "https://apibay.org/q.php"
TPB_TRACKERS = (
    "tr=udp%3A%2F%2Ftracker.opentrackr.org%3A1337%2Fannounce"
    "&tr=udp%3A%2F%2Fopen.tracker.cl%3A1337%2Fannounce"
    "&tr=udp%3A%2F%2Ftracker.openbittorrent.com%3A6969%2Fannounce"
)

# ─────────────────────────── Enums & Data ───────────────────────
class JobType(Enum):
    MAGNET = auto()
    TORRENT = auto()
    HTTP = auto()


class JobStatus(Enum):
    QUEUED = auto()
    DOWNLOADING = auto()
    PROCESSING = auto()
    ZIPPING = auto()
    UPLOADING = auto()
    DONE = auto()
    FAILED = auto()
    CANCELLED = auto()


@dataclass
class Job:
    job_id: str
    user_id: int
    chat_id: int
    job_type: JobType
    source: str
    status: JobStatus = JobStatus.QUEUED
    status_msg_id: Optional[int] = None
    cancel_flag: bool = False
    work_dir: Path = field(default_factory=Path)

    def __post_init__(self):
        self.work_dir = DOWNLOAD_DIR / self.job_id
        self.work_dir.mkdir(parents=True, exist_ok=True)


# ─────────────────────────── Globals ────────────────────────────
active_jobs: Dict[str, Job] = {}
job_lock = asyncio.Lock()
global_semaphore: Optional[asyncio.Semaphore] = None
download_queue: asyncio.Queue[Job] = asyncio.Queue()
pending_selection: Dict[str, dict] = {}
pending_searches: Dict[str, dict] = {}
executor = ThreadPoolExecutor(max_workers=MAX_WORKERS)
lt_session: Optional[lt.session] = None
_lt_lock = threading.Lock()


# ─────────────────────────── Helpers ────────────────────────────
def format_size(b: int) -> str:
    value = float(b)
    if value < 1024:
        return f"{b} B"
    for unit in ("KB", "MB", "GB", "TB"):
        value /= 1024.0
        if value < 1024:
            return f"{value:.1f} {unit}"
    return f"{value:.1f} PB"


def format_eta(seconds: float) -> str:
    if seconds <= 0 or math.isinf(seconds):
        return "∞"
    m, s = divmod(int(seconds), 60)
    h, m = divmod(m, 60)
    if h:
        return f"{h}h{m:02d}m"
    if m:
        return f"{m}m{s:02d}s"
    return f"{s}s"


def make_job_id(user_id: int) -> str:
    return f"{user_id}-{uuid.uuid4().hex[:8]}"


def check_disk_space() -> bool:
    stat = shutil.disk_usage(DOWNLOAD_DIR)
    free_mb = stat.free / (1024 * 1024)
    return free_mb >= MIN_FREE_DISK_MB


def safe_zip_path(base: Path, member_name: str) -> Optional[Path]:
    base_resolved = base.resolve()
    target = (base_resolved / member_name).resolve()
    if target == base_resolved or base_resolved not in target.parents:
        return None
    return target


def sanitize_filename(name: str, max_len: int = 150) -> str:
    """Make an arbitrary remote filename safe for the host filesystem."""
    if not name:
        return "download"
    name = name.replace("\\", "/").split("/")[-1].strip(" .")
    name = re.sub(r'[<>:"/\\|?*\x00-\x1f\x7f]+', "_", name).strip(" .")
    if not name or name in (".", ".."):
        return "download"
    return name[:max_len].strip(" .")


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


async def is_allowed(update: Update) -> bool:
    if update.effective_user is None:
        return False
    if not ALLOWED_USERS:
        # Fail closed: an empty allow-list must never mean "everyone".
        log.warning("ALLOWED_USERS is empty — denying access. Set ALLOWED_USERS in .env.")
        return False
    return update.effective_user.id in ALLOWED_USERS


# ─────────────────────────── Libtorrent Session ─────────────────
def get_lt_session() -> lt.session:
    global lt_session
    with _lt_lock:
        if lt_session is None:
            settings = {
                "listen_interfaces": "0.0.0.0:6881,[::]:6881",
                "download_rate_limit": TORRENT_DL_RATE_LIMIT,
                "upload_rate_limit": TORRENT_UL_RATE_LIMIT,
                "alert_mask": lt.alert.category_t.status_notification
                | lt.alert.category_t.error_notification,
                "connections_limit": 200,
                "active_downloads": GLOBAL_MAX_DOWNLOADS + 5,
                "active_seeds": 5,
            }
            ses: lt.session = lt.session(settings)
            ses.add_dht_router("router.bittorrent.com", 6881)
            ses.add_dht_router("router.utorrent.com", 6881)
            ses.add_dht_router("dht.transmissionbt.com", 6881)
            ses.start_dht()
            lt_session = ses
            log.info("libtorrent session created")
        return lt_session


# ─────────────────────────── Job Management ─────────────────────
async def register_job(job: Job):
    async with job_lock:
        active_jobs[job.job_id] = job


async def unregister_job(job: Job):
    async with job_lock:
        active_jobs.pop(job.job_id, None)
    pending_selection.pop(job.job_id, None)


async def check_limits(user_id: int) -> Optional[str]:
    if not check_disk_space():
        return f"⚠️ Server disk space low (minimum {MIN_FREE_DISK_MB}MB required)."
    async with job_lock:
        user_jobs = [j for j in active_jobs.values() if j.user_id == user_id]
        if len(user_jobs) >= MAX_CONCURRENT_PER_USER:
            return f"⚠️ You already have {len(user_jobs)} active downloads (max {MAX_CONCURRENT_PER_USER})."
    return None


async def cleanup_job(job: Job):
    await unregister_job(job)
    try:
        if job.work_dir.exists():
            await asyncio.get_running_loop().run_in_executor(
                executor, shutil.rmtree, job.work_dir, True
            )
    except Exception:
        pass


# ─────────────────────────── Telegram Helpers ───────────────────
async def safe_edit(bot: Bot, chat_id: int, msg_id: int,
                    text: str, reply_markup=None, parse_mode=None):
    for attempt in range(5):
        try:
            await bot.edit_message_text(
                chat_id=chat_id,
                message_id=msg_id,
                text=text,
                reply_markup=reply_markup,
                parse_mode=parse_mode,
            )
            return
        except RetryAfter as e:
            delay = e.retry_after.total_seconds() if isinstance(e.retry_after, timedelta) else float(e.retry_after)
            log.warning(f"Flood control: waiting {delay}s")
            await asyncio.sleep(delay + 1)
        except TimedOut:
            await asyncio.sleep(2 * (attempt + 1))
        except NetworkError:
            await asyncio.sleep(3 * (attempt + 1))
        except Exception as e:
            log.debug(f"safe_edit failed: {e}")
            return


def cancel_keyboard(job_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("❌ Cancel", callback_data=f"cancel:{job_id}")]
    ])


# ─────────────────────────── Progress Reporter ──────────────────
def make_progress_reporter(job: Job, bot: Bot,
                           loop: asyncio.AbstractEventLoop) -> Callable:
    last_update = [0.0]

    def report(downloaded: int, total: int, rate: float, eta: float):
        now = time.time()
        if now - last_update[0] < PROGRESS_INTERVAL:
            return
        if job.cancel_flag:
            return
        last_update[0] = now

        if total > 0:
            pct = downloaded / total * 100
            bar_len = 20
            filled = int(bar_len * downloaded // total)
            bar = "█" * filled + "░" * (bar_len - filled)
            text = (
                f"📥 Downloading...\n\n"
                f"`[{bar}]` {pct:.1f}%\n"
                f"📦 {format_size(downloaded)} / {format_size(total)}\n"
                f"⚡ {format_size(int(rate))}/s\n"
                f"⏱ ETA: {format_eta(eta)}"
            )
        else:
            text = (
                f"📥 Downloading...\n\n"
                f"📦 {format_size(downloaded)}\n"
                f"⚡ {format_size(int(rate))}/s"
            )

        if job.status_msg_id is None:
            return
        try:
            asyncio.run_coroutine_threadsafe(
                safe_edit(bot, job.chat_id, job.status_msg_id, text,
                          reply_markup=cancel_keyboard(job.job_id),
                          parse_mode="Markdown"),
                loop,
            )
        except Exception:
            pass

    return report


# ─────────────────────────── Torrent Worker ─────────────────────
def download_torrent_worker(job: Job, report_fn: Callable) -> Optional[Path]:
    ses = get_lt_session()

    params = {"save_path": str(job.work_dir)}

    if job.job_type == JobType.MAGNET:
        params["url"] = job.source
    elif job.job_type == JobType.TORRENT:
        torrent_path = Path(job.source)
        if torrent_path.exists():
            info = lt.torrent_info(str(torrent_path))
            params["ti"] = info
        else:
            log.error(f"Torrent file not found: {job.source}")
            return None

    handle = ses.add_torrent(params)
    # NOTE: no set_sequential_download — libtorrent's default rarest-first
    # piece picking is much faster for plain downloads.

    deadline = time.time() + TORRENT_METADATA_TIMEOUT
    while not handle.has_metadata():
        if job.cancel_flag:
            ses.remove_torrent(handle, lt.options_t.delete_files)
            return None
        if time.time() > deadline:
            ses.remove_torrent(handle, lt.options_t.delete_files)
            raise TimeoutError("Metadata fetch timed out")
        time.sleep(1)

    ti = handle.get_torrent_info()
    total_size = ti.total_size()
    torrent_name = sanitize_filename(ti.name())

    if total_size > MAX_DOWNLOAD_SIZE:
        ses.remove_torrent(handle, lt.options_t.delete_files)
        raise ValueError(
            f"Torrent too large: {format_size(total_size)} "
            f"(max {format_size(MAX_DOWNLOAD_SIZE)})"
        )

    stat = shutil.disk_usage(DOWNLOAD_DIR)
    if stat.free < total_size + 512 * 1024 * 1024:
        ses.remove_torrent(handle, lt.options_t.delete_files)
        raise OSError("Not enough disk space for this torrent")

    last_progress_bytes = 0
    stall_since = time.time()

    while True:
        if job.cancel_flag:
            ses.remove_torrent(handle, lt.options_t.delete_files)
            return None

        s = handle.status()

        if s.state in (lt.torrent_status.seeding, lt.torrent_status.finished):
            break

        downloaded = s.total_done
        rate = s.download_rate
        eta = (total_size - downloaded) / rate if rate > 0 else float("inf")

        report_fn(downloaded, total_size, rate, eta)

        if downloaded > last_progress_bytes:
            last_progress_bytes = downloaded
            stall_since = time.time()
        elif time.time() - stall_since > TORRENT_STALL_TIMEOUT:
            ses.remove_torrent(handle, lt.options_t.delete_files)
            raise TimeoutError("Download stalled")

        time.sleep(1)

    ses.remove_torrent(handle)

    result = job.work_dir / torrent_name
    if result.exists():
        return result

    items = list(job.work_dir.iterdir())
    if not items:
        return None
    return max(items, key=lambda p: _path_size(p))


def _path_size(p: Path) -> int:
    if p.is_file():
        return p.stat().st_size
    return sum(f.stat().st_size for f in p.rglob("*") if f.is_file())


# ─────────────────────────── HTTP Worker ────────────────────────
async def download_http_worker(job: Job, report_fn: Callable) -> Optional[Path]:
    url = job.source
    timeout = aiohttp.ClientTimeout(total=HTTP_TIMEOUT)

    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.get(url) as resp:
            if resp.status != 200:
                raise ConnectionError(f"HTTP {resp.status}: {resp.reason}")

            cd = resp.headers.get("Content-Disposition", "")
            fname_match = re.search(r'filename="?([^";\n]+)"?', cd)
            if fname_match:
                fname = sanitize_filename(fname_match.group(1).strip())
            else:
                fname = sanitize_filename(Path(url.split("?")[0].split("#")[0]).name)

            total = _safe_int(resp.headers.get("Content-Length"), 0)

            if total > MAX_DOWNLOAD_SIZE:
                raise ValueError(
                    f"File too large: {format_size(total)} "
                    f"(max {format_size(MAX_DOWNLOAD_SIZE)})"
                )
            if total > 0:
                free = shutil.disk_usage(DOWNLOAD_DIR).free
                if free < total + 512 * 1024 * 1024:
                    raise OSError("Not enough disk space for this file")

            dest = job.work_dir / fname
            downloaded = 0
            start_time = time.time()

            with open(dest, "wb") as f:
                async for chunk in resp.content.iter_chunked(1024 * 1024):
                    if job.cancel_flag:
                        return None
                    f.write(chunk)
                    downloaded += len(chunk)
                    if downloaded > MAX_DOWNLOAD_SIZE:
                        raise ValueError(
                            f"File too large: {format_size(downloaded)} "
                            f"(max {format_size(MAX_DOWNLOAD_SIZE)})"
                        )
                    elapsed = time.time() - start_time
                    rate = downloaded / elapsed if elapsed > 0 else 0
                    eta = (total - downloaded) / rate if rate > 0 and total > 0 else 0
                    report_fn(downloaded, total, rate, eta)

    return dest


# ─────────────────────────── File Processing ────────────────────
async def process_and_send(job: Job, path: Path, bot: Bot):
    job.status = JobStatus.PROCESSING

    if path.is_dir():
        await handle_directory(job, path, bot)
    elif path.suffix.lower() == ".zip" and path.stat().st_size > MAX_UPLOAD_SIZE:
        await offer_zip_browse(job, path, bot)
    else:
        await send_file_or_split(job, path, bot)


async def handle_directory(job: Job, dir_path: Path, bot: Bot):
    files = [f for f in dir_path.rglob("*") if f.is_file()]

    if not files:
        if job.status_msg_id is None:
            return
        await safe_edit(bot, job.chat_id, job.status_msg_id,
                        "⚠️ Download completed but no files found.")
        return

    if len(files) == 1:
        await send_file_or_split(job, files[0], bot)
        return

    total_size = sum(f.stat().st_size for f in files)

    if total_size <= MAX_UPLOAD_SIZE:
        job.status = JobStatus.ZIPPING
        if job.status_msg_id is None:
            return
        await safe_edit(bot, job.chat_id, job.status_msg_id,
                        "🗜 Zipping files...",
                        reply_markup=cancel_keyboard(job.job_id))

        loop = asyncio.get_running_loop()
        zip_path = job.work_dir / f"{dir_path.name}.zip"
        await loop.run_in_executor(executor, _zip_directory, dir_path, zip_path)
        await send_single_file(job, zip_path, bot)
    else:
        job.status = JobStatus.UPLOADING
        count = len(files)
        for i, f in enumerate(files, 1):
            if job.cancel_flag:
                return
            if job.status_msg_id is None:
                return
            await safe_edit(bot, job.chat_id, job.status_msg_id,
                            f"📤 Uploading file {i}/{count}: `{f.name}`",
                            reply_markup=cancel_keyboard(job.job_id),
                            parse_mode="Markdown")
            await send_file_or_split(job, f, bot)
            if i < count:
                await asyncio.sleep(UPLOAD_PART_DELAY)


def _zip_directory(src: Path, dest: Path):
    with zipfile.ZipFile(dest, "w", zipfile.ZIP_DEFLATED) as zf:
        for f in src.rglob("*"):
            if f.is_file():
                zf.write(f, f.relative_to(src))


async def send_file_or_split(job: Job, path: Path, bot: Bot):
    size = path.stat().st_size

    if size <= MAX_UPLOAD_SIZE:
        await send_single_file(job, path, bot)
    else:
        await send_split_files(job, path, bot)


async def send_single_file(job: Job, path: Path, bot: Bot):
    job.status = JobStatus.UPLOADING
    if job.status_msg_id is None:
        return
    await safe_edit(bot, job.chat_id, job.status_msg_id,
                    f"📤 Uploading: `{path.name}` ({format_size(path.stat().st_size)})",
                    reply_markup=cancel_keyboard(job.job_id),
                    parse_mode="Markdown")
    try:
        with open(path, "rb") as f:
            await bot.send_document(
                chat_id=job.chat_id,
                document=f,
                filename=path.name,
                read_timeout=300,
                write_timeout=300,
                connect_timeout=60,
            )
    except RetryAfter as e:
        delay = e.retry_after.total_seconds() if isinstance(e.retry_after, timedelta) else float(e.retry_after)
        log.warning(f"Upload flood: waiting {delay}s")
        await asyncio.sleep(delay + 1)
        with open(path, "rb") as f:
            await bot.send_document(
                chat_id=job.chat_id,
                document=f,
                filename=path.name,
                read_timeout=300,
                write_timeout=300,
            )


async def send_split_files(job: Job, path: Path, bot: Bot):
    size = path.stat().st_size
    parts = math.ceil(size / SPLIT_SIZE)

    job.status = JobStatus.UPLOADING
    if job.status_msg_id is None:
        return
    await safe_edit(bot, job.chat_id, job.status_msg_id,
                    f"✂️ Splitting `{path.name}` into {parts} parts...",
                    reply_markup=cancel_keyboard(job.job_id),
                    parse_mode="Markdown")

    loop = asyncio.get_running_loop()

    for i in range(parts):
        if job.cancel_flag:
            return

        part_name = f"{path.name}.part{i + 1:03d}"
        part_path = job.work_dir / part_name

        await loop.run_in_executor(
            executor, _write_split_part, path, part_path, i, SPLIT_SIZE
        )

        if job.status_msg_id is None:
            return
        await safe_edit(bot, job.chat_id, job.status_msg_id,
                        f"📤 Uploading part {i + 1}/{parts}: `{part_name}`",
                        reply_markup=cancel_keyboard(job.job_id),
                        parse_mode="Markdown")

        await send_single_file(job, part_path, bot)

        try:
            part_path.unlink()
        except Exception:
            pass

        if i < parts - 1:
            await asyncio.sleep(UPLOAD_PART_DELAY)

    try:
        await bot.send_message(
            chat_id=job.chat_id,
            text=(
                f"🧩 `{path.name}` was split into {parts} parts. To rejoin:\n"
                f"Windows: `copy /b \"{path.name}.part*\" \"{path.name}\"`\n"
                f"Linux/macOS: `cat \"{path.name}.part\"* > \"{path.name}\"`"
            ),
            parse_mode="Markdown",
        )
    except Exception:
        pass


def _write_split_part(src: Path, dest: Path, part_index: int, chunk_size: int):
    offset = part_index * chunk_size
    with open(src, "rb") as f_in:
        f_in.seek(offset)
        data = f_in.read(chunk_size)
    with open(dest, "wb") as f_out:
        f_out.write(data)


# ─────────────────────────── ZIP Browse ─────────────────────────
async def offer_zip_browse(job: Job, zip_path: Path, bot: Bot):
    loop = asyncio.get_running_loop()
    file_list = await loop.run_in_executor(executor, _list_zip_contents, zip_path)

    if not file_list:
        if job.status_msg_id is None:
            return
        await safe_edit(bot, job.chat_id, job.status_msg_id,
                        "⚠️ ZIP archive is empty.")
        return

    pending_selection[job.job_id] = {
        "job": job,
        "zip_path": zip_path,
        "files": file_list,
        "selected": set(),
        "page": 0,
        "created_at": time.time(),
    }

    await _show_zip_page(job, bot, 0)


def _list_zip_contents(zip_path: Path) -> List[Tuple[str, int]]:
    result = []
    with zipfile.ZipFile(zip_path, "r") as zf:
        for info in zf.infolist():
            if not info.is_dir():
                result.append((info.filename, info.file_size))
    return result


async def _show_zip_page(job: Job, bot: Bot, page: int):
    state = pending_selection.get(job.job_id)
    if not state:
        return

    files = state["files"]
    selected = state["selected"]
    per_page = 8

    start = page * per_page
    end = min(start + per_page, len(files))

    buttons = []
    for i in range(start, end):
        fname, fsize = files[i]
        short_name = Path(fname).name
        check = "✅" if i in selected else "⬜"
        buttons.append([InlineKeyboardButton(
            f"{check} {short_name} ({format_size(fsize)})",
            callback_data=f"zsel:{job.job_id}:{i}",
        )])

    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"zpage:{job.job_id}:{page - 1}"))
    if end < len(files):
        nav.append(InlineKeyboardButton("Next ➡️", callback_data=f"zpage:{job.job_id}:{page + 1}"))
    if nav:
        buttons.append(nav)

    action_row = []
    if selected:
        total_sel = sum(files[i][1] for i in selected)
        action_row.append(InlineKeyboardButton(
            f"📤 Send selected ({format_size(total_sel)})",
            callback_data=f"zsend:{job.job_id}",
        ))
    action_row.append(InlineKeyboardButton(
        "📦 Send ALL", callback_data=f"zall:{job.job_id}",
    ))
    action_row.append(InlineKeyboardButton(
        "❌ Cancel", callback_data=f"zcancel:{job.job_id}",
    ))
    buttons.append(action_row)

    text = (
        f"📁 **ZIP Archive** — {len(files)} files\n"
        f"Page {page + 1}/{math.ceil(len(files) / per_page)}\n\n"
        f"Select files to extract & send:"
    )

    if job.status_msg_id is None:
        return
    await safe_edit(bot, job.chat_id, job.status_msg_id, text,
                    reply_markup=InlineKeyboardMarkup(buttons),
                    parse_mode="Markdown")


async def extract_and_send_zip_files(job: Job, zip_path: Path,
                                     file_indices: Set[int],
                                     file_list: List[Tuple[str, int]],
                                     bot: Bot):
    loop = asyncio.get_running_loop()

    total_extract_size = sum(file_list[i][1] for i in file_indices)
    if total_extract_size > MAX_EXTRACT_SIZE:
        if job.status_msg_id is None:
            return
        await safe_edit(bot, job.chat_id, job.status_msg_id,
                        f"⚠️ Selected files too large to extract: "
                        f"{format_size(total_extract_size)} "
                        f"(max {format_size(MAX_EXTRACT_SIZE)})")
        return

    extract_dir = job.work_dir / "extracted"

    count = len(file_indices)
    for idx, file_idx in enumerate(sorted(file_indices), 1):
        if job.cancel_flag:
            return

        fname, fsize = file_list[file_idx]

        if job.status_msg_id is None:
            return
        await safe_edit(bot, job.chat_id, job.status_msg_id,
                        f"📂 Extracting {idx}/{count}: `{Path(fname).name}`",
                        reply_markup=cancel_keyboard(job.job_id),
                        parse_mode="Markdown")

        extracted_path = await loop.run_in_executor(
            executor, _extract_single_file, zip_path, fname, extract_dir
        )

        if extracted_path and extracted_path.exists():
            await send_file_or_split(job, extracted_path, bot)
            try:
                extracted_path.unlink()
            except Exception:
                pass

            if idx < count:
                await asyncio.sleep(UPLOAD_PART_DELAY)


def _extract_single_file(zip_path: Path, member_name: str, extract_dir: Path) -> Optional[Path]:
    extract_dir.mkdir(parents=True, exist_ok=True)

    target = safe_zip_path(extract_dir, member_name)
    if target is None:
        log.warning(f"Blocked unsafe ZIP path: {member_name}")
        return None

    target.parent.mkdir(parents=True, exist_ok=True)

    with zipfile.ZipFile(zip_path, "r") as zf:
        with zf.open(member_name) as src, open(target, "wb") as dst:
            shutil.copyfileobj(src, dst)

    return target


# ─────────────────────────── TPB Search ─────────────────────────
def make_magnet_from_hash(info_hash: str, name: str) -> str:
    return f"magnet:?xt=urn:btih:{info_hash}&dn={quote(name)}&{TPB_TRACKERS}"


async def cmd_search(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.message is None or update.effective_user is None:
        return
    if not await is_allowed(update):
        await update.message.reply_text("⛔ Access denied.")
        return

    query = " ".join(context.args).strip() if context.args else ""
    if not query:
        await update.message.reply_text("Usage: `/search <query>`", parse_mode="Markdown")
        return

    msg = await update.message.reply_text(
        f"🔍 Searching TPB for: `{query}`...", parse_mode="Markdown"
    )

    try:
        proxy = os.getenv("HTTP_PROXY")
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15)) as session:
            async with session.get(TPB_API, params={"q": query}, proxy=proxy) as resp:
                data = await resp.json(content_type=None)
    except Exception as e:
        await msg.edit_text(f"❌ Search failed: {e}")
        return

    if not isinstance(data, list) or not data or data[0].get("name") == "No results returned":
        await msg.edit_text("🔍 No results found.")
        return

    results = sorted(data[:50], key=lambda x: _safe_int(x.get("seeders")), reverse=True)[:10]

    search_id = uuid.uuid4().hex[:8]
    pending_searches[search_id] = {
        "user_id": update.effective_user.id,
        "results": results,
        "created_at": time.time(),
    }

    buttons = []
    for i, r in enumerate(results):
        name = r.get("name", "Unknown")[:45]
        size = format_size(_safe_int(r.get("size")))
        seeders = r.get("seeders", "?")
        buttons.append([InlineKeyboardButton(
            f"🌱{seeders} | {size} | {name}",
            callback_data=f"tpb:{search_id}:{i}",
        )])

    await msg.edit_text(
        f"🔍 Results for `{query}` — tap to download:",
        reply_markup=InlineKeyboardMarkup(buttons),
        parse_mode="Markdown",
    )


async def on_tpb_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if query is None or query.data is None or query.from_user is None:
        return
    _, search_id, idx_str = query.data.split(":", 2)
    try:
        idx = int(idx_str)
    except ValueError:
        await query.answer("Invalid selection.", show_alert=True)
        return

    state = pending_searches.get(search_id)
    if not state:
        await query.answer("Search session expired.", show_alert=True)
        return

    if state["user_id"] != query.from_user.id:
        await query.answer("Not your search.", show_alert=True)
        return

    if idx < 0 or idx >= len(state["results"]):
        await query.answer("Search session expired.", show_alert=True)
        return

    result = state["results"][idx]
    info_hash = result["info_hash"]
    name = result.get("name", "download")
    magnet = make_magnet_from_hash(info_hash, name)
    pending_searches.pop(search_id, None)

    msg = query.message
    if isinstance(msg, Message):
        chat_id = msg.chat_id
    else:
        chat_id = query.from_user.id

    user_id = query.from_user.id
    job_id = make_job_id(user_id)
    job = Job(
        job_id=job_id,
        user_id=user_id,
        chat_id=chat_id,
        job_type=JobType.MAGNET,
        source=magnet,
    )
    job.status_msg_id = query.message.message_id if isinstance(query.message, Message) else None

    if job.status_msg_id is None:
        return
    await safe_edit(context.bot, chat_id, job.status_msg_id,
                    f"🆕 Job `{job_id}`\n⏳ Starting: `{name[:60]}`",
                    parse_mode="Markdown")
    await query.answer()
    asyncio.create_task(run_job(job, context.bot))


# ─────────────────────────── Callback Handlers ──────────────────
async def on_cancel_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if query is None or query.data is None:
        return
    await query.answer()

    job_id = query.data.split(":", 1)[1]

    async with job_lock:
        job = active_jobs.get(job_id)

    if not job:
        await query.answer("Job not found or already finished.", show_alert=True)
        return

    if query.from_user is None or job.user_id != query.from_user.id:
        await query.answer("This is not your download.", show_alert=True)
        return

    job.cancel_flag = True
    if job.status_msg_id is None:
        return
    await safe_edit(context.bot, job.chat_id, job.status_msg_id,
                    "⏳ Cancelling download...")


async def on_zip_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if query is None or query.data is None:
        return
    data = query.data
    bot = context.bot

    if data.startswith("zsel:"):
        parts = data.split(":")
        job_id = parts[1]
        file_idx = int(parts[2])

        state = pending_selection.get(job_id)
        if not state:
            await query.answer("Session expired.", show_alert=True)
            return
        if query.from_user is None or state["job"].user_id != query.from_user.id:
            await query.answer("Not your download.", show_alert=True)
            return

        selected: Set[int] = state["selected"]
        if file_idx in selected:
            selected.discard(file_idx)
        else:
            selected.add(file_idx)

        await query.answer()
        await _show_zip_page(state["job"], bot, state["page"])

    elif data.startswith("zpage:"):
        parts = data.split(":")
        job_id = parts[1]
        page = int(parts[2])

        state = pending_selection.get(job_id)
        if not state:
            await query.answer("Session expired.", show_alert=True)
            return

        state["page"] = page
        await query.answer()
        await _show_zip_page(state["job"], bot, page)

    elif data.startswith("zsend:"):
        job_id = data.split(":", 1)[1]
        state = pending_selection.get(job_id)
        if not state:
            await query.answer("Session expired.", show_alert=True)
            return
        if query.from_user is None or state["job"].user_id != query.from_user.id:
            await query.answer("Not your download.", show_alert=True)
            return

        selected = state["selected"]
        if not selected:
            await query.answer("No files selected!", show_alert=True)
            return

        await query.answer("Starting extraction...")
        job = state["job"]
        zip_path = state["zip_path"]
        file_list = state["files"]
        pending_selection.pop(job_id, None)

        await extract_and_send_zip_files(job, zip_path, selected, file_list, bot)
        await finish_job(job, bot)

    elif data.startswith("zall:"):
        job_id = data.split(":", 1)[1]
        state = pending_selection.get(job_id)
        if not state:
            await query.answer("Session expired.", show_alert=True)
            return
        if query.from_user is None or state["job"].user_id != query.from_user.id:
            await query.answer("Not your download.", show_alert=True)
            return

        await query.answer("Extracting all files...")
        job = state["job"]
        zip_path = state["zip_path"]
        file_list = state["files"]
        all_indices = set(range(len(file_list)))
        pending_selection.pop(job_id, None)

        await extract_and_send_zip_files(job, zip_path, all_indices, file_list, bot)
        await finish_job(job, bot)

    elif data.startswith("zcancel:"):
        job_id = data.split(":", 1)[1]
        state = pending_selection.get(job_id)
        if not state:
            await query.answer("Session expired.", show_alert=True)
            return

        job = state["job"]
        job.cancel_flag = True
        pending_selection.pop(job_id, None)

        await query.answer("Cancelled.")
        await cleanup_job(job)
        if job.status_msg_id is None:
            return
        await safe_edit(bot, job.chat_id, job.status_msg_id,
                        "❌ ZIP browsing cancelled.")


# ─────────────────────────── Callback Router ────────────────────
async def callback_router(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if query is None or query.data is None:
        return
    data = query.data

    if data.startswith("cancel:"):
        await on_cancel_callback(update, context)
    elif data.startswith(("zsel:", "zsend:", "zall:", "zcancel:", "zpage:")):
        await on_zip_callback(update, context)
    elif data.startswith("tpb:"):
        await on_tpb_callback(update, context)
    else:
        await query.answer("Unknown action.")


# ─────────────────────────── Finish Job ─────────────────────────
async def finish_job(job: Job, bot: Bot):
    job.status = JobStatus.DONE
    await cleanup_job(job)
    if job.status_msg_id is None:
        return
    try:
        await bot.edit_message_text(
            chat_id=job.chat_id, message_id=job.status_msg_id,
            text="✅ Done! Files sent successfully.",
        )
        await asyncio.sleep(30)
        await bot.delete_message(
            chat_id=job.chat_id, message_id=job.status_msg_id,
        )
    except Exception:
        pass


# ─────────────────────────── Queue Worker ───────────────────────
async def queue_worker(application: Application):
    bot = application.bot
    while True:
        job = await download_queue.get()
        try:
            await run_job(job, bot)
        except Exception as e:
            log.exception(f"Queue worker error for job {job.job_id}: {e}")
        finally:
            download_queue.task_done()


# ─────────────────────────── Main Job Runner ────────────────────
async def run_job(job: Job, bot: Bot):
    loop = asyncio.get_running_loop()
    report_fn = make_progress_reporter(job, bot, loop)

    if global_semaphore is None:
        log.error("global_semaphore not initialised")
        return

    try:
        async with global_semaphore:
            await register_job(job)
            job.status = JobStatus.DOWNLOADING

            result_path: Optional[Path] = None

            if job.job_type in (JobType.MAGNET, JobType.TORRENT):
                result_path = await loop.run_in_executor(
                    executor,
                    download_torrent_worker,
                    job,
                    report_fn,
                )
            elif job.job_type == JobType.HTTP:
                result_path = await download_http_worker(job, report_fn)

            if job.cancel_flag or result_path is None:
                job.status = JobStatus.CANCELLED
                await cleanup_job(job)
                if job.status_msg_id is None:
                    return
                await safe_edit(bot, job.chat_id, job.status_msg_id,
                                "❌ Download cancelled or failed.")
                return

            await process_and_send(job, result_path, bot)

            if job.job_id not in pending_selection:
                await finish_job(job, bot)

    except TimeoutError as e:
        job.status = JobStatus.FAILED
        await cleanup_job(job)
        if job.status_msg_id is None:
            return
        await safe_edit(bot, job.chat_id, job.status_msg_id, f"⏰ Timeout: {e}")
    except ValueError as e:
        job.status = JobStatus.FAILED
        await cleanup_job(job)
        if job.status_msg_id is None:
            return
        await safe_edit(bot, job.chat_id, job.status_msg_id, f"⚠️ {e}")
    except Exception as e:
        job.status = JobStatus.FAILED
        log.exception(f"Job {job.job_id} failed: {e}")
        await cleanup_job(job)
        if job.status_msg_id is None:
            return
        await safe_edit(bot, job.chat_id, job.status_msg_id,
                        f"❌ Error: {str(e)[:200]}")


# ─────────────────────────── Startup Cleanup ────────────────────
_JOB_DIR_RE = re.compile(r"^\d+-[0-9a-f]{8}$")


def cleanup_orphan_jobs():
    # Only remove directories that look like job dirs ({user_id}-{8 hex});
    # never touch anything else the operator may keep under DOWNLOAD_DIR.
    if DOWNLOAD_DIR.exists():
        for item in DOWNLOAD_DIR.iterdir():
            if item.is_dir() and _JOB_DIR_RE.match(item.name):
                try:
                    shutil.rmtree(item, ignore_errors=True)
                    log.info(f"Cleaned orphan job dir: {item.name}")
                except Exception:
                    pass
    DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)


# ─────────────────────────── Command Handlers ───────────────────
async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.message is None:
        return
    if not await is_allowed(update):
        await update.message.reply_text("⛔ Access denied.")
        return

    await update.message.reply_text(
        "🤖 **Torrent & Download Bot**\n\n"
        "Send me:\n"
        "• 🧲 Magnet link\n"
        "• 📎 .torrent file\n"
        "• 🔗 Direct HTTP/HTTPS link\n\n"
        "Commands:\n"
        "/search <query> — Search The Pirate Bay\n"
        "/status — View active downloads\n"
        "/cancel — Cancel all your downloads\n"
        "/help — Show this message\n\n"
        f"📏 Max upload: {format_size(MAX_UPLOAD_SIZE)}\n"
        f"📦 Max download: {format_size(MAX_DOWNLOAD_SIZE)}\n"
        f"👥 Concurrent per user: {MAX_CONCURRENT_PER_USER}",
        parse_mode="Markdown",
    )


async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await cmd_start(update, context)


async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.message is None or update.effective_user is None:
        return
    if not await is_allowed(update):
        await update.message.reply_text("⛔ Access denied.")
        return

    user_id = update.effective_user.id
    async with job_lock:
        user_jobs = [j for j in active_jobs.values() if j.user_id == user_id]

    if not user_jobs:
        await update.message.reply_text("📭 No active downloads.")
        return

    lines = ["📊 **Your Active Downloads:**\n"]
    for j in user_jobs:
        emoji = {
            JobStatus.QUEUED: "🕐",
            JobStatus.DOWNLOADING: "📥",
            JobStatus.PROCESSING: "⚙️",
            JobStatus.ZIPPING: "🗜",
            JobStatus.UPLOADING: "📤",
        }.get(j.status, "❓")
        lines.append(f"{emoji} `{j.job_id}` — {j.status.name}")

    await update.message.reply_text("\n".join(lines), parse_mode="Markdown")


async def cmd_cancel_all(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.message is None or update.effective_user is None:
        return
    if not await is_allowed(update):
        await update.message.reply_text("⛔ Access denied.")
        return

    user_id = update.effective_user.id
    cancelled = 0

    async with job_lock:
        for j in active_jobs.values():
            if j.user_id == user_id and not j.cancel_flag:
                j.cancel_flag = True
                cancelled += 1

    if cancelled:
        await update.message.reply_text(f"🛑 Cancelling {cancelled} download(s)...")
    else:
        await update.message.reply_text("📭 No active downloads to cancel.")


# ─────────────────────────── Message Handlers ───────────────────
async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.message is None or update.effective_user is None or update.effective_chat is None:
        return
    if not await is_allowed(update):
        await update.message.reply_text("⛔ Access denied.")
        return

    # متن پیام را با خیال راحت استخراج کن (برای فیلتر TEXT خالی نخواهد بود)
    text = update.message.text.strip() if update.message.text else ""
    if not text:
        await update.message.reply_text("❓ Send a magnet link, HTTP/HTTPS URL, or .torrent file.")
        return

    user_id = update.effective_user.id
    chat_id = update.effective_chat.id

    if text.lower().startswith("magnet:"):
        job_type = JobType.MAGNET
    elif re.match(r"https?://", text, re.IGNORECASE):
        job_type = JobType.HTTP
    else:
        await update.message.reply_text(
            "❓ Send a magnet link, HTTP/HTTPS URL, or .torrent file."
        )
        return

    error = await check_limits(user_id)
    if error:
        await update.message.reply_text(error)
        return

    job_id = make_job_id(user_id)
    job = Job(
        job_id=job_id,
        user_id=user_id,
        chat_id=chat_id,
        job_type=job_type,
        source=text,
    )

    async with job_lock:
        total_active = len(active_jobs)

    if total_active >= GLOBAL_MAX_DOWNLOADS:
        status_msg = await update.message.reply_text(
            f"🕐 Job `{job_id}` queued.\n"
            f"Position in queue: {download_queue.qsize() + 1}",
            parse_mode="Markdown",
        )
        job.status_msg_id = status_msg.message_id
        await download_queue.put(job)
        return

    status_msg = await update.message.reply_text(
        f"🆕 Job `{job_id}` created.\n⏳ Starting download...",
        parse_mode="Markdown",
    )
    job.status_msg_id = status_msg.message_id
    asyncio.create_task(run_job(job, context.bot))


async def handle_torrent_file(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.message is None or update.effective_user is None or update.effective_chat is None:
        return
    if not await is_allowed(update):
        await update.message.reply_text("⛔ Access denied.")
        return

    document = update.message.document
    if not document or not document.file_name:
        return
    if not document.file_name.lower().endswith(".torrent"):
        return

    user_id = update.effective_user.id
    chat_id = update.effective_chat.id

    error = await check_limits(user_id)
    if error:
        await update.message.reply_text(error)
        return

    job_id = make_job_id(user_id)
    job = Job(
        job_id=job_id,
        user_id=user_id,
        chat_id=chat_id,
        job_type=JobType.TORRENT,
        source="",
    )

    torrent_path = job.work_dir / sanitize_filename(document.file_name)
    tg_file = await context.bot.get_file(document.file_id)
    await tg_file.download_to_drive(str(torrent_path))
    job.source = str(torrent_path)

    async with job_lock:
        total_active = len(active_jobs)

    if total_active >= GLOBAL_MAX_DOWNLOADS:
        status_msg = await update.message.reply_text(
            f"🕐 Job `{job_id}` queued (from .torrent).\n"
            f"Position: {download_queue.qsize() + 1}",
            parse_mode="Markdown",
        )
        job.status_msg_id = status_msg.message_id
        await download_queue.put(job)
        return

    status_msg = await update.message.reply_text(
        f"🆕 Job `{job_id}` from .torrent file.\n⏳ Starting...",
        parse_mode="Markdown",
    )
    job.status_msg_id = status_msg.message_id
    asyncio.create_task(run_job(job, context.bot))


# ─────────────────────────── Post-Init ──────────────────────────
async def pending_sweeper(application: Application):
    """Expire abandoned ZIP-browse / TPB-search sessions (default 15 min).

    Without this, a user who never taps a button leaves a zombie job that
    counts against their concurrent-download limit forever.
    """
    bot = application.bot
    while True:
        await asyncio.sleep(60)
        now = time.time()
        for job_id, state in list(pending_selection.items()):
            if now - state.get("created_at", 0) > PENDING_TTL:
                pending_selection.pop(job_id, None)
                job = state["job"]
                job.cancel_flag = True
                await cleanup_job(job)
                if job.status_msg_id is not None:
                    await safe_edit(bot, job.chat_id, job.status_msg_id,
                                    "⌛ Selection expired — job cancelled.")
        for search_id, state in list(pending_searches.items()):
            if now - state.get("created_at", 0) > PENDING_TTL:
                pending_searches.pop(search_id, None)


async def post_init(application: Application):
    global global_semaphore
    global_semaphore = asyncio.Semaphore(GLOBAL_MAX_DOWNLOADS)
    for _ in range(min(3, GLOBAL_MAX_DOWNLOADS)):
        asyncio.create_task(queue_worker(application))
    asyncio.create_task(pending_sweeper(application))
    log.info(f"Started {min(3, GLOBAL_MAX_DOWNLOADS)} queue workers")


# ─────────────────────────── Main ───────────────────────────────
def main():
    if not BOT_TOKEN:
        print("ERROR: BOT_TOKEN not set!")
        sys.exit(1)

    cleanup_orphan_jobs()
    log.info("Orphan jobs cleaned.")

    from telegram.request import HTTPXRequest

    builder = ApplicationBuilder().token(BOT_TOKEN).post_init(post_init)

    proxy_url = (
        os.getenv("TELEGRAM_PROXY")
        or os.getenv("HTTPS_PROXY")
        or os.getenv("https_proxy")
        or os.getenv("HTTP_PROXY")
        or os.getenv("http_proxy")
    )

    if proxy_url:
        request = HTTPXRequest(
            proxy=proxy_url,
            connect_timeout=60,
            read_timeout=300,
            write_timeout=300,
            pool_timeout=60,
        )
        builder = builder.request(request).get_updates_request(request)
        log.info("Telegram proxy configured")
    else:
        log.warning("No Telegram proxy configured")

    if USE_LOCAL_API:
        builder = builder.base_url(LOCAL_API_URL)
        log.info(f"Using Local Bot API: {LOCAL_API_URL}")

    app = builder.build()

    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CommandHandler("search", cmd_search))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("cancel", cmd_cancel_all))
    app.add_handler(MessageHandler(filters.Document.ALL, handle_torrent_file))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text))
    app.add_handler(CallbackQueryHandler(callback_router))

    log.info("Bot started.")
    app.run_polling(
        bootstrap_retries=-1,
        drop_pending_updates=False,
    )


if __name__ == "__main__":
    main()

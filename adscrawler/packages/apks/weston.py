import os
import subprocess
import time

from adscrawler.config import get_logger

logger = get_logger(__name__)


WESTON_SOCKET_NAME = "wayland-98"
XDG_RUNTIME_DIR = "/run/user/1000"


def restart_weston() -> None:
    if is_weston_process_running():
        logger.info("Weston already running, killing...")
        kill_weston()
    start_weston()


def kill_weston() -> None:
    subprocess.run(["sudo", "pkill", "weston"], check=False, timeout=60)


def is_weston_running() -> bool:
    return is_weston_process_running() and is_weston_socket_exists()


def is_weston_process_running() -> bool:
    try:
        result = subprocess.run(
            ["pgrep", "-af", f"weston.*-S {WESTON_SOCKET_NAME}"],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            check=False,
        )
        return result.returncode == 0
    except Exception as e:
        logger.warning(f"Failed to check if weston is running: {e}")
        return False


def is_weston_socket_exists() -> bool:
    socket_path = os.path.join(XDG_RUNTIME_DIR, WESTON_SOCKET_NAME)
    return os.path.exists(socket_path)


def start_weston() -> subprocess.Popen | None:
    logger.info("Starting Weston")
    os.environ["WAYLAND_DISPLAY"] = WESTON_SOCKET_NAME
    os.environ["XDG_RUNTIME_DIR"] = XDG_RUNTIME_DIR

    if is_weston_process_running():
        logger.info("Weston process already running, not starting again")
        return None

    weston_process = subprocess.Popen(
        [
            "weston",
            "-B",
            "headless",
            "--width=720",
            "--height=1600",
            "--scale=1",
            "-S",
            WESTON_SOCKET_NAME,
            "--idle-time=0",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )

    ready = False
    timeout = 30
    start_time = time.time()
    while (
        weston_process.poll() is None
        and not ready
        and (time.time() - start_time) < timeout
    ):
        line = weston_process.stdout.readline()
        logger.info(line.strip())
        if "launching '/usr/libexec/weston-desktop-shell'" in line:
            ready = True
            break
        if "maybe another compositor is running" in line:
            logger.info("Weston already running")
            ready = True
            break

    if not ready:
        if weston_process.poll() is not None:
            logger.error("Weston process ended without becoming ready")
        else:
            logger.error(
                f"Weston timed out after {timeout} seconds waiting to be ready"
            )
            weston_process.terminate()
        raise Exception("Weston failed to start")

    logger.info("Weston is ready! Returning process")
    return weston_process

"""Record the guided demo from a real local run. It takes about 80 seconds.

  python -m scripts.record_demo

All from the same run:
  docs/media/      screenshots, demo.mp4 and demo.gif
  docs/demo/       a static replay: the page, the result files and the recorded data

It refuses to run with uncommitted code, so the commit written into the replay is the code
that ran.
"""
from __future__ import annotations

import json
import shutil
import subprocess
import tempfile
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import imageio_ffmpeg
from playwright.sync_api import sync_playwright

from scripts.running import READY, ROOT, running_demo

MEDIA, REPLAY = ROOT / "docs" / "media", ROOT / "docs" / "demo"
SIZE = {"width": 1280, "height": 960}
STEPS = 7
READ_SECONDS = {1: 7, 2: 7, 3: 5, 4: 11, 5: 9, 6: 7, 7: 9}  # After the step has finished.
CODE = ["*.go", "*.sql", "shop", "web", "results"]


def git(*args: str) -> str:
    return subprocess.run(["git", *args], cwd=ROOT, check=True, capture_output=True, text=True).stdout.strip()


def fetch(url: str) -> dict:
    with urllib.request.urlopen(url) as answer:
        return json.load(answer)


def build_replay(link: str, commit: str) -> None:
    shutil.rmtree(REPLAY, ignore_errors=True)
    shutil.copytree(ROOT / "web", REPLAY, ignore=shutil.ignore_patterns("*.go"))
    (REPLAY / "results").mkdir()
    for path in (ROOT / "results").glob("*.json"):
        shutil.copy(path, REPLAY / "results")
    page = REPLAY / "index.html"
    live, replay = 'name="mode" content="live"', 'name="mode" content="replay"'
    html = page.read_text()
    assert live in html
    page.write_text(html.replace(live, replay))
    recording = fetch(link + "recording.json")
    recording["recorded"] = {"date": datetime.now(timezone.utc).isoformat(timespec="seconds"), "commit": commit}
    (REPLAY / "recording.json").write_text(json.dumps(recording, separators=(",", ":")) + "\n")


def encode(video: Path) -> None:
    ffmpeg = imageio_ffmpeg.get_ffmpeg_exe()
    quiet = [ffmpeg, "-y", "-loglevel", "error", "-i", str(video)]
    subprocess.run([*quiet, "-c:v", "libx264", "-pix_fmt", "yuv420p", "-crf", "24",
                    "-movflags", "+faststart", str(MEDIA / "demo.mp4")], check=True)
    subprocess.run([*quiet, "-vf",
                    "fps=2,scale=800:-1:flags=lanczos,split[a][b];[a]palettegen=max_colors=64:stats_mode=diff[p];"
                    "[b][p]paletteuse=dither=none:diff_mode=rectangle", str(MEDIA / "demo.gif")], check=True)


def main() -> None:
    if git("status", "--porcelain", "--", *CODE):
        raise SystemExit("Commit your code first, so the recording can name the commit it shows.")
    commit = git("rev-parse", "--short", "HEAD")
    MEDIA.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as folder, running_demo() as link, sync_playwright() as p:
        browser = p.chromium.launch()
        context = browser.new_context(viewport=SIZE, record_video_dir=folder, record_video_size=SIZE)
        page = context.new_page()
        page.goto(link)
        page.wait_for_selector(READY)
        for step in range(1, STEPS + 1):
            page.get_by_text(f"Step {step} of {STEPS}", exact=True).wait_for()
            if step == 3:
                page.wait_for_timeout(1500)
                page.screenshot(path=MEDIA / "killed.png")
            page.locator("#next:enabled").wait_for()
            if step == 4:
                page.screenshot(path=MEDIA / "one-payment.png")
            page.wait_for_timeout(READ_SECONDS[step] * 1000)
            if step < STEPS:
                page.locator("#next").hover()
                page.wait_for_timeout(300)
                page.locator("#next").click()
        page.locator("#facts-title").scroll_into_view_if_needed()
        page.wait_for_timeout(5000)
        build_replay(link, commit)
        context.close()
        browser.close()
        encode(next(Path(folder).glob("*.webm")))
    print(f"Recorded at commit {commit}. Wrote {MEDIA} and {REPLAY}")


if __name__ == "__main__":
    main()

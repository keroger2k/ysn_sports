  #!/usr/bin/env python3
"""
Download every full-resolution photo from a GotPhoto (gotphoto.com) gallery
that you already have download access to.

It does exactly what clicking "Buy this photo" -> "Download" does in the browser,
but for all photos automatically:

  1. Logs in using your personal magic link (the gph.io/... link).
  2. Walks every page of each gallery (album) and collects all photo IDs.
  3. Downloads each photo's full-resolution original via /shop/direct_download/<id>,
     saving it with its real camera filename (from the Content-Disposition header).

Standard library only -- no `pip install` required.

Usage:
    python3 download_gotphoto.py                 # download everything
    python3 download_gotphoto.py --list-only      # just count photos, download nothing
    python3 download_gotphoto.py --limit 3        # download first 3 per album (test run)
    python3 download_gotphoto.py --workers 8      # more parallel downloads
    python3 download_gotphoto.py --output ~/Photos/yspn

The script is resumable: photos already downloaded (tracked in manifest.json) are
skipped, so you can stop and re-run it any time.
"""

import argparse
import json
import os
import re
import socket
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from http.cookiejar import CookieJar

# --------------------------------------------------------------------------- #
# Configuration -- specific to this gallery. Change these if you reuse it.
# --------------------------------------------------------------------------- #
LOGIN_LINK = "https://gph.io/qXpJICOALKQT"          # your personal magic login link
BASE       = "https://yspn.gotphoto.com"            # the shop host
JOB        = "391461264"                            # the "job" id (from the funnel URL)
GALLERIES  = ["7404306", "7404330"]                 # the two albums (gallery ids)

USER_AGENT = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
              "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36")
TIMEOUT      = 60     # seconds per request
MAX_RETRIES  = 4      # per-request retry attempts on transient failures
PHOTO_ID_RE  = re.compile(r"/shop/photo/([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-"
                          r"[0-9a-f]{4}-[0-9a-f]{12})")
PAGE_RE      = re.compile(r"[?&]page=(\d+)")
META_REFRESH_RE = re.compile(r'http-equiv=["\']refresh["\'][^>]*url=([^"\'>]+)', re.I)
SSL_CTX = ssl.create_default_context()


# --------------------------------------------------------------------------- #
# Low-level HTTP (stdlib urllib, with a shared cookie header set after login)
# --------------------------------------------------------------------------- #
class DownloadError(Exception):
    pass


def _request(url, cookie_header=None, referer=None, method="GET"):
    headers = {"User-Agent": USER_AGENT, "Accept-Language": "en-US,en;q=0.9"}
    if cookie_header:
        headers["Cookie"] = cookie_header
    if referer:
        headers["Referer"] = referer
    return urllib.request.Request(url, headers=headers, method=method)


def http_get(url, cookie_header=None, referer=None):
    """GET a URL with retries. Returns (status, response_headers, body_bytes)."""
    last_err = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            req = _request(url, cookie_header, referer)
            with urllib.request.urlopen(req, timeout=TIMEOUT, context=SSL_CTX) as resp:
                return resp.status, resp.headers, resp.read()
        except urllib.error.HTTPError as e:
            # 4xx (except 429) are not worth retrying
            if e.code not in (429, 500, 502, 503, 504):
                return e.code, e.headers, e.read()
            last_err = e
        except (urllib.error.URLError, socket.timeout, ssl.SSLError) as e:
            last_err = e
        time.sleep(min(2 ** attempt, 10))
    raise DownloadError(f"GET failed after {MAX_RETRIES} tries: {url} ({last_err})")


def stream_to_file(url, dest_part, cookie_header, referer):
    """Download `url` to `dest_part`. Returns (content_disposition, bytes_written)."""
    last_err = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            req = _request(url, cookie_header, referer)
            with urllib.request.urlopen(req, timeout=TIMEOUT, context=SSL_CTX) as resp:
                ctype = resp.headers.get("Content-Type", "")
                if "image" not in ctype:
                    # Almost always means the session expired or access was lost:
                    # the server returns the HTML login/error page instead of a JPEG.
                    raise DownloadError(
                        f"expected an image but got '{ctype}'. "
                        f"Your login session may have expired -- re-run the script.")
                cdisp = resp.headers.get("Content-Disposition", "")
                written = 0
                with open(dest_part, "wb") as fh:
                    while True:
                        chunk = resp.read(65536)
                        if not chunk:
                            break
                        fh.write(chunk)
                        written += len(chunk)
                return cdisp, written
        except urllib.error.HTTPError as e:
            if e.code not in (429, 500, 502, 503, 504):
                raise DownloadError(f"HTTP {e.code} for {url}")
            last_err = e
        except (urllib.error.URLError, socket.timeout, ssl.SSLError) as e:
            last_err = e
        time.sleep(min(2 ** attempt, 10))
    raise DownloadError(f"download failed after {MAX_RETRIES} tries: {url} ({last_err})")


# --------------------------------------------------------------------------- #
# Authentication
# --------------------------------------------------------------------------- #
def authenticate(login_link):
    """Follow the gph.io magic link, perform quick_login, and return a Cookie header."""
    jar = CookieJar()
    opener = urllib.request.build_opener(
        urllib.request.HTTPCookieProcessor(jar),
        urllib.request.HTTPSHandler(context=SSL_CTX),
    )
    opener.addheaders = [("User-Agent", USER_AGENT)]

    # Step 1: the gph.io link is an HTML page with a <meta refresh> to the real
    # quick_login URL. Fetch it and extract that URL.
    with opener.open(_request(login_link), timeout=TIMEOUT) as resp:
        html = resp.read().decode("utf-8", "ignore")
    m = META_REFRESH_RE.search(html)
    if not m:
        raise DownloadError("Could not find the redirect in the login link. "
                            "Is the gph.io link still valid?")
    quick_login_url = m.group(1).strip()

    # Step 2: hit quick_login -- this sets the FOTOGRAF session cookie and
    # redirects into the funnel account (urllib follows the 302 automatically).
    with opener.open(_request(quick_login_url), timeout=TIMEOUT) as resp:
        final_url = resp.geturl()
        body = resp.read().decode("utf-8", "ignore")

    cookie_header = "; ".join(f"{c.name}={c.value}" for c in jar)
    if "FOTOGRAF" not in cookie_header or "logout" not in body.lower():
        raise DownloadError(
            "Login did not succeed (no session cookie / not logged in). "
            "The magic link may have expired -- grab a fresh one from your "
            "email or text and update LOGIN_LINK at the top of this script.")
    print(f"  logged in -> {final_url}")
    return cookie_header


# --------------------------------------------------------------------------- #
# Enumerate all photos in a gallery
# --------------------------------------------------------------------------- #
def enumerate_gallery(gallery, cookie_header, limit=0):
    """Return an ordered, de-duplicated list of photo UUIDs for one gallery."""
    def page_url(page):
        return (f"{BASE}/funnel/overview/{JOB}/{gallery}"
                f"/url_language:default_website_language?page={page}")

    status, _, body = http_get(page_url(1), cookie_header)
    html = body.decode("utf-8", "ignore")
    max_page = max([int(p) for p in PAGE_RE.findall(html)] + [1])

    seen, ordered = set(), []

    def collect(page_html):
        for uid in PHOTO_ID_RE.findall(page_html):
            if uid not in seen:
                seen.add(uid)
                ordered.append(uid)

    collect(html)
    for page in range(2, max_page + 1):
        _, _, body = http_get(page_url(page), cookie_header)
        collect(body.decode("utf-8", "ignore"))

    if limit:
        ordered = ordered[:limit]
    return ordered, max_page


# --------------------------------------------------------------------------- #
# Filenames / manifest
# --------------------------------------------------------------------------- #
_SAFE_RE = re.compile(r'[^A-Za-z0-9._-]+')


def filename_from_disposition(cdisp, fallback):
    """Extract a clean filename from a Content-Disposition header."""
    name = None
    m = re.search(r'filename\*\s*=\s*[^\'"]*\'\'([^;]+)', cdisp, re.I)
    if m:
        name = urllib.request.unquote(m.group(1))
    if not name:
        m = re.search(r'filename\s*=\s*"([^"]+)"', cdisp, re.I) or \
            re.search(r'filename\s*=\s*([^;]+)', cdisp, re.I)
        if m:
            name = m.group(1).strip().strip('"')
    if not name:
        name = fallback
    name = _SAFE_RE.sub("_", os.path.basename(name)).strip("._") or fallback
    return name


class Manifest:
    """Tiny JSON-backed record of what we've downloaded (for resume + dedup)."""

    def __init__(self, path):
        self.path = path
        self.lock = threading.Lock()
        self.data = {}
        if os.path.exists(path):
            try:
                with open(path) as fh:
                    self.data = json.load(fh)
            except (ValueError, OSError):
                self.data = {}
        # Track filenames already used per album dir to avoid collisions.
        self.used = {}
        for uid, rec in self.data.items():
            self.used.setdefault(rec["album"], set()).add(rec["file"])

    def is_done(self, uid, output_dir):
        rec = self.data.get(uid)
        return bool(rec and rec.get("status") == "done"
                    and os.path.exists(os.path.join(output_dir, rec["album"], rec["file"])))

    def reserve_name(self, album, uid, base_name):
        """Pick a unique filename within an album dir and reserve it."""
        with self.lock:
            used = self.used.setdefault(album, set())
            name = base_name
            if name in used:
                root, ext = os.path.splitext(base_name)
                name = f"{root}_{uid[:8]}{ext}"
            used.add(name)
            return name

    def record(self, uid, album, name, size, status="done"):
        with self.lock:
            self.data[uid] = {"album": album, "file": name,
                              "size": size, "status": status}

    def save(self):
        with self.lock:
            tmp = self.path + ".tmp"
            with open(tmp, "w") as fh:
                json.dump(self.data, fh, indent=2)
            os.replace(tmp, self.path)


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #
def main():
    ap = argparse.ArgumentParser(description="Bulk-download GotPhoto gallery photos.")
    default_out = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                               "gotphoto_downloads")
    ap.add_argument("--output", default=default_out,
                    help=f"download folder (default: {default_out})")
    ap.add_argument("--workers", type=int, default=5,
                    help="parallel downloads (default: 5)")
    ap.add_argument("--limit", type=int, default=0,
                    help="download at most N photos per album (0 = all; for testing)")
    ap.add_argument("--list-only", action="store_true",
                    help="only enumerate and count photos; download nothing")
    ap.add_argument("--login-link", default=LOGIN_LINK,
                    help="override the gph.io magic login link")
    args = ap.parse_args()

    output_dir = os.path.expanduser(args.output)

    print("Authenticating...")
    cookie_header = authenticate(args.login_link)

    # Enumerate both albums.
    print("\nFinding photos in each album...")
    tasks = []  # (gallery, album_name, uuid)
    for gallery in GALLERIES:
        album = f"album_{gallery}"
        uuids, pages = enumerate_gallery(gallery, cookie_header, args.limit)
        print(f"  {album}: {len(uuids)} photos ({pages} pages)")
        tasks.extend((gallery, album, uid) for uid in uuids)

    print(f"\nTotal: {len(tasks)} photos")
    if args.list_only:
        return

    os.makedirs(output_dir, exist_ok=True)
    for gallery in GALLERIES:
        os.makedirs(os.path.join(output_dir, f"album_{gallery}"), exist_ok=True)

    manifest = Manifest(os.path.join(output_dir, "manifest.json"))

    # Counters
    state = {"done": 0, "skipped": 0, "failed": 0}
    failures = []
    counter_lock = threading.Lock()
    total = len(tasks)

    def worker(task):
        gallery, album, uid = task
        if manifest.is_done(uid, output_dir):
            with counter_lock:
                state["skipped"] += 1
            return
        url = f"{BASE}/shop/direct_download/{uid}"
        referer = (f"{BASE}/shop/photo/{uid}/0/"
                   f"url_language:default_website_language?funnel=1")
        album_dir = os.path.join(output_dir, album)
        part = os.path.join(album_dir, f".{uid}.part")
        try:
            cdisp, size = stream_to_file(url, part, cookie_header, referer)
            name = filename_from_disposition(cdisp, f"{uid}.jpg")
            name = manifest.reserve_name(album, uid, name)
            os.replace(part, os.path.join(album_dir, name))
            manifest.record(uid, album, name, size)
            with counter_lock:
                state["done"] += 1
        except Exception as e:  # noqa: BLE001  -- keep going on individual failures
            if os.path.exists(part):
                try:
                    os.remove(part)
                except OSError:
                    pass
            with counter_lock:
                state["failed"] += 1
                failures.append((album, uid, str(e)))

    print(f"\nDownloading to: {output_dir}")
    print(f"Workers: {args.workers}\n")

    start = time.time()
    saved_at = 0
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(worker, t) for t in tasks]
        for i, _ in enumerate(as_completed(futures), 1):
            done, skipped, failed = state["done"], state["skipped"], state["failed"]
            print(f"\r  {i}/{total}  downloaded={done} skipped={skipped} "
                  f"failed={failed}", end="", flush=True)
            if i - saved_at >= 50:        # periodic manifest checkpoint
                manifest.save()
                saved_at = i
    manifest.save()

    elapsed = time.time() - start
    print(f"\n\nDone in {elapsed:.0f}s. "
          f"downloaded={state['done']} skipped={state['skipped']} "
          f"failed={state['failed']}")
    if failures:
        print(f"\n{len(failures)} failures (re-run the script to retry them):")
        for album, uid, msg in failures[:20]:
            print(f"  {album}/{uid}: {msg}")
        if len(failures) > 20:
            print(f"  ... and {len(failures) - 20} more")
        sys.exit(1)


if __name__ == "__main__":
    main()

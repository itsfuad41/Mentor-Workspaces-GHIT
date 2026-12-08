"""
File share: download-only access to ONE folder, with a username and password, over its own temporary Cloudflare link.

It is a separate little server from the project server, so the public file link can never reach the database.
It listens on port 5000: people on the office network use this PC's address, everyone else the Cloudflare link.
"""
import base64
import hashlib
import hmac
import html
import http.server
import json
import mimetypes
import os
import secrets
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

import fuads_server_core as core

DEFAULT_FOLDER = r"C:\Fuad's Shared" if core.IS_WINDOWS else os.path.join(os.path.expanduser("~"), "Fuad's Shared")
MAX_FAILS, LOCK_SECONDS = 10, 300
SHARE_PORT = 5000
FIXED_LINK = "https://fuads-share.netlify.app"      # forwards visitors to the current temporary link


class _Server(http.server.ThreadingHTTPServer):
    daemon_threads = True
    # on Windows "reuse address" would let us share the port with another program without any error
    allow_reuse_address = not core.IS_WINDOWS


def _hash(salt, user, password):
    return hashlib.pbkdf2_hmac("sha256", f"{user}:{password}".encode("utf-8"), salt.encode("ascii"), 120_000).hex()


def _inside(path, root):
    path, root = os.path.normcase(path), os.path.normcase(root)
    try:
        return os.path.commonpath([path, root]) == root
    except ValueError:      # different drives
        return False


def check_folder(folder):
    """Refuse folders that would hand out far more than the user means to share."""
    folder = str(folder or "").strip().strip('"')
    if not folder or not os.path.isabs(folder):
        raise ValueError("Enter the full folder path, like " + DEFAULT_FOLDER)
    real = os.path.realpath(folder)
    if os.path.dirname(real) == real:
        raise ValueError("A whole drive cannot be shared. Make a folder just for sharing.")
    if _inside(os.path.realpath(os.path.expanduser("~")), real):
        raise ValueError("Your whole user folder cannot be shared. Make a folder just for sharing.")
    data = os.path.realpath(core.DATA_DIR)
    if _inside(data, real) or _inside(real, data):
        raise ValueError("That folder holds this app's own data and keys. Choose another one.")
    return folder


class Share:
    def __init__(self):
        self.tunnel = core.Tunnel()
        self.httpd = None
        self.port = 0
        self.root = ""
        self.downloads = 0
        self.fails = {}          # visitor -> (count, last time)
        self._good = None        # digest of the last accepted login header (so each request is not re-hashed)
        self._lock = threading.Lock()
        self._wanted = False
        self._watching = False
        self.fixed_error = ""
        self._sent = (None, 0.0)   # (address last saved online, when)

    # ---- settings ----
    def settings(self):
        cfg = core.load_config()
        return {"folder": cfg.get("share_folder") or DEFAULT_FOLDER, "user": cfg.get("share_user") or "fuad",
                "password_saved": bool(cfg.get("share_hash")), "auto": bool(cfg.get("share_auto"))}

    def save_key(self, key):
        key = str(key or "").strip()
        if not key:
            raise ValueError("Paste the fixed link key.")
        cfg = core.load_config()
        cfg["share_link_key"] = key
        if not core.save_config(cfg):
            raise ValueError("Could not save the settings to " + core.CONFIG_PATH)
        self._sent, self.fixed_error = (None, 0.0), ""

    def save(self, folder, user, password, auto):
        folder = check_folder(folder)
        user = str(user or "").strip()
        if not user or ":" in user:
            raise ValueError("Enter a username (without a colon).")
        cfg = core.load_config()
        password = str(password or "")
        if password:
            if len(password) < 8:
                raise ValueError("Use a password of 8 characters or more.")
            salt = secrets.token_hex(16)
            cfg["share_salt"], cfg["share_hash"] = salt, _hash(salt, user, password)
        elif not cfg.get("share_hash") or user != cfg.get("share_user"):
            raise ValueError("Type the password too.")
        os.makedirs(folder, exist_ok=True)
        cfg["share_folder"], cfg["share_user"], cfg["share_auto"] = folder, user, bool(auto)
        if not core.save_config(cfg):
            raise ValueError("Could not save the settings to " + core.CONFIG_PATH)
        self._good = None
        if self.httpd:
            self.root = os.path.realpath(folder)

    # ---- start / stop ----
    def start(self):
        with self._lock:
            cfg = core.load_config()
            if not cfg.get("share_hash"):
                raise RuntimeError("Save a folder and password first.")
            folder = check_folder(cfg.get("share_folder") or DEFAULT_FOLDER)
            os.makedirs(folder, exist_ok=True)
            self.root = os.path.realpath(folder)
            if not self.httpd:
                try:
                    self.httpd = _Server(("0.0.0.0", SHARE_PORT), _handler(self))
                except OSError as error:
                    raise RuntimeError(f"Port {SHARE_PORT} is already in use. Close the other file server (such as dufs) and try again.") from error
                self.port = self.httpd.server_address[1]
                threading.Thread(target=self.httpd.serve_forever, daemon=True).start()
                core.log(f"File share started for {self.root}")
            self._wanted = True
            self.tunnel.start(self.port)
            if not self._watching:
                self._watching = True
                threading.Thread(target=self._watch, daemon=True).start()

    def _watch(self):
        """Saves each new link online for the fixed link, and starts a dropped link again while sharing is on."""
        retry = 0.0
        while True:
            time.sleep(3)
            with self._lock:
                if self._wanted and self.tunnel.state == "error" and time.time() >= retry:
                    retry = time.time() + 30
                    self.tunnel.start(self.port)
            if self._wanted:
                url = (self.tunnel.url or "") if self.tunnel.state == "connected" else ""
                # sent only when it changes (each call uses a little Netlify allowance); a failed send is retried
                if url != self._sent[0] or (self.fixed_error and time.time() - self._sent[1] >= 60):
                    self.publish(url)

    def publish(self, url):
        key = core.load_config().get("share_link_key")
        if not key:
            return
        self._sent = (url, time.time())
        req = urllib.request.Request(FIXED_LINK + "/update", data=json.dumps({"url": url}).encode(), method="POST",
                                     headers={"Content-Type": "application/json", "X-Share-Key": key, "User-Agent": "FuadServer/3"})
        try:
            with urllib.request.urlopen(req, timeout=20):
                self.fixed_error = ""
        except urllib.error.HTTPError as error:
            self.fixed_error = "The key was not accepted." if error.code == 403 else f"Netlify answered with error {error.code}."
        except (urllib.error.URLError, OSError) as error:
            self.fixed_error = f"Could not reach Netlify: {getattr(error, 'reason', error)}"

    def stop(self):
        with self._lock:
            self._wanted = False
            self.tunnel.stop()
            httpd, self.httpd = self.httpd, None
            if httpd:
                httpd.shutdown()
                httpd.server_close()
                core.log("File share stopped.")
                self.publish("")

    def status(self):
        t = self.tunnel
        return dict(self.settings(), fixed=FIXED_LINK, key_saved=bool(core.load_config().get("share_link_key")), fixed_error=self.fixed_error, on=self.httpd is not None, downloads=self.downloads,
                    lan=[f"http://{a}:{self.port}" for a in core.lan_addresses()] if self.httpd else [],
                    link={"state": t.state, "url": t.url or "", "error": t.error, "detail": t.detail, "running": t.running})

    # ---- used by the web handler ----
    def check_login(self, header, visitor):
        """200 = in, 401 = ask again, 429 = too many wrong tries."""
        count, last = self.fails.get(visitor, (0, 0))
        if count >= MAX_FAILS and time.time() - last < LOCK_SECONDS:
            return 429
        if not header.startswith("Basic "):
            return 401
        digest = hashlib.sha256(header.encode("utf-8", "replace")).digest()
        if self._good and hmac.compare_digest(digest, self._good):
            return 200
        cfg = core.load_config()
        try:
            user, password = base64.b64decode(header[6:]).decode("utf-8").split(":", 1)
        except (ValueError, UnicodeDecodeError):
            user, password = "", ""
        if hmac.compare_digest(_hash(cfg.get("share_salt", ""), user, password), cfg.get("share_hash", "-")):
            self._good = digest
            self.fails.pop(visitor, None)
            return 200
        self.fails[visitor] = ((count if time.time() - last < LOCK_SECONDS else 0) + 1, time.time())
        return 401

    def resolve(self, url_path):
        """The real file or folder for a web path, or None if it points anywhere outside the shared folder."""
        parts = [p for p in urllib.parse.unquote(url_path).replace("\\", "/").split("/") if p]
        if any(p.startswith(".") or ":" in p or "\0" in p for p in parts):
            return None
        target = os.path.realpath(os.path.join(self.root, *parts))
        return target if _inside(target, self.root) and os.path.exists(target) else None


def _size(n):
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024


PAGE = """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Fuad's Share</title><style>
body{margin:0;background:#eef2f6;color:#17222d;font:15px/1.5 "Segoe UI",system-ui,sans-serif}
main{max-width:760px;margin:0 auto;padding:24px 16px}h1{margin:0 0 2px;font-size:22px}p{margin:0 0 14px;color:#64748b}
ul{list-style:none;margin:0;padding:0;background:#fff;border:1px solid #dbe3eb;border-radius:12px;overflow:hidden}
li+li{border-top:1px solid #dbe3eb}a{display:flex;gap:12px;padding:12px 14px;color:inherit;text-decoration:none}a:hover{background:#f4f7fa}
.n{flex:1;overflow-wrap:anywhere}.s{color:#64748b;white-space:nowrap}li.e{padding:14px;color:#64748b}
@media(prefers-color-scheme:dark){body{background:#0e151c;color:#e6edf3}ul{background:#16212b;border-color:#263441}li+li{border-color:#263441}a:hover{background:#1b2833}}
</style></head><body><main><h1>Fuad's Share</h1><p>%s</p><ul>%s</ul></main></body></html>"""


def _handler(share):
    class H(http.server.BaseHTTPRequestHandler):
        server_version = "FuadsShare"
        sys_version = ""
        timeout = 120

        def log_message(self, *a):
            pass

        def _head(self, code, ctype, length, extra=()):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(length))
            self.send_header("Cache-Control", "private, no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            for k, v in extra:
                self.send_header(k, v)
            self.end_headers()

        def _text(self, code, text, extra=()):
            body = text.encode("utf-8")
            self._head(code, "text/plain; charset=utf-8", len(body), extra)
            if self.command != "HEAD":
                self.wfile.write(body)

        def do_GET(self):
            visitor = self.client_address[0]
            if visitor == "127.0.0.1":       # came through the tunnel: only then is Cloudflare's header trustworthy
                visitor = self.headers.get("CF-Connecting-IP") or visitor
            code = share.check_login(self.headers.get("Authorization") or "", visitor)
            if code == 429:
                return self._text(429, "Too many wrong tries. Wait 5 minutes.")
            if code == 401:
                return self._text(401, "Username and password needed.", [("WWW-Authenticate", 'Basic realm="Fuad\'s Share", charset="UTF-8"')])
            path = urllib.parse.urlsplit(self.path).path
            target = share.resolve(path)
            if not target:
                return self._text(404, "Not found.")
            try:
                if os.path.isdir(target):
                    return self._list(path, target)
                return self._file(target)
            except (BrokenPipeError, ConnectionError, TimeoutError):
                pass
            except OSError:
                self._text(404, "Not found.")

        do_HEAD = do_GET

        def _list(self, path, folder):
            base = path.rstrip("/") + "/"
            rows = []
            if folder != share.root:
                rows.append(f'<li><a href="{html.escape(base)}../"><span class="n">&#8617; Back</span></a></li>')
            entries = sorted(os.scandir(folder), key=lambda e: (not e.is_dir(), e.name.lower()))
            shown = 0
            for e in entries:
                if e.name.startswith(".") or not share.resolve(base + urllib.parse.quote(e.name)):
                    continue
                isdir = e.is_dir()
                href = html.escape(base + urllib.parse.quote(e.name) + ("/" if isdir else ""))
                size = "folder" if isdir else _size(e.stat().st_size)
                rows.append(f'<li><a href="{href}"><span>{"&#128193;" if isdir else "&#128196;"}</span><span class="n">{html.escape(e.name)}</span><span class="s">{size}</span></a></li>')
                shown += 1
            if not shown:
                rows.append('<li class="e">No files here yet.</li>')
            body = (PAGE % ("Click a file to download it.", "".join(rows))).encode("utf-8", "replace")
            self._head(200, "text/html; charset=utf-8", len(body))
            if self.command != "HEAD":
                self.wfile.write(body)

        def _file(self, target):
            with open(target, "rb") as fh:
                size = os.fstat(fh.fileno()).st_size
                start, end, code, extra = 0, size - 1, 200, []
                rng = self.headers.get("Range") or ""
                if rng.startswith("bytes=") and "," not in rng:        # lets a broken download continue
                    a, _, b = rng[6:].partition("-")
                    try:
                        if a:
                            start, end = int(a), min(int(b) if b else size - 1, size - 1)
                        else:
                            start = max(0, size - int(b))
                    except ValueError:
                        start, end = 0, size - 1
                    else:
                        if start > end or start >= size:
                            return self._text(416, "Bad range.", [("Content-Range", f"bytes */{size}")])
                        code, extra = 206, [("Content-Range", f"bytes {start}-{end}/{size}")]
                # always a download: a shared .html file must never run as a page on this address
                name = urllib.parse.quote(os.path.basename(target))
                extra += [("Content-Disposition", f"attachment; filename*=UTF-8''{name}"), ("Accept-Ranges", "bytes")]
                left = end - start + 1
                self._head(code, mimetypes.guess_type(target)[0] or "application/octet-stream", left, extra)
                if self.command == "HEAD":
                    return
                fh.seek(start)
                while left > 0:
                    chunk = fh.read(min(262144, left))
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    left -= len(chunk)
                if start == 0:
                    share.downloads += 1

    return H

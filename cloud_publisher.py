#!/usr/bin/env python3
"""
cloud_publisher.py - runs on GitHub Actions every 15 minutes (standard library only).

Reads queue.json and publishes every "pending" Reel whose scheduled_ist time has arrived
(compared in Asia/Kolkata time) through Composio's API:
  1. create a REELS container      (INSTAGRAM_POST_IG_USER_MEDIA)
  2. wait until status_code=FINISHED (INSTAGRAM_GET_POST_STATUS)
  3. publish it live                (INSTAGRAM_POST_IG_USER_MEDIA_PUBLISH)
  4. read it back for the permalink (INSTAGRAM_GET_IG_MEDIA)
and marks the item "published" in queue.json (the workflow commits the file back).

Modes (--mode):
  post    publish due Reels (default; used by the schedule)
  check   test the Composio connection, list Instagram connected-account ids, show the queue
  dryrun  run the whole flow with fake responses: no API calls, queue.json not changed
  commit  save queue.json to GitHub, merged with the newest copy there (workflow's last step)

No double posts (fixed after 2026-12-17): before each Reel it re-reads the newest queue.json from
GitHub and skips anything already marked published there, and it skips a Reel whose exact caption
already went live on Instagram in the last 36 hours.

Account lock (PEAK POP CULTURE FACTORY): this copy may only ever post to EXPECTED_USERNAME.
Before any Instagram call in post/check mode it asks Instagram "who am I?" (INSTAGRAM_GET_USER_INFO,
ig_user_id "me") on the connected account and stops unless the answer is exactly EXPECTED_USERNAME.
Usernames in FORBIDDEN_USERNAMES (the user's other pages) are always refused. If LOCKED_ACCOUNT_ID is
filled in, the COMPOSIO_CONNECTED_ACCOUNT_ID secret must match it too. The IG user id is never taken
from the environment: it is the id Instagram returns for the verified account.

Environment:
  COMPOSIO_API_KEY               Composio project API key (required for post/check)
  COMPOSIO_CONNECTED_ACCOUNT_ID  Instagram connected-account id in Composio (must be the locked account)
  QUEUE_PATH                     optional, defaults to queue.json next to this script
"""

import argparse
import json
import os
import random
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

API = "https://backend.composio.dev/api/v3.1"
IST = timezone(timedelta(hours=5, minutes=30), "IST")
HERE = os.path.dirname(os.path.abspath(__file__))
QUEUE_PATH = os.environ.get("QUEUE_PATH") or os.path.join(HERE, "queue.json")
# ---------- account lock: the only Instagram account this publisher may post to ----------
EXPECTED_USERNAME = "peakpopculturee"  # without "@"; the Peak Pop Culture page
EXPECTED_IG_ID = "40690279507286316"  # Instagram's own id for @peakpopculturee (checked 2026-12-19)
LOCKED_ACCOUNT_ID = "ca_1ubZXkfhX8L4" # Composio connected_account_id of @peakpopculturee (GitHub check, 2026-12-19)
FORBIDDEN_USERNAMES = {"gtainsidertips", "hanniesaysx", "mrbjewellerss"}
FORBIDDEN_IG_IDS = {"29491675417162989", "29698363816464951", "29558879280438127"}
IG_USER_ID = ""                       # set by verify_account() from Instagram's own answer
MAX_LATE = timedelta(hours=12)        # never posted and older than this -> skipped, not posted late
MAX_ATTEMPTS = 3
POLL_EVERY_SECONDS = 10
POLL_LIMIT = timedelta(minutes=10)


def log(msg):
    print(f"[{datetime.now(IST):%Y-%m-%d %H:%M:%S} IST] {msg}", flush=True)


# ---------- caption rule: literal "#", never "%23" or any %XX ----------
def caption_problem(caption):
    if not caption or not caption.strip():
        return "caption is empty"
    if "%23" in caption:
        return 'contains "%23" (must be a literal "#")'
    if re.search(r"%[0-9A-Fa-f]{2}", caption):
        return "contains URL-encoded characters (%XX)"
    if not re.search(r"(^|\s)#\w", caption):
        return 'has no hashtags starting with "#"'
    return None


# ---------- queue file ----------
def load_queue():
    with open(QUEUE_PATH, encoding="utf-8-sig") as f:
        q = json.load(f)
    if isinstance(q, list):
        q = {"items": q}
    q.setdefault("items", [])
    return q


def save_queue(q):
    tmp = QUEUE_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(q, f, ensure_ascii=False, indent=2)   # keeps "#" and "&" literal
        f.write("\n")
    os.replace(tmp, QUEUE_PATH)


def parse_when(value):
    text = str(value).strip().replace("Z", "+00:00")
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:              # no offset written -> treat as IST
        dt = dt.replace(tzinfo=IST)
    return dt.astimezone(IST)


def now_utc():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def find_value(obj, key):
    """Find a key anywhere in a nested response (Composio may wrap data differently)."""
    if isinstance(obj, dict):
        if obj.get(key) not in (None, ""):
            return obj[key]
        for v in obj.values():
            r = find_value(v, key)
            if r not in (None, ""):
                return r
    elif isinstance(obj, list):
        for v in obj:
            r = find_value(v, key)
            if r not in (None, ""):
                return r
    return None


# ---------- Composio ----------
class Composio:
    def __init__(self, api_key, account_id, dry=False):
        self.api_key = api_key
        self.account_id = account_id
        self.dry = dry
        self._fake_status_calls = 0
        self.last_caption = ""
        self.user_id = os.environ.get("COMPOSIO_USER_ID", "").strip()   # looked up automatically if empty

    def resolve_user_id(self):
        """Composio needs the connection's user_id along with connected_account_id."""
        if self.user_id or self.dry:
            return
        for a in self.instagram_accounts():
            if a.get("id") == self.account_id:
                self.user_id = str(a.get("user_id") or "")
                break
        if not self.user_id:
            raise RuntimeError("couldn't find the user_id for COMPOSIO_CONNECTED_ACCOUNT_ID "
                               "(is the id right, and from the same project as the API key?)")

    def request(self, method, path, body=None):
        data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        req = urllib.request.Request(
            API + path,
            data=data,
            method=method,
            headers={
                "x-api-key": self.api_key,
                "Content-Type": "application/json; charset=utf-8",
                "Accept": "application/json",
                "User-Agent": "pop-culture-factory-cloud-publisher/1.0",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                raw = r.read().decode("utf-8")
                return json.loads(raw) if raw.strip() else {}
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", "replace")[:800]
            raise RuntimeError(f"Composio {method} {path} -> HTTP {e.code}: {detail}") from None
        except urllib.error.URLError as e:
            raise RuntimeError(f"Composio {method} {path} -> network error: {e.reason}") from None

    def tool(self, slug, arguments):
        target = str(arguments.get("ig_user_id") or "")
        if slug != "INSTAGRAM_GET_USER_INFO" and target and (not IG_USER_ID or target != IG_USER_ID):
            raise WrongAccount(f"{slug} blocked: ig_user_id {target} is not the verified @{EXPECTED_USERNAME} account")
        if target in FORBIDDEN_IG_IDS:
            raise WrongAccount(f"{slug} blocked: ig_user_id {target} belongs to a forbidden account")
        if self.dry:
            return self._fake(slug, arguments)
        self.resolve_user_id()
        out = self.request("POST", f"/tools/execute/{slug}",
                           {"connected_account_id": self.account_id, "user_id": self.user_id,
                            "arguments": arguments})
        if not out.get("successful"):
            raise RuntimeError(f"{slug} failed: {json.dumps(out.get('error'), ensure_ascii=False)[:800]}")
        return out.get("data") or {}

    def instagram_accounts(self):
        out = self.request("GET", "/connected_accounts?toolkit_slugs=instagram&limit=50")
        items = out.get("items") or []
        return [a for a in items if ((a.get("toolkit") or {}).get("slug") or "").lower() == "instagram"]

    def _fake(self, slug, arguments):
        if slug == "INSTAGRAM_POST_IG_USER_MEDIA":
            return {"id": f"dry_container_{random.randint(1000, 9999)}"}
        if slug == "INSTAGRAM_GET_POST_STATUS":
            self._fake_status_calls += 1
            return {"status_code": "IN_PROGRESS" if self._fake_status_calls % 2 else "FINISHED"}
        if slug == "INSTAGRAM_POST_IG_USER_MEDIA_PUBLISH":
            return {"id": f"dry_media_{random.randint(1000, 9999)}"}
        if slug == "INSTAGRAM_GET_IG_MEDIA":
            return {"id": arguments.get("ig_media_id"), "caption": self.last_caption,
                    "permalink": "https://www.instagram.com/reel/DRYRUN/"}
        return {}


# ---------- duplicate guard: is this caption already live on Instagram? ----------
def already_on_instagram(c, caption):
    """Return (media_id, permalink) if a post with this exact caption went up in the last 36 hours.
    A failed check never blocks posting."""
    if c.dry:
        return None
    try:
        res = c.tool("INSTAGRAM_GET_IG_USER_MEDIA",
                     {"ig_user_id": IG_USER_ID, "limit": 15, "fields": "id,caption,permalink,timestamp"})
        media = res.get("data") if isinstance(res, dict) else None
        if not isinstance(media, list):
            media = find_value(res, "data")
        cutoff = datetime.now(timezone.utc) - timedelta(hours=36)
        for m in media if isinstance(media, list) else []:
            if str(m.get("caption") or "").strip() != caption.strip():
                continue
            try:
                when = datetime.fromisoformat(str(m.get("timestamp")).replace("Z", "+00:00").replace("+0000", "+00:00"))
            except Exception:
                when = datetime.now(timezone.utc)
            if when >= cutoff:
                return str(m.get("id") or ""), str(m.get("permalink") or "")
    except Exception as e:
        log(f"  (duplicate check skipped: {e})")
    return None


# ---------- publish one item ----------
def publish_item(c, item, save):
    caption = str(item.get("caption") or "")
    problem = caption_problem(caption)
    if problem:
        raise RuntimeError(f"caption check failed: {problem}")
    c.last_caption = caption

    if not item.get("creation_id"):
        found = already_on_instagram(c, caption)
        if found:
            item["status"] = "published"
            item["media_id"] = found[0]
            if found[1]:
                item["permalink"] = found[1]
            item["note"] = "already live on Instagram; not posted again"
            item.pop("last_error", None)
            save()
            log(f"  already live ({found[1] or found[0]}), NOT posting again")
            return False

    creation_id = item.get("creation_id")          # reuse a container from an earlier attempt
    if not creation_id:
        created = c.tool("INSTAGRAM_POST_IG_USER_MEDIA", {
            "ig_user_id": IG_USER_ID,
            "media_type": "REELS",
            "video_url": str(item["video_url"]),
            "caption": caption,                    # literal "#" - never encoded
            "share_to_feed": True,
        })
        creation_id = str(find_value(created, "id") or "")
        if not creation_id:
            raise RuntimeError("container created but no id returned")
        item["creation_id"] = creation_id
        save()
        log(f"  container {creation_id} created")

    deadline = datetime.now(timezone.utc) + POLL_LIMIT
    while True:
        st = c.tool("INSTAGRAM_GET_POST_STATUS", {"creation_id": creation_id})
        code = str(find_value(st, "status_code") or find_value(st, "status") or "")
        log(f"  status_code: {code or '?'}")
        if code == "FINISHED":
            break
        if code in ("ERROR", "EXPIRED"):
            item.pop("creation_id", None)
            raise RuntimeError(f"container status {code}")
        if datetime.now(timezone.utc) > deadline:
            raise RuntimeError("container did not reach FINISHED within 10 minutes")
        if not c.dry:
            time.sleep(POLL_EVERY_SECONDS)

    pub = c.tool("INSTAGRAM_POST_IG_USER_MEDIA_PUBLISH",
                 {"ig_user_id": IG_USER_ID, "creation_id": creation_id, "max_wait_seconds": 60})
    media_id = str(find_value(pub, "id") or "")
    if not media_id:
        raise RuntimeError("publish returned no media id")
    item["status"] = "published"
    item["media_id"] = media_id
    item["published_utc"] = now_utc()
    item.pop("last_error", None)
    save()
    log(f"  PUBLISHED media {media_id}")

    try:
        media = c.tool("INSTAGRAM_GET_IG_MEDIA", {"ig_media_id": media_id, "fields": "id,caption,permalink"})
        link = find_value(media, "permalink")
        if link:
            item["permalink"] = link
            log(f"  {link}")
        live = find_value(media, "caption")
        if live and live != caption:
            log(f"  WARNING: live caption differs from queued caption: {live!r}")
        save()
    except Exception as e:  # already published; just couldn't read it back
        log(f"  (published, but couldn't read it back: {e})")
    return True


# ---------- account lock ----------
class WrongAccount(RuntimeError):
    pass


def verify_account(c):
    """Ask Instagram which account the connected account really is, and refuse anything but
    EXPECTED_USERNAME. Sets IG_USER_ID from Instagram's answer. Raises WrongAccount otherwise."""
    global IG_USER_ID
    expected = EXPECTED_USERNAME.strip().lstrip("@").lower()
    if c.dry:
        IG_USER_ID = "dry_ig_user"
        log(f"Posting account verified: @{expected} (dry run, not checked)")
        return
    if not expected or expected == "your_handle":
        raise WrongAccount("EXPECTED_USERNAME is still the placeholder; set the real handle in cloud_publisher.py")
    if expected in FORBIDDEN_USERNAMES:
        raise WrongAccount(f"EXPECTED_USERNAME @{expected} is one of the forbidden accounts")
    if LOCKED_ACCOUNT_ID and c.account_id != LOCKED_ACCOUNT_ID:
        raise WrongAccount(f"COMPOSIO_CONNECTED_ACCOUNT_ID ({c.account_id}) is not the locked account "
                           f"({LOCKED_ACCOUNT_ID}) for @{expected}")
    info = c.tool("INSTAGRAM_GET_USER_INFO", {"ig_user_id": "me", "fields": "id,username"})
    username = str(find_value(info, "username") or "").strip().lstrip("@").lower()
    ig_id = str(find_value(info, "id") or "").strip()
    if username in FORBIDDEN_USERNAMES or ig_id in FORBIDDEN_IG_IDS:
        raise WrongAccount(f"connected account is @{username or '?'} (forbidden); refusing to post")
    if username != expected:
        raise WrongAccount(f"connected account is @{username or '?'}, not @{expected}; refusing to post")
    if not ig_id:
        raise WrongAccount("Instagram returned no account id")
    if EXPECTED_IG_ID and ig_id != EXPECTED_IG_ID:
        raise WrongAccount(f"@{username} has Instagram id {ig_id}, not the locked id {EXPECTED_IG_ID}; refusing to post")
    IG_USER_ID = ig_id
    log(f"Posting account verified: @{username}")


# ---------- modes ----------
def find_account(c, show=False):
    """No account id given: ask every Instagram connection in this Composio project who it is, and
    pick only the one that is EXPECTED_USERNAME with EXPECTED_IG_ID. Never picks anything else."""
    expected = EXPECTED_USERNAME.strip().lstrip("@").lower()
    found = None
    for a in c.instagram_accounts():
        aid, uid = str(a.get("id") or ""), str(a.get("user_id") or "")
        if str(a.get("status") or "").upper() != "ACTIVE":
            if show:
                log(f"  connection {aid}: status {a.get('status')}, skipped")
            continue
        try:
            out = c.request("POST", "/tools/execute/INSTAGRAM_GET_USER_INFO",
                            {"connected_account_id": aid, "user_id": uid,
                             "arguments": {"ig_user_id": "me", "fields": "id,username"}})
            name = str(find_value(out.get("data") or {}, "username") or "").lower()
            igid = str(find_value(out.get("data") or {}, "id") or "")
        except Exception as e:
            name, igid = "?", f"(error: {str(e)[:120]})"
        if show:
            log(f"  connection {aid} -> @{name} {igid}")
        if name == expected and (not EXPECTED_IG_ID or igid == EXPECTED_IG_ID) and found is None:
            found = (aid, uid)
    if found:
        c.account_id, c.user_id = found
        log(f"Using connection {found[0]} for @{expected}")
    return bool(found)


def run_check(c, queue):
    accounts = c.instagram_accounts()
    if not accounts:
        log("No Instagram connected accounts found for this API key. Make sure the key is from the "
            "same Composio project as your Instagram connection.")
    log(f"{len(accounts)} Instagram connection(s) in this Composio project:")
    if not c.account_id:
        find_account(c, show=True)
    if not c.account_id:
        log(f"ACCOUNT CHECK FAILED: no connection in this Composio project is @{EXPECTED_USERNAME}.")
        return 1
    else:
        ids = [a.get("id") for a in accounts]
        if ids and c.account_id not in ids:
            log(f"WARNING: COMPOSIO_CONNECTED_ACCOUNT_ID ({c.account_id}) is not in the list above.")
        try:
            verify_account(c)
        except WrongAccount as e:
            log(f"ACCOUNT CHECK FAILED: {e}")
            return 1
        limit = c.tool("INSTAGRAM_GET_IG_USER_CONTENT_PUBLISHING_LIMIT", {"ig_user_id": IG_USER_ID})
        log("Connection works. Publishing limit: " + json.dumps(limit, ensure_ascii=False)[:300])
    for it in queue["items"]:
        bad = caption_problem(str(it.get("caption") or ""))
        log(f"  {it.get('status', '?'):<13} {it.get('scheduled_ist')}  {it.get('file') or it.get('id')}"
            + (f"  <- caption problem: {bad}" if bad else ""))
    return 0


def run_publish(c, queue, dry):
    save = (lambda: None) if dry else (lambda: save_queue(queue))
    try:
        verify_account(c)                     # never post unless it's the locked account
    except Exception as e:
        log(f"ACCOUNT CHECK FAILED, nothing posted and the queue is untouched: {e}")
        return 1
    if not dry:
        sync_queue(queue)                     # never act on an old copy of the queue
    now = datetime.now(IST)
    posted = errors = 0
    for item in list(queue["items"]):
        if item.get("status") != "pending":
            continue
        if not dry:
            sync_queue(queue)                 # re-check right before posting this one
            item = next((i for i in queue["items"] if i.get("id") == item.get("id")), None)
            if not item or item.get("status") != "pending":
                continue
        try:
            when = parse_when(item["scheduled_ist"])
        except Exception as e:
            log(f"{item.get('id')}: bad scheduled_ist ({e}), skipped")
            continue
        if when > now:
            continue
        if now - when > MAX_LATE:
            item["status"] = "skipped_late"
            save()
            log(f"{item.get('id')}: more than 12h overdue, skipped")
            continue

        log(f"{item.get('id')}: due at {when:%Y-%m-%d %H:%M} IST, publishing...")
        try:
            if publish_item(c, item, save):
                posted += 1
        except Exception as e:
            errors += 1
            item["attempts"] = int(item.get("attempts") or 0) + 1
            item["last_error"] = str(e)[:500]
            if item["attempts"] >= MAX_ATTEMPTS:
                item["status"] = "failed"
            save()
            log(f"  FAILED (attempt {item['attempts']} of {MAX_ATTEMPTS}): {e}")

    nxt = next_pending(queue)
    log(f"Done: {posted} published, {errors} error(s). "
        + (f"Next: {nxt[1].get('id')} at {nxt[0]:%Y-%m-%d %H:%M} IST" if nxt else "Nothing left pending."))
    return 1 if errors else 0


def next_pending(queue):
    """(time, item) of the earliest pending item, or None."""
    best = None
    for it in queue["items"]:
        if it.get("status") != "pending":
            continue
        try:
            when = parse_when(it["scheduled_ist"])
        except Exception:
            continue
        if best is None or when < best[0]:
            best = (when, it)
    return best


def git(*args, quiet=False):
    r = subprocess.run(["git", *args], capture_output=True, text=True, cwd=HERE)
    if r.returncode != 0 and not quiet:
        log(f"  git {' '.join(args)} failed: {(r.stderr or r.stdout).strip()[:300]}")
    return r


BRANCH = os.environ.get("QUEUE_BRANCH") or "main"
FINAL = ("published", "failed", "skipped_late")


def use_git():
    return os.environ.get("GITHUB_ACTIONS") == "true" or os.environ.get("QUEUE_GIT_SYNC") == "1"


def merge_queues(remote, local):
    """The newest queue on GitHub decides which Reels exist (a new batch may have been pushed).
    For each one, keep whichever copy got further: a Reel marked published anywhere stays published,
    so two runs can never both post it."""
    local_by_id = {i.get("id"): i for i in local.get("items", [])}
    merged = dict(remote)
    items = []
    for r in remote.get("items", []):
        l = local_by_id.get(r.get("id"))
        if l is None or r.get("status") in FINAL:
            items.append(r)
        elif l.get("status") in FINAL:
            items.append(l)
        else:                                  # both still pending: GitHub's copy, plus our progress
            x = dict(r)
            for k in ("creation_id", "attempts", "last_error"):
                if l.get(k) not in (None, "") and x.get(k) in (None, ""):
                    x[k] = l[k]
            items.append(x)
    merged["items"] = items
    return merged


def sync_queue(queue):
    """Pull the newest queue.json from GitHub and merge it into ours (in place).
    Fixes the 17 Dec double posts: a run that waited in line started with a 4-hour-old copy."""
    if not use_git():
        return
    if git("fetch", "--quiet", "origin", BRANCH).returncode != 0:
        log("  WARNING: couldn't fetch the newest queue from GitHub; relying on the Instagram duplicate check")
        return
    r = git("show", f"origin/{BRANCH}:queue.json", quiet=True)
    if r.returncode != 0 or not r.stdout.strip():
        return
    try:
        remote = json.loads(r.stdout.lstrip("﻿"))
    except Exception as e:
        log(f"  WARNING: GitHub's queue.json couldn't be read ({e})")
        return
    if isinstance(remote, list):
        remote = {"items": remote}
    merged = merge_queues(remote, queue)
    queue.clear()
    queue.update(merged)
    save_queue(queue)


def commit_queue(queue):
    """Save queue.json back to GitHub right away, merged with the newest copy there, so progress
    survives if the run stops and no other run ever works from an old copy. Retries on a race."""
    if not use_git():
        return
    git("config", "user.name", "github-actions[bot]")
    git("config", "user.email", "41898282+github-actions[bot]@users.noreply.github.com")
    for attempt in range(1, 4):
        sync_queue(queue)
        if git("reset", "--quiet", "--mixed", f"origin/{BRANCH}").returncode != 0:
            return
        if subprocess.run(["git", "diff", "--quiet", "--", "queue.json"], cwd=HERE).returncode == 0:
            return                             # GitHub already has exactly this
        git("add", "queue.json")
        if git("commit", "--quiet", "-m", "Update queue.json status").returncode != 0:
            return
        if git("push", "--quiet", "origin", f"HEAD:{BRANCH}", quiet=True).returncode == 0:
            log("  queue.json saved to GitHub")
            return
        log(f"  push raced with another change (attempt {attempt} of 3), merging again...")
        time.sleep(3)
    log("  WARNING: couldn't save queue.json to GitHub after 3 tries")


def set_output(name, value):
    path = os.environ.get("GITHUB_OUTPUT")
    if path:
        with open(path, "a", encoding="utf-8") as f:
            f.write(f"{name}={value}\n")


def run_watch(c, queue, minutes):
    """Stay awake and publish each Reel at its time, so posting doesn't depend on GitHub's timer.
    Before the time limit, ask the workflow to start a fresh run (relaunch=true) if Reels are left."""
    deadline = datetime.now(IST) + timedelta(minutes=minutes)
    had_errors = False
    while True:
        if run_publish(c, queue, False):
            had_errors = True
        commit_queue(queue)
        nxt = next_pending(queue)
        if not nxt:
            log("All Reels done. Stopping.")
            set_output("relaunch", "false")
            return 1 if had_errors else 0
        when, item = nxt
        now = datetime.now(IST)
        if when <= now:                       # still due = it just failed; retry in 5 minutes
            when = now + timedelta(minutes=5)
        if when > deadline:
            log(f"Next Reel ({item.get('id')}) is at {nxt[0]:%Y-%m-%d %H:%M} IST, after this run's time limit. "
                "Handing over to a fresh run.")
            set_output("relaunch", "true")
            return 1 if had_errors else 0
        log(f"Waiting until {when:%Y-%m-%d %H:%M} IST for {item.get('id')}...")
        while datetime.now(IST) < when:
            time.sleep(min(60, max(1, (when - datetime.now(IST)).total_seconds())))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["post", "check", "dryrun", "commit"], default="post")
    ap.add_argument("--watch", type=int, default=0,
                    help="post mode: stay running up to this many minutes, publishing each Reel at its time")
    opts = ap.parse_args()
    mode = opts.mode
    dry = mode == "dryrun"

    if mode == "commit":                       # used by the workflow's last step: merge-safe save
        q = load_queue()
        commit_queue(q)
        return 0

    if mode == "post" and not any(i.get("status") == "pending" for i in load_queue()["items"]):
        log("Nothing pending in queue.json. Nothing to do.")   # quiet exit, no API calls
        set_output("relaunch", "false")
        return 0

    api_key = os.environ.get("COMPOSIO_API_KEY", "").strip()
    account = os.environ.get("COMPOSIO_CONNECTED_ACCOUNT_ID", "").strip() or LOCKED_ACCOUNT_ID
    if not dry and not api_key:
        log("ERROR: the COMPOSIO_API_KEY secret is not set.")
        return 1

    queue = load_queue()
    log(f"Mode: {mode}. Queue: {len(queue['items'])} item(s), "
        f"{sum(1 for i in queue['items'] if i.get('status') == 'pending')} pending.")
    c = Composio(api_key, account or ("dry_account" if dry else ""), dry=dry)

    if mode == "check":
        return run_check(c, queue)

    if not c.account_id and not dry:
        find_account(c)                        # only ever picks @EXPECTED_USERNAME
    if not c.account_id:
        log("ERROR: the COMPOSIO_CONNECTED_ACCOUNT_ID secret is not set. Run the workflow in 'check' mode to find it.")
        return 1
    if mode == "post" and opts.watch > 0:
        return run_watch(c, queue, opts.watch)
    return run_publish(c, queue, dry)


if __name__ == "__main__":
    sys.exit(main())

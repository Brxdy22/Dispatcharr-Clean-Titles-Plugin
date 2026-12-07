"""Clean Titles: renames VOD movies and series to their official titles.

Each Movie/Series with a TMDB ID is looked up on TMDB (one request per title,
which also returns the IMDb ID) and renamed to the official title in the chosen
language, which is the title IMDb lists for English. Provider decorations such as
"EN - ", "AMZ - " or " (US)" disappear.

Why TMDB and not IMDb directly: IMDb has no public API, and Dispatcharr's
catalogue stores TMDB IDs for nearly every title (and almost no IMDb IDs).

Safe by design:
- Dry run by default.
- Only titles that have a TMDB ID are touched. Dispatcharr's VOD refresh matches
  those rows by TMDB ID, never by name, and never writes the name of an existing
  row back, so a rename survives refreshes and creates no duplicates. Titles
  without a TMDB ID are matched by name+year during refresh, so a title this
  plugin renamed or gave an ID would be made again with a new ID: the refresh is
  told which title each known stream already belongs to (see "stable IDs").
- The provider's original name is kept in custom_properties["imdb_titles"], so
  Revert All puts everything back.
- A rename that would collide with another row (same name, year and language,
  which Dispatcharr forbids) is skipped and counted, never forced.

Runs in a Celery worker (the click only queues it): a full pass over tens of
thousands of titles takes longer than a web request may wait.
"""
import json
import logging
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "plugin.json"), encoding="utf-8") as _f:
    _MANIFEST = json.load(_f)

LOGGER_NAME = "apps.plugins.clean_titles"  # under "apps" so it follows Dispatcharr's LOG_LEVEL
# Keeps its old name: renamed titles already store their originals under this key,
# so changing it would break Revert All Renames.
MARK = "imdb_titles"                      # custom_properties key holding the original name
TMDB = "https://api.themoviedb.org/3"


def _aware(epoch):
    from datetime import datetime, timezone

    return datetime.fromtimestamp(epoch, tz=timezone.utc)


def _release_db_connections():
    """Return this thread's DB connection to Dispatcharr's pool (see vod_probe for why).

    Never inside a transaction: Dispatcharr calls plugin code from within its own
    atomic blocks (e.g. while saving enable/disable), and closing the connection
    there aborts its save with "Cannot open a new connection in an atomic block"."""
    from django.db import connection, connections

    if connection.in_atomic_block:
        return
    connections.close_all()


class _RateLimiter:
    def __init__(self, per_second):
        self.interval = 1.0 / max(1.0, float(per_second))
        self.lock = threading.Lock()
        self.next_at = 0.0

    def wait(self):
        with self.lock:
            now = time.monotonic()
            delay = self.next_at - now
            self.next_at = max(now, self.next_at) + self.interval
        if delay > 0:
            time.sleep(delay)


class _State:
    """Status, stop flag and recheck flag, in a folder next to the plugin's
    (an update replaces the plugin folder; this survives it)."""

    STALE_SECONDS = 900
    # The run lock: held for a whole run (Run All, an after-scan chain, a button's run), not
    # only while one step writes "running", so nothing else starts between its steps.
    held = False
    chain = None  # label of the step a chained run is on ("Run All step 3/8: ..."), else None

    def __init__(self):
        plugin_dir = os.path.dirname(os.path.abspath(__file__))
        self.dir = os.path.join(os.path.dirname(plugin_dir), "imdb_titles_data")
        os.makedirs(self.dir, exist_ok=True)
        self.status_path = os.path.join(self.dir, "status.json")
        self.stop_path = os.path.join(self.dir, "stop")
        self.recheck_path = os.path.join(self.dir, "recheck")

    def read(self):
        try:
            with open(self.status_path, encoding="utf-8") as f:
                return json.load(f)
        except (OSError, ValueError):
            return {}

    @property
    def lock_path(self):
        return os.path.join(self.dir, "run.lock")

    def write(self, status):
        status["updated"] = time.time()
        out = status
        if self.chain:  # a step of a chain ended: the chain still runs
            out = dict(status, running=True, chain=self.chain)
        tmp = self.status_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(out, f)
        os.replace(tmp, self.status_path)
        if self.held:
            self.beat()

    def beat(self):
        try:
            os.utime(self.lock_path)
        except OSError:
            pass

    def locked(self):
        """True while some run holds a fresh lock (any worker process)."""
        try:
            return time.time() - os.path.getmtime(self.lock_path) < self.STALE_SECONDS
        except OSError:
            return False

    def lock(self, owner):
        """Takes the run lock; False if another run holds it. A lock not touched for
        STALE_SECONDS (its worker died) is taken over."""
        for _ in range(2):
            try:
                fd = os.open(self.lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
            except FileExistsError:
                if self.locked():
                    return False
                try:
                    os.remove(self.lock_path)  # stale
                except OSError:
                    pass
                continue
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump({"owner": owner, "pid": os.getpid(), "at": time.time()}, f)
            self.held = True
            return True
        return False

    def unlock(self):
        if self.held:
            self.held = False
            try:
                os.remove(self.lock_path)
            except OSError:
                pass

    def busy(self):
        s = self.read()
        return self.locked() or (bool(s.get("running")) and time.time() - s.get("updated", 0) < self.STALE_SECONDS)

    def flag(self, path, on):
        if on:
            open(path, "w").close()
        elif os.path.exists(path):
            os.remove(path)

    def has(self, path):
        return os.path.exists(path)


class _Stopped(Exception):
    """Stop was pressed: the chain ends after the step in progress."""


def _service_list(value):
    """Service names from a multi-select list, or comma-separated text from before it."""
    items = value.split(",") if isinstance(value, str) else value or []
    return [x.strip() for x in items if x.strip()]


class Plugin:
    name = _MANIFEST["name"]
    version = _MANIFEST["version"]
    description = _MANIFEST["description"]
    author = _MANIFEST["author"]

    @property
    def fields(self):
        """Manifest fields with their lists filled, read when the plugin loads."""
        fields = json.loads(json.dumps(_MANIFEST["fields"]))
        try:
            settings = self._saved_settings()
        except Exception:
            settings = {}
        services = self._region_services(settings)
        for field in fields:
            saved = settings.get(field["id"])
            if field["id"] in ("language", "platform_region") and saved:
                if str(saved).strip() not in {o["value"] for o in field["options"]}:
                    field["options"].append({"value": str(saved).strip(), "label": str(saved).strip()})
            elif field["id"] == "platform_order":
                # Saved services stay offered: Dispatcharr refuses to save a multi-select
                # holding a value it doesn't offer.
                names = dict.fromkeys([*services, *field["default"], *_service_list(saved)])
                field["options"] = [{"value": n, "label": n} for n in names]
        return fields

    @staticmethod
    def _saved_settings():
        """Saved settings, moving a service order saved as text to a list: the settings
        page crashes on text in a multi-select."""
        from apps.plugins.models import PluginConfig

        config = PluginConfig.objects.filter(key="clean_titles").first()
        settings = (config.settings if config else None) or {}
        if isinstance(settings.get("platform_order"), str):
            settings["platform_order"] = _service_list(settings["platform_order"])
            config.save(update_fields=["settings"])
        return settings

    _BACKGROUND = {"rename_run": "Rename Run", "revert_all": "Revert All Renames", "tag_duplicates": "Tag Duplicates",
                   "unify_series": "Unify Series", "revert_unify": "Revert Unify", "fix_images": "Fix Images",
                   "group_categories": "Streaming Categories", "revert_groups": "Revert Streaming Categories",
                   "language_preview": "Language Preview", "language_remove": "Language Filter",
                   "find_ids": "Find TMDB IDs", "find_ids_sample": "Find TMDB IDs (sample)",
                   "run_all": "Run All", "run_all_preview": "Preview All"}

    def __init__(self):
        self.state = _State()

    # --- dispatch -------------------------------------------------------------

    BUSY = "A run is already in progress. See Status, or Stop Run."

    def run(self, action_id, params, context):
        settings = context.get("settings", {}) or {}
        try:
            if action_id in self._BACKGROUND:
                # These actions are declared "async" in plugin.json, so Dispatcharr
                # already runs them in its own plugin worker task (button clicks and
                # the m3u_refresh event alike): run the work directly here.
                from_event = bool((params or {}).get("event"))
                if action_id == "rename_run" and from_event:
                    return self._on_m3u_refresh(settings, params)
                if self.state.busy() or not self.state.lock(action_id):
                    return {"status": "error", "message": self.BUSY}
                result = None
                try:
                    result = self._background(action_id, settings)
                finally:
                    # Refreshes that arrived meanwhile are handled now, not at the next refresh.
                    # A preview changes nothing, so it leaves them for the next real run.
                    extra = self._drain_pending(settings, release=True,
                                                run=action_id != "run_all_preview" and not (result or {}).get("stopped"))
                if extra:
                    result = dict(result, message=f"{result.get('message', '')}\n{extra}".strip())
                return result
            if action_id == "status":
                return {"status": "ok", "message": self._describe(self.state.read())}
            if action_id == "stop_run":
                if not self.state.busy():
                    return {"status": "ok", "message": "No run in progress."}
                self.state.flag(self.state.stop_path, True)
                return {"status": "ok", "message": "Stopping after the title in progress."}
            if action_id == "recheck_all":
                self.state.flag(self.state.recheck_path, True)
                return {"status": "ok", "message": "The next Rename Run will look up already-renamed titles again too."}
            return {"status": "error", "message": f"Unknown action '{action_id}'"}
        finally:
            _release_db_connections()

    def _background(self, action_id, settings):
        """One background action, run while this run holds the run lock."""
        has_key = bool((settings.get("tmdb_api_key") or "").strip())
        if action_id in ("run_all", "run_all_preview"):
            return self._run_all(settings, preview=action_id == "run_all_preview")
        if action_id == "fix_images":
            return self._fix_images(settings)
        if action_id == "group_categories":
            return self._group_categories(settings)
        if action_id == "revert_groups":
            return self._revert_groups()
        if action_id == "language_preview":
            return self._language_filter(settings)
        if action_id == "language_remove":
            if not settings.get("language_filter"):
                return {"status": "error", "message": "Turn on Remove titles in other languages first, and save."}
            return self._language_filter(settings, remove=True)
        if action_id in ("find_ids", "find_ids_sample"):
            if not has_key:
                return {"status": "error", "message": "Set your TMDB API key in the settings first."}
            return self._find_ids(settings, sample=action_id == "find_ids_sample")
        if action_id == "rename_run" and not has_key:
            return {"status": "error", "message": "Set your TMDB API key in the settings first."}
        if action_id == "rename_run":
            tidied = self._tidy_no_id(settings) if settings.get("tidy_no_id") else ""
            result = self._rename_run(settings)
            return dict(result, message=f"{tidied}\n{result['message']}".strip())
        if action_id == "tag_duplicates":
            dry = bool(settings.get("dry_run", True))
            summary = self._describe_tags(self._tag_duplicates(dry), dry)
            self._notify(summary, False, title="Clean Titles: duplicates tagged" if not dry else "Clean Titles: duplicate tags (dry run)")
            return {"status": "ok", "message": summary}
        if action_id == "unify_series":
            return self._unify_series(settings)
        if action_id == "revert_unify":
            return self._revert_unify()
        return self._revert_all()

    def _clear_stop(self):
        """Clears the stop flag at a step's start or end, except inside a chain: there a Stop
        pressed between steps must reach the chain, which clears it when it ends."""
        if not self.state.chain:
            self.state.flag(self.state.stop_path, False)

    def stop(self, context=None):
        """Dispatcharr's lifecycle hook, called when the plugin is disabled (inside
        Dispatcharr's own transaction). Only asks a running job to stop: no DB access."""
        if self.state.busy():
            self.state.flag(self.state.stop_path, True)

    # --- TMDB -----------------------------------------------------------------

    @staticmethod
    def _lookup(session, key, kind, tmdb_id, language, limiter):
        """Returns (title, year, imdb_id) or None when TMDB has no such title."""
        url = f"{TMDB}/{'movie' if kind == 'movie' else 'tv'}/{tmdb_id}"
        params = {"language": language, "append_to_response": "external_ids"}
        headers = {"Accept": "application/json"}
        if key.startswith("eyJ"):  # v4 read access token
            headers["Authorization"] = f"Bearer {key}"
        else:                      # v3 API key
            params["api_key"] = key
        for attempt in range(4):
            limiter.wait()
            r = session.get(url, params=params, headers=headers, timeout=15)
            if r.status_code == 429:
                time.sleep(float(r.headers.get("Retry-After", 2)) + attempt)
                continue
            if r.status_code == 404:
                return None
            if r.status_code == 401:
                raise PermissionError("TMDB rejected the API key (401).")
            r.raise_for_status()
            d = r.json()
            title = (d.get("title") or d.get("name") or "").strip()
            date = d.get("release_date") or d.get("first_air_date") or ""
            year = int(date[:4]) if date[:4].isdigit() else None
            imdb = d.get("imdb_id") or (d.get("external_ids") or {}).get("imdb_id")
            return title, year, imdb
        raise RuntimeError("TMDB kept rate-limiting (429).")

    # Only these prefixes: a dead ID on "Artist - Concert Name" must not cut the name down.
    _PROVIDER_PREFIX = __import__("re").compile(r"^\s*(?:4K-)?(?:EN|NF|AMZ|D\+|CR|DSC\+|MAX|A\+|OSN\+|TOP)\s+-\s+(\S.*)$",
                                                __import__("re").I)
    _NAME_TAIL = __import__("re").compile(r"\s*\((?:(\d{4})|[A-Z]{2})\)\s*$")

    @classmethod
    def _strip_provider_tags(cls, name):
        """(title, year in the name) without a known provider prefix and trailing tags like
        "(2022)" or "(US)", or None if the name has no such prefix."""
        m = cls._PROVIDER_PREFIX.match(name or "")
        if not m:
            return None
        title, year = " ".join(m.group(1).split()), None
        while True:
            tail = cls._NAME_TAIL.search(title)
            if not tail:
                break
            year = year or (int(tail.group(1)) if tail.group(1) else None)
            title = title[:tail.start()].rstrip()
        return (title, year) if title else None

    def _name_without_prefix(self, model, pk):
        """(title, year, imdb id) for a title whose TMDB ID is dead, or None. Only titles with an
        ID get here: scans match those by ID and keep their name, while a title with no ID is
        matched by its exact name, so renaming it would make the next scan add it again."""
        row = model.objects.only("id", "name", "year").get(pk=pk)
        cleaned = self._strip_provider_tags(row.name)
        return (cleaned[0], cleaned[1] or row.year, None) if cleaned else None

    @staticmethod
    def _format(title, year, fmt):
        return f"{title} ({year})" if fmt == "title_year" and year else title

    # --- titles with no ID ----------------------------------------------------------
    # A VOD scan matches these by exact name and year, so a clean name doesn't last: the next
    # scan adds the provider's name again and moves the stream to it, and Dispatcharr deletes
    # the row left empty. This runs after every scan, before the sorting, and undoes that.

    @staticmethod
    def _same_title_key(name):
        """A name reduced for comparing, so "Movie: Title 4k" meets "Movie Title"."""
        import re
        import unicodedata

        name = re.sub(r"\s*\[[^\]]*\]\s*$", "", name or "")  # a duplicate tag: "Title [NF]"
        name = re.sub(r"\((?:\d{4}|[A-Z]{2}|Movie Version)\)", " ", name, flags=re.I)
        name = re.sub(r"\b(?:4k|uhd)\b", " ", name, flags=re.I)
        name = "".join(c for c in unicodedata.normalize("NFKD", name) if not unicodedata.combining(c))
        return re.sub(r"[^a-z0-9]", "", name.casefold())

    @staticmethod
    def _same_length(a, b):
        """False only if both are movies with known runtimes over 10 minutes apart."""
        one, two = getattr(a, "duration_secs", None), getattr(b, "duration_secs", None)
        return not one or not two or abs(one - two) <= 600

    @staticmethod
    def _title_year(row):
        """A title's year, else the one in the provider's release date."""
        cp = row.custom_properties if isinstance(row.custom_properties, dict) else {}
        date = str(cp.get("releaseDate") or cp.get("release_date") or cp.get("releasedate") or "")
        return row.year or (int(date[:4]) if date[:4].isdigit() else None)

    @staticmethod
    def _tmdb_search(session, key, kind, title, year, language, limiter):
        """TMDB's search results for a title in that year."""
        params = {"query": title, "language": language, "include_adult": "false",
                  "primary_release_year" if kind == "movie" else "first_air_date_year": year}
        headers = {"Accept": "application/json"}
        if key.startswith("eyJ"):
            headers["Authorization"] = f"Bearer {key}"
        else:
            params["api_key"] = key
        for attempt in range(4):
            limiter.wait()
            r = session.get(f"{TMDB}/search/{'movie' if kind == 'movie' else 'tv'}", params=params, headers=headers, timeout=15)
            if r.status_code == 429:
                time.sleep(float(r.headers.get("Retry-After", 2)) + attempt)
                continue
            if r.status_code == 401:
                raise PermissionError("TMDB rejected the API key (401).")
            r.raise_for_status()
            return r.json().get("results") or []
        raise RuntimeError("TMDB kept rate-limiting (429).")

    @classmethod
    def _exact_hits(cls, results, title):
        """The results whose title or original title is this title."""
        want = cls._same_title_key(title)
        return [x for x in results if want and want in (cls._same_title_key(x.get("title") or x.get("name")),
                                                        cls._same_title_key(x.get("original_title") or x.get("original_name")))]

    @classmethod
    def _find_title(cls, session, key, ctype, title, year, language, limiter):
        """[TMDB id or None, official title] for one exact match in that year, else None. A match
        of the other type (a movie TMDB lists as a series) gives the name but no ID, because the
        ID would mean a different title to Dispatcharr."""
        query = cls._SEARCH_TAIL.sub("", title).strip()
        own, other = ("movie", "series") if ctype == "movie" else ("series", "movie")
        hits = cls._exact_hits(cls._tmdb_search(session, key, own, query, year, language, limiter), query)
        if len(hits) == 1:
            return [str(hits[0]["id"]), hits[0].get("title") or hits[0].get("name")]
        if hits:
            return None
        hits = cls._exact_hits(cls._tmdb_search(session, key, other, query, year, language, limiter), query)
        return [None, hits[0].get("title") or hits[0].get("name")] if len(hits) == 1 else None

    def _search_titles(self, wanted, settings, log):
        """{(type, title, year): match or None} for these titles, from the cache or TMDB. A failed
        search is left out, so the title is only renamed this time."""
        import requests

        key = (settings.get("tmdb_api_key") or "").strip()
        language = (settings.get("language") or "en-US").strip()
        path = os.path.join(self.state.dir, self.SEARCH_CACHE)
        try:
            with open(path, encoding="utf-8") as f:
                cache = json.load(f)
        except (OSError, ValueError):
            cache = {}
        ck = lambda w: f"{w[0]}:{self._same_title_key(w[1])}:{w[2]}"  # noqa: E731
        now = time.time()
        todo = sorted(w for w in wanted if now - (cache.get(ck(w)) or [None, 0])[1] > self.PLATFORM_TTL)
        if todo and key:
            limiter = _RateLimiter(settings.get("requests_per_second") or 20)
            session = requests.Session()
            log.info("Searching TMDB for %d titles with no ID", len(todo))
            try:
                with ThreadPoolExecutor(max_workers=8) as pool:
                    futures = {pool.submit(self._find_title, session, key, w[0], w[1], w[2], language, limiter): w for w in todo}
                    for fut in as_completed(futures):
                        try:
                            cache[ck(futures[fut])] = [fut.result(), time.time()]
                        except Exception as exc:  # noqa: BLE001 - searched again next time
                            log.warning("Title search failed: %s", str(exc).replace(key, "***"))
            finally:
                with open(path + ".tmp", "w", encoding="utf-8") as f:
                    json.dump(cache, f)
                os.replace(path + ".tmp", path)
        return {w: cache[ck(w)][0] for w in wanted if ck(w) in cache}

    def _tidy_no_id(self, settings):
        """Titles with no TMDB or IMDb ID and a known provider prefix: joined to the one title of
        the same name and year that has an ID (a movie with no year: the one with the same name),
        or to one already clean, else renamed. Then a joined title's poster is cleared from other
        titles with no ID: the provider gives neighbouring titles one poster."""
        from apps.vod import models as vm

        log = logging.getLogger(LOGGER_NAME)
        dry = bool(settings.get("dry_run", True))
        scope = settings.get("scope") or "both"
        done = {"merged": 0, "found": 0, "renamed": 0, "failed": 0, "ambiguous": 0, "posters": 0}
        try:
            for ctype, model, rel, fk in (("movie", vm.Movie, vm.M3UMovieRelation, "movie"),
                                          ("series", vm.Series, vm.M3USeriesRelation, "series")):
                if scope not in ("both", "movies" if ctype == "movie" else "series"):
                    continue
                gone = {}  # joined to another title: id -> (poster, title key)
                try:
                    self._tidy_rows(ctype, model, rel, fk, settings, dry, done, gone, log)
                finally:
                    done["posters"] += self._clear_shared_posters(model, gone, dry)
        finally:
            _release_db_connections()
        verb = "would be" if dry else ""
        return (f"Titles with no ID: {done['merged']} {verb} joined to a matching title, {done['found']} {verb} matched on"
                f" TMDB, {done['renamed']} {verb} only cleaned"
                f"{', ' + str(done['ambiguous']) + ' with no year left (several titles of that name)' if done['ambiguous'] else ''}"
                f"{', ' + str(done['posters']) + ' shared posters ' + verb + ' cleared' if done['posters'] else ''}"
                f"{', ' + str(done['failed']) + ' failed' if done['failed'] else ''}.").replace("  ", " ")

    def _tidy_rows(self, ctype, model, rel, fk, settings, dry, done, gone, log):
        """Joins or cleans one type's titles with no ID, counting into done. Those joined go in gone,
        with their poster if the title they joined has an ID (so the poster is known to be theirs)."""
        from django.db import IntegrityError, transaction
        from django.db.models import Q
        from apps.vod.tasks import _absorb_language_row

        def joined(row, title, keep):  # read before the join, which clears row.pk
            owned = keep.tmdb_id or keep.imdb_id
            return {row.pk: (row.logo_id if owned else None, self._same_title_key(title))}

        fmt = settings.get("name_format") or "title"
        language = (settings.get("language") or "en-US").strip()
        loose = []
        for r in model.objects.filter(tmdb_id__isnull=True, imdb_id__isnull=True):
            cleaned = self._strip_provider_tags(r.name)
            mark = (r.custom_properties or {}).get(MARK) if isinstance(r.custom_properties, dict) else None
            if cleaned or (mark and mark.get("applied_name") == r.name):  # the second: tidied earlier
                title, year = cleaned or (r.name, None)
                loose.append((r, title, year or self._title_year(r)))
        if not loose:
            return
        found = self._search_titles({(ctype, t, y) for _r, t, y in loose if y}, settings, log)
        linked, named = {}, {}
        for pk, name, year, lang in (model.objects.filter(Q(tmdb_id__isnull=False) | Q(imdb_id__isnull=False))
                                     .values_list("id", "name", "year", "language")):
            linked.setdefault((self._same_title_key(name), year, lang or ""), []).append(pk)
            named.setdefault(((name or "").strip().casefold(), lang or ""), []).append(pk)
        try:  # also its other names ("Code Name: Show" for "Show")
            for pk, _tmdb_id, name, year, lang in self._stored_names(ctype):
                pks = linked.setdefault((self._same_title_key(name), year, lang), [])
                if pk not in pks:
                    pks.append(pk)
        except Exception as exc:  # noqa: BLE001 - joins by current names only
            log.warning("Known names not read: %s", self._safe_error(exc))
        for row, title, year in loose:
            if year:
                matches = linked.get((self._same_title_key(title), year, row.language or ""), [])
            elif ctype == "movie":  # no year: the one movie with an ID and exactly this name
                matches = named.get((title.strip().casefold(), row.language or ""), [])
                done["ambiguous"] += len(matches) > 1
            else:
                matches = []
            keep = model.objects.filter(pk=matches[0]).first() if len(matches) == 1 else None
            if keep and not self._same_length(keep, row):
                keep = None  # a different film with the same name and year
            tmdb_id, official = found.get((ctype, title, year)) or (None, None)
            if not keep and tmdb_id:
                keep = model.objects.filter(tmdb_id=tmdb_id, language=row.language or "").first()
                if keep and not self._same_length(keep, row):
                    keep, tmdb_id = None, None
            new_name = self._format(official or title, year, fmt)[:255]
            keep = keep or (None if tmdb_id else model.objects.filter(
                name=new_name, year=row.year, language=row.language, tmdb_id__isnull=True,
                imdb_id__isnull=True).exclude(pk=row.pk).first())
            if dry:
                done["merged" if keep else "found" if official else "renamed"] += 1
                if keep:
                    gone.update(joined(row, title, keep))
                continue
            try:
                with transaction.atomic():
                    if keep:
                        entry = joined(row, title, keep)
                        _absorb_language_row(keep, row, rel, fk, refetch_episodes=ctype == "series")
                        done["merged"] += 1
                        gone.update(entry)
                    else:
                        cp = dict(row.custom_properties) if isinstance(row.custom_properties, dict) else {}
                        mark = cp.get(MARK) or {}
                        cp[MARK] = dict(mark, original_name=mark.get("original_name") or row.name,
                                        applied_name=new_name, base_name=new_name, tag=None, imdb_id=None,
                                        format=fmt, language=language, at=int(time.time()))
                        change = {"tmdb_id": tmdb_id, "year": year} if tmdb_id else {}
                        model.objects.filter(pk=row.pk).update(name=new_name, custom_properties=cp, **change)
                        done["found" if official else "renamed"] += 1
            except (IntegrityError, ValueError) as exc:
                done["failed"] += 1
                if done["failed"] <= 3:
                    log.warning("Could not tidy %s %s: %s", ctype, row.pk, exc)

    def _clear_shared_posters(self, model, gone, dry):
        """Clears the poster of titles with no ID that share it with a differently named title
        joined to a title with an ID just now: the provider gives neighbouring titles one poster, and
        the join shows whose it is. Each scan adds the joined title and its poster again, so this
        runs after every scan. Posters shared only by titles still without an ID (a collection's
        or a show's art) stay, as do the image itself and titles with an ID."""
        owners = {}
        for logo_id, key in gone.values():
            if logo_id:
                owners.setdefault(logo_id, set()).add(key)
        if not owners:
            return 0
        shared = []
        for pk, name, logo_id in (model.objects.filter(tmdb_id__isnull=True, imdb_id__isnull=True,
                                                       logo_id__in=list(owners))
                                  .exclude(pk__in=list(gone)).values_list("id", "name", "logo_id")):
            cleaned = self._strip_provider_tags(name)
            if self._same_title_key(cleaned[0] if cleaned else name) not in owners[logo_id]:
                shared.append(pk)
        if shared and not dry:
            model.objects.filter(pk__in=shared).update(logo=None)
        return len(shared)

    # --- finding IDs for titles with no ID ----------------------------------------------
    # Some providers send no TMDB ID at all ("EN| Title", "Title [MULTI-SUB]"). These titles are
    # searched on TMDB by their cleaned name and, on exactly one match, get that ID saved (the name
    # stays: the Rename Run renames them like any other title). One match only: none or several
    # means skip, and a name with no year must also match exactly. Results, misses too, are cached
    # in imdb_titles_data, so a run that stops picks up where it was and a rescan costs no lookups.
    # A scan of a provider that sends no IDs adds these titles back without the ID (it matches them
    # by name only among titles with no ID), so the IDs only last if this also runs after each scan.

    ID_CACHE = "id_search.json"
    ID_SAMPLE_REPORT = "id_sample.txt"
    ID_CHUNK = 200          # titles per step: one DB transaction, one status update
    ID_SAMPLE = 200
    _BAR_PREFIX = re.compile(r"^\s*(?:4K-)?[A-Za-z0-9+]{1,8}\s*\|\s*(\S.*)$")  # "EN| Title", "NF|Title"
    _BRACKETS = re.compile(r"\[[^\]]*\]")                                     # "[MULTI-SUB]", "[4K]"
    _SEARCH_YEAR = re.compile(r"(?:\s+-\s*((?:19|20)\d{2})|\s*\(((?:19|20)\d{2})\)|\s*\([A-Z]{2}\))\s*$")

    @classmethod
    def _search_name(cls, name):
        """(title, year in the name) cleaned for a TMDB search, or None. Only for searching:
        a title with no ID is never renamed from this."""
        text = name or ""
        m = cls._BAR_PREFIX.match(text) or cls._PROVIDER_PREFIX.match(text)
        if m:
            text = m.group(1)
        text = " ".join(cls._BRACKETS.sub(" ", text).split())
        year = None
        while True:
            tail = cls._SEARCH_YEAR.search(text)
            if not tail:
                break
            found = tail.group(1) or tail.group(2)
            year = year or (int(found) if found else None)
            text = text[:tail.start()].rstrip(" -")
        return (text, year) if cls._same_title_key(text) else None

    @staticmethod
    def _safe_error(exc):
        """An error's type and HTTP status only: request errors carry the URL, with the API key."""
        code = getattr(getattr(exc, "response", None), "status_code", None)
        return type(exc).__name__ + (f" (HTTP {code})" if code else "")

    @staticmethod
    def _tmdb_search_page(session, key, kind, title, year, language, limiter, page=1):
        """(results, total pages) of one TMDB search page; no year means any year."""
        params = {"query": title, "language": language, "include_adult": "false", "page": page}
        if year:
            params["primary_release_year" if kind == "movie" else "first_air_date_year"] = year
        headers = {"Accept": "application/json"}
        if key.startswith("eyJ"):
            headers["Authorization"] = f"Bearer {key}"
        else:
            params["api_key"] = key
        for attempt in range(4):
            limiter.wait()
            r = session.get(f"{TMDB}/search/{'movie' if kind == 'movie' else 'tv'}", params=params, headers=headers, timeout=15)
            if r.status_code == 429:
                time.sleep(float(r.headers.get("Retry-After", 2)) + attempt)
                continue
            if r.status_code == 401:
                raise PermissionError("TMDB rejected the API key (401).")
            r.raise_for_status()
            d = r.json()
            return d.get("results") or [], int(d.get("total_pages") or 1)
        raise RuntimeError("TMDB kept rate-limiting (429).")

    @classmethod
    def _find_id(cls, session, key, ctype, title, year, language, limiter):
        """[TMDB id, TMDB title, year, poster path] when exactly one title of this type has this
        exact name (in this year, when known), else None. With no year a second page is read
        before trusting a single match, so a same-named title further down isn't missed."""
        results, pages = cls._tmdb_search_page(session, key, ctype, title, year, language, limiter)
        hits = cls._exact_hits(results, title)
        if len(hits) == 1 and not year and pages > 1:
            more, _ = cls._tmdb_search_page(session, key, ctype, title, year, language, limiter, page=2)
            seen = {x.get("id") for x in results}
            hits = cls._exact_hits(results + [x for x in more if x.get("id") not in seen], title)
        if len(hits) != 1 or not hits[0].get("id"):
            return None
        hit = hits[0]
        date = hit.get("release_date") or hit.get("first_air_date") or ""
        return [str(hit["id"]), hit.get("title") or hit.get("name") or "",
                int(date[:4]) if date[:4].isdigit() else None, hit.get("poster_path")]

    _KINDS = {"movie": ("Movie", "M3UMovieRelation", "movie"), "series": ("Series", "M3USeriesRelation", "series")}

    def _stored_names(self, ctype):
        """(pk, tmdb id, title, year, language) for each name a title with an ID is known by: its
        original and clean names kept under MARK and each provider's name for it, cleaned like a
        search name. A provider may name a title the way TMDB once did ("Code Name: Show"),
        so a title with no ID of that name and year is that title. Only names other than the title's
        own name: TMDB, or the plugin's join by name, already covers that one, and a same-named
        title of that year may be a different film. Names with no year are left out."""
        from django.db.models import Q
        from django.db.models.fields.json import KT
        from apps.vod import models as vm

        model_name, rel_name, fk = self._KINDS[ctype]
        model, rel = getattr(vm, model_name), getattr(vm, rel_name)
        has_id = Q(tmdb_id__isnull=False) & ~Q(tmdb_id="") | Q(imdb_id__isnull=False) & ~Q(imdb_id="")
        rows = {}
        for pk, own, tmdb_id, year, lang, cp in model.objects.filter(has_id).values_list(
                "id", "name", "tmdb_id", "year", "language", "custom_properties").iterator(chunk_size=5000):
            rows[pk] = (tmdb_id or None, year, lang or "", self._same_title_key((self._search_name(own) or (own,))[0]))
            mark = cp.get(MARK) if isinstance(cp, dict) else None
            if isinstance(mark, dict):
                for name in {mark.get("original_name"), mark.get("base_name")} - {None, ""}:
                    yield from self._stored_name(pk, rows[pk], name)
        prefix = f"{fk}__"
        has_id = Q(**{prefix + "tmdb_id__isnull": False}) & ~Q(**{prefix + "tmdb_id": ""}) | \
            Q(**{prefix + "imdb_id__isnull": False}) & ~Q(**{prefix + "imdb_id": ""})
        for pk, name in (rel.objects.filter(has_id).annotate(provider_name=KT("custom_properties__basic_data__name"))
                         .values_list(f"{fk}_id", "provider_name").iterator(chunk_size=5000)):
            if pk in rows and name:
                yield from self._stored_name(pk, rows[pk], name)

    def _stored_name(self, pk, row, name):
        cleaned = self._search_name(name)
        year = cleaned and (cleaned[1] or row[1])
        if year and self._same_title_key(cleaned[0]) != row[3]:
            yield pk, row[0], cleaned[0], year, row[2]

    def _known_ids(self, scope):
        """{search key: [TMDB id, title, year, None]} for names that belong to exactly one TMDB ID
        already in the catalogue (see _stored_names). Checked before TMDB is searched, so a title
        TMDB has renamed since still finds its ID. Empty if the catalogue can't be read."""
        ids = {}
        try:
            for ctype in ("movie", "series"):
                if scope not in ("both", "movies" if ctype == "movie" else "series"):
                    continue
                for _pk, tmdb_id, title, year, _lang in self._stored_names(ctype):
                    if tmdb_id:
                        ids.setdefault(self._id_key(ctype, title, year), {})[str(tmdb_id)] = (title, year)
        except Exception as exc:  # noqa: BLE001 - TMDB is searched as before
            logging.getLogger(LOGGER_NAME).warning("Known names not read: %s", self._safe_error(exc))
            return {}
        finally:
            _release_db_connections()
        return {k: [tid, *v[tid], None] for k, v in ids.items() if len(v) == 1 for tid in v}

    def _id_cache(self, cache=None):
        """Reads the search cache, or with cache writes it: {key: [match or None, time]}."""
        path = os.path.join(self.state.dir, self.ID_CACHE)
        if cache is None:
            try:
                with open(path, encoding="utf-8") as f:
                    return json.load(f)
            except (OSError, ValueError):
                return {}
        with open(path + ".tmp", "w", encoding="utf-8") as f:
            json.dump(cache, f, separators=(",", ":"))
        os.replace(path + ".tmp", path)
        return cache

    def _id_key(self, ctype, title, year):
        return f"{ctype}:{self._same_title_key(title)}:{year or ''}"

    def _id_fresh(self, entry, now):
        """A cached match is kept; a miss is searched again after about a month."""
        return bool(entry) and (entry[0] is not None or now - entry[1] < self.PLATFORM_TTL)

    def _id_candidates(self, scope, account=None, sample=0):
        """[(type, pk, search title, year, language, poster url, name)] for titles with no TMDB or
        IMDb ID (of one account, when given). sample: that many at random, half movies, half series."""
        from django.db.models import Q
        from apps.vod import models as vm

        out = []
        for ctype, model, rel, fk in (("movie", vm.Movie, vm.M3UMovieRelation, "movie"),
                                      ("series", vm.Series, vm.M3USeriesRelation, "series")):
            if scope not in ("both", "movies" if ctype == "movie" else "series"):
                continue
            qs = model.objects.filter(Q(tmdb_id__isnull=True) | Q(tmdb_id=""), Q(imdb_id__isnull=True) | Q(imdb_id=""))
            if account is not None:
                qs = qs.filter(id__in=rel.objects.filter(m3u_account_id=account.id).values(f"{fk}_id"))
            if sample:
                qs = qs.order_by("?")[:sample // 2 if scope == "both" else sample]
            for pk, name, year, lang, cp, logo in qs.values_list("id", "name", "year", "language", "custom_properties",
                                                                  "logo__url").iterator(chunk_size=2000):
                cleaned = self._search_name(name)
                if not cleaned:
                    continue
                if not year:
                    date = str((cp or {}).get("releaseDate") or (cp or {}).get("release_date") or "") if isinstance(cp, dict) else ""
                    year = int(date[:4]) if date[:4].isdigit() else None
                out.append((ctype, pk, cleaned[0], cleaned[1] or year, lang or "", logo or "", name))
        return out

    def _save_found_id(self, ctype, pk, tmdb_id, st):
        """Saves a found ID on one title with no ID, or joins it to the title that already has that
        ID (Dispatcharr allows one title per ID and language). Its name is left as it is."""
        from apps.vod import models as vm
        from apps.vod.tasks import _absorb_language_row

        model, rel, fk = ((vm.Movie, vm.M3UMovieRelation, "movie") if ctype == "movie"
                          else (vm.Series, vm.M3USeriesRelation, "series"))
        row = model.objects.filter(pk=pk).first()
        if row is None or row.tmdb_id or row.imdb_id:
            return  # changed since the run started
        lang = row.language or ""
        keep = model.objects.filter(tmdb_id=tmdb_id, language=lang).exclude(pk=pk).first()
        if keep is not None:
            if not self._same_length(keep, row):
                st["skipped"] += 1  # runtimes far apart: a different film of the same name
                return
            _absorb_language_row(keep, row, rel, fk, refetch_episodes=ctype == "series")
            st["joined"] += 1
            return
        cp = dict(row.custom_properties) if isinstance(row.custom_properties, dict) else {}
        mark = cp.get(MARK) or {}
        cp[MARK] = dict(mark, original_name=mark.get("original_name") or row.name, found_id=str(tmdb_id),
                        found_at=int(time.time()))
        model.objects.filter(pk=pk).update(tmdb_id=str(tmdb_id), custom_properties=cp)
        st["saved"] += 1

    def _find_ids(self, settings, account=None, sample=False, notify=True, chained=False):
        """Searches TMDB for titles with no ID and saves the ID on exactly one match. sample: a
        dry look at ID_SAMPLE random titles that writes nothing (not even the cache) and lists
        every match for review in id_sample.txt. Honors Dry run otherwise. chained: step 1 of a
        Rename Run, which keeps the run marked running and the stop flag set for step 2."""
        import requests
        from django.db import IntegrityError, transaction

        log = logging.getLogger(LOGGER_NAME)
        key = (settings.get("tmdb_api_key") or "").strip()
        if not key:
            return {"status": "error", "message": "Set your TMDB API key in the settings first."}
        dry = sample or bool(settings.get("dry_run", True))
        language = (settings.get("language") or "en-US").strip()
        st = {"running": True, "action": "find_ids", "sample": sample, "dry_run": dry, "started": time.time(),
              "total": 0, "processed": 0, "searched": 0, "found": 0, "no_match": 0, "saved": 0, "joined": 0,
              "skipped": 0, "failed": 0, "errors": 0, "stopped": False, "samples": [], "message": ""}
        if account is not None:
            st["account"] = account.name
        if chained:
            st["phase"] = 1
        self._clear_stop()
        self.state.write(st)
        cache = {} if sample else self._id_cache()
        report, fatal = [], None
        try:
            cands = self._id_candidates(settings.get("scope") or "both", account, self.ID_SAMPLE if sample else 0)
            _release_db_connections()
            by_key = {}
            for c in cands:
                by_key.setdefault(self._id_key(c[0], c[2], c[3]), []).append(c)
            st["total"] = len(cands)
            keys = list(by_key)
            known = self._known_ids(settings.get("scope") or "both") if keys else {}
            known = {k: known[k] for k in keys if k in known}
            if known:
                log.info("Find IDs: %d names already belong to a title with an ID", len(known))
            limiter = _RateLimiter(settings.get("requests_per_second") or 20)
            session = requests.Session()
            log.info("Find IDs started: %d titles with no ID (%d names)%s%s", len(cands), len(keys),
                     f", account={account.name}" if account is not None else "", ", sample" if sample else "")
            for i in range(0, len(keys), self.ID_CHUNK):
                chunk = keys[i:i + self.ID_CHUNK]
                now = time.time()
                todo = [k for k in chunk if k not in known and not self._id_fresh(cache.get(k), now)]
                if todo:
                    with ThreadPoolExecutor(max_workers=4) as pool:
                        futures = {pool.submit(self._find_id, session, key, by_key[k][0][0], by_key[k][0][2],
                                               by_key[k][0][3], language, limiter): k for k in todo}
                        for fut in as_completed(futures):
                            try:
                                cache[futures[fut]] = [fut.result(), time.time()]
                                st["searched"] += 1
                            except PermissionError as exc:
                                fatal = str(exc)
                            except Exception as exc:  # noqa: BLE001 - searched again next run
                                st["errors"] += 1
                                if st["errors"] <= 5:
                                    log.warning("Title search failed: %s", self._safe_error(exc))
                            if fatal or self.state.has(self.state.stop_path):
                                for f in futures:
                                    f.cancel()
                                break
                if fatal or self.state.has(self.state.stop_path):
                    st["stopped"] = True
                    break
                hits = []
                for k in chunk:
                    match = (cache.get(k) or [None])[0] or known.get(k)
                    for c in by_key[k]:
                        st["processed"] += 1
                        if k not in cache and k not in known:
                            continue  # the search failed: tried again next run
                        if match is None:
                            st["no_match"] += 1
                            continue
                        st["found"] += 1
                        hits.append((c, match))
                for c, match in hits:
                    poster = match[3] and c[5] and c[5].rsplit("/", 1)[-1] == match[3].rsplit("/", 1)[-1]
                    line = (f"{c[6]}  ->  {match[1]} ({match[2] or '?'}) tmdb {match[0]}"
                            f"{'' if c[3] else ' [no year]'}{' [same poster]' if poster else ''}")
                    if sample:
                        report.append(f"{c[0]}\t{line}")
                    elif len(st["samples"]) < 15:
                        st["samples"].append(line)
                if not dry and hits:
                    with transaction.atomic():
                        for c, match in hits:
                            try:
                                with transaction.atomic():
                                    self._save_found_id(c[0], c[1], match[0], st)
                            except (IntegrityError, ValueError) as exc:
                                st["failed"] += 1
                                if st["failed"] <= 3:
                                    log.warning("Could not save the ID of %s %s: %s", c[0], c[1], type(exc).__name__)
                    _release_db_connections()
                self.state.write(st)
                if not sample and (i // self.ID_CHUNK) % 10 == 9:
                    self._id_cache(cache)
                time.sleep(0.05)  # leaves room for Dispatcharr between steps
        except Exception as exc:  # noqa: BLE001
            log.warning("Find IDs failed: %s", self._safe_error(exc))
            st["failed_run"] = self._safe_error(exc)
        finally:
            if not sample:
                self._id_cache(cache)
            _release_db_connections()
        if sample:
            path = os.path.join(self.state.dir, self.ID_SAMPLE_REPORT)
            with open(path + ".tmp", "w", encoding="utf-8") as f:
                f.writelines(f"{x}\n" for x in sorted(report))
            os.replace(path + ".tmp", path)
            st["report"] = path
            st["samples"] = [x.split("\t", 1)[1] for x in report[:30]]
            st["by_type"] = {t: [sum(1 for c in cands if c[0] == t), sum(1 for x in report if x.startswith(t + "\t"))]
                             for t in ("movie", "series")}
        st["running"] = chained and not (fatal or st["stopped"])  # a Rename Run carries on with step 2
        st["finished"] = time.time()
        st["message"] = fatal or ""
        self.state.write(st)
        if not chained:
            self._clear_stop()
        summary = self._describe(dict(st, running=False))  # this step is done, even when step 2 follows
        log.info("Find IDs finished: %s", summary.replace("\n", " | "))
        if (notify or fatal) and not chained:
            self._notify(summary, bool(fatal or st["stopped"]), title="Clean Titles: find TMDB IDs")
        return {"status": "error" if fatal else "ok", "message": summary, "stopped": st["stopped"],
                "total": st["total"]}

    # --- rename run -------------------------------------------------------------

    def _rename_run(self, settings, account=None, find=True, notify=True):
        """find: first finds TMDB IDs for the titles with no ID (step 1), so they are renamed in
        the same run (step 2). One status, one stop flag for both steps."""
        import logging

        import requests
        from django.db import IntegrityError, transaction
        from django.db.models import Q
        from apps.vod.models import Movie, Series

        log = logging.getLogger(LOGGER_NAME)
        key = (settings.get("tmdb_api_key") or "").strip()
        if not key:
            return {"status": "error", "message": "Set your TMDB API key in the settings first."}
        dry = bool(settings.get("dry_run", True))
        scope = settings.get("scope", "both")
        fmt = settings.get("name_format", "title")
        language = (settings.get("language") or "en-US").strip()
        limiter = _RateLimiter(settings.get("requests_per_second") or 20)
        recheck = self.state.has(self.state.recheck_path)

        found_ids = None
        if find:
            found_ids = self._find_ids(settings, account=account, notify=False, chained=True)
            if found_ids["status"] == "error" or found_ids.get("stopped"):
                st = dict(self.state.read(), running=False)  # stopped or failed: no step 2
                self.state.write(st)
                self._clear_stop()
                summary = f"{found_ids['message']}\nRename Run stopped before renaming."
                log.info("Rename run finished: %s", summary.replace("\n", " | "))
                self._notify(summary, True)
                return {"status": found_ids["status"], "message": summary}

        kinds = [k for k in ("movie", "series") if scope in ("both", "movies" if k == "movie" else "series")]
        models = {"movie": Movie, "series": Series}

        todo = []
        for kind in kinds:
            qs = models[kind].objects.exclude(Q(tmdb_id__isnull=True) | Q(tmdb_id=""))
            if account is not None:  # after an M3U refresh: only that account's titles
                qs = qs.filter(m3u_relations__m3u_account_id=account.id).distinct()
            for pk, tmdb_id, cp in qs.values_list("id", "tmdb_id", "custom_properties").iterator(chunk_size=2000):
                mark = (cp or {}).get(MARK) if isinstance(cp, dict) else None
                if mark and mark.get("applied_name") and not recheck and (dry or mark.get("format") == fmt and mark.get("language") == language):
                    continue
                todo.append((kind, pk, tmdb_id))

        st = {
            "running": True, "action": "rename_run", "dry_run": dry, "started": time.time(), "total": len(todo),
            "processed": 0, "renamed": 0, "unchanged": 0, "not_found": 0, "conflicts": 0, "errors": 0,
            "samples": [], "stopped": False, "message": "",
        }
        if found_ids is not None:
            st["phase"] = 2
            st["find_summary"] = (found_ids["message"] if found_ids.get("total")
                                  else "Find TMDB IDs: every title has an ID.")
        else:
            self._clear_stop()  # step 1 cleared it; a stop since is kept
        self.state.write(st)
        if account is not None:
            st["account"] = account.name
        log.info("Rename run started: %d titles to look up (dry_run=%s, scope=%s%s)", len(todo), dry, scope,
                 f", account={account.name}" if account is not None else "")

        session = requests.Session()
        fatal = None
        try:
            with ThreadPoolExecutor(max_workers=8) as pool:
                futures = {pool.submit(self._lookup, session, key, k, t, language, limiter): (k, pk) for k, pk, t in todo}
                for fut in as_completed(futures):
                    kind, pk = futures[fut]
                    st["processed"] += 1
                    try:
                        found = fut.result()
                        if found is None or not found[0]:
                            found = self._name_without_prefix(models[kind], pk)
                        if found is None:
                            st["not_found"] += 1
                        else:
                            self._apply(models[kind], kind, pk, found, fmt, language, dry, st, transaction, IntegrityError)
                    except PermissionError as exc:
                        fatal = str(exc)
                    except Exception as exc:  # noqa: BLE001 - counted, logged, run continues
                        st["errors"] += 1
                        if st["errors"] <= 5:
                            log.warning("%s %s: lookup/rename failed: %s", kind, pk, str(exc).replace(key, "***"))
                    if fatal or self.state.has(self.state.stop_path):
                        st["stopped"] = True
                        for f in futures:
                            f.cancel()
                        break
                    if st["processed"] % 100 == 0:
                        self.state.write(st)
        finally:
            _release_db_connections()

        if not st["stopped"] and recheck and not dry:  # a dry run (Preview All) leaves the request
            self.state.flag(self.state.recheck_path, False)
        if not dry and not fatal and not st["stopped"]:
            try:
                st["tags"] = self._tag_duplicates(False)
            except Exception as exc:  # noqa: BLE001 - renames are done; report and carry on
                log.warning("Tagging duplicates failed: %s", exc)
        st["running"] = False
        st["finished"] = time.time()
        st["message"] = fatal or ""
        self.state.write(st)
        self._clear_stop()
        summary = self._describe(st)
        log.info("Rename run finished: %s", summary.replace("\n", " | "))
        if notify or fatal:
            self._notify(summary, bool(fatal or st["stopped"]))
        return {"status": "error" if fatal else "ok", "message": summary}

    def _apply(self, model, kind, pk, found, fmt, language, dry, st, transaction, IntegrityError):
        title, year, imdb = found
        obj = model.objects.only("id", "name", "custom_properties").get(pk=pk)
        new_name = self._format(title, year, fmt)[:255]
        cp = obj.custom_properties if isinstance(obj.custom_properties, dict) else {}
        mark = cp.get(MARK) or {}
        original = mark.get("original_name") or obj.name

        new_mark = dict(mark, original_name=original, applied_name=new_name, base_name=new_name, tag=None,
                        imdb_id=imdb, format=fmt, language=language, at=int(time.time()))

        if new_name == obj.name:
            st["unchanged"] += 1
            if not dry and mark.get("format") != fmt:
                cp = dict(cp)
                cp[MARK] = new_mark
                model.objects.filter(pk=pk).update(custom_properties=cp)
            return

        if len(st["samples"]) < 15:
            st["samples"].append(f"{obj.name}  ->  {new_name}")
        if dry:
            st["renamed"] += 1
            return
        cp = dict(cp)
        cp[MARK] = new_mark
        try:
            with transaction.atomic():
                model.objects.filter(pk=pk).update(name=new_name, custom_properties=cp)
            st["renamed"] += 1
        except IntegrityError:
            st["conflicts"] += 1  # another row already has this name+year+language

    # --- duplicates ----------------------------------------------------------------

    # Provider prefix before " - ": "EN - Movie Title (2025) (US)" -> "EN", "4K-D+ - Movie Title" -> "4K-D+".
    _PREFIX = __import__("re").compile(r"^\s*([A-Za-z0-9+&|!]+(?:-[A-Za-z0-9+&|!]+)*)\s+-\s+\S")
    _FOURK = __import__("re").compile(r"^4K[-\s]*", __import__("re").I)

    @classmethod
    def _tags_for(cls, originals):
        """Tag per row of one duplicate group. "4K" is dropped from a tag ("4K-D+" -> "D+")
        unless that would give two rows of the group the same tag ("4K-D+" next to "D+")."""
        full = []
        for name in originals:
            m = cls._PREFIX.match(name or "")
            full.append(m.group(1) if m else None)
        short = []
        for t in full:
            s = cls._FOURK.sub("", t) if t else None
            short.append(s or t)  # a bare "4K" tag stays "4K"
        tags = []
        for i, s in enumerate(short):
            clash = s is not None and any(j != i and short[j] == s for j in range(len(short)))
            tags.append(full[i] if clash else s)
        return tags

    def _tag_duplicates(self, dry):
        """Rows sharing a TMDB ID (Dispatcharr keeps one row per language, and some
        providers' categories split a title into an '' and an untagged language row)
        all end up with the same clean name. Give each a short provider tag:
        "Movie Title [EN]" / "Movie Title [NF]"."""
        import logging

        from django.db import IntegrityError, transaction
        from django.db.models import Count
        from apps.vod.models import Movie, Series

        log = logging.getLogger(LOGGER_NAME)
        res = {"groups": 0, "tagged": 0, "ambiguous": 0, "conflicts": 0, "samples": [], "ambiguous_samples": []}
        try:
            for model in (Movie, Series):
                dup_ids = list(
                    model.objects.filter(custom_properties__has_key=MARK)
                    .exclude(tmdb_id__isnull=True).exclude(tmdb_id="")
                    .values("tmdb_id").annotate(n=Count("id")).filter(n__gt=1)
                    .values_list("tmdb_id", flat=True)
                )
                for tmdb_id in dup_ids:
                    rows = list(model.objects.filter(tmdb_id=tmdb_id).only("id", "name", "custom_properties").order_by("id"))
                    marks = [(r.custom_properties or {}).get(MARK) if isinstance(r.custom_properties, dict) else None for r in rows]
                    if not all(m and m.get("applied_name") for m in marks):
                        continue  # only tag groups whose rows were all renamed by this plugin
                    res["groups"] += 1
                    tags = self._tags_for([m.get("original_name") for m in marks])
                    known = [t for t in tags if t]
                    if len(known) != len(set(known)) or not known:
                        # e.g. the provider lists "EN - Show Title (2021) (US)" twice: a tag
                        # can't tell those rows apart, so don't add one.
                        tags = [None] * len(rows)
                        res["ambiguous"] += 1
                        if len(res["ambiguous_samples"]) < 5:
                            res["ambiguous_samples"].append(" | ".join(m.get("original_name", "") for m in marks))
                    for row, mark, tag in zip(rows, marks, tags):
                        base = mark.get("base_name") or mark.get("applied_name") or row.name
                        new_name = (f"{base} [{tag}]" if tag else base)[:255]
                        if new_name == row.name:
                            continue
                        if len(res["samples"]) < 15:
                            res["samples"].append(f"{mark.get('original_name')}  ->  {new_name}")
                        if dry:
                            res["tagged"] += 1
                            continue
                        cp = dict(row.custom_properties)
                        cp[MARK] = dict(mark, base_name=base, applied_name=new_name, tag=tag)
                        try:
                            with transaction.atomic():
                                model.objects.filter(pk=row.pk).update(name=new_name, custom_properties=cp)
                            res["tagged"] += 1
                        except IntegrityError:
                            res["conflicts"] += 1
        finally:
            _release_db_connections()
        log.info("Duplicate tagging (dry_run=%s): %s", dry, {k: v for k, v in res.items() if not k.endswith("samples")})
        return res

    @staticmethod
    def _describe_tags(res, dry):
        lines = [
            f"{'Dry run: would tag' if dry else 'Tagged'} {res['tagged']} titles in {res['groups']} duplicate groups"
            f" (same TMDB ID). {res['ambiguous']} groups had no distinguishing provider prefix,"
            f" {res['conflicts']} skipped (name already taken)."
        ]
        if res["samples"]:
            lines.append("Examples:")
            lines.extend(f"  {s}" for s in res["samples"])
        if res["ambiguous_samples"]:
            lines.append("Could not tell apart (originals):")
            lines.extend(f"  {s}" for s in res["ambiguous_samples"])
        return "\n".join(lines)

    # --- after an M3U refresh ----------------------------------------------------------
    # The m3u_refresh event names the refreshed account. Only accounts with "Enable VOD
    # Scanning" on (and of Xtream type, the only kind Dispatcharr scans VOD for) are
    # handled. Dispatcharr queues that account's VOD scan right AFTER sending the event,
    # so the plugin first waits for the scan to finish (otherwise this refresh's new
    # titles would only be renamed at the next one), then fixes posters and renames that
    # account's titles. A refresh arriving while a run is busy is queued, not dropped.

    VOD_WAIT_START = 300     # s to wait for the VOD scan to show up
    VOD_WAIT_MAX = 3600      # s to wait for it to finish
    VOD_WAIT_SEEN_MAX = 14400  # s to wait while the scan is still seen running (a big first scan)

    @staticmethod
    def _event_account(params):
        from apps.m3u.models import M3UAccount

        name = ((params or {}).get("payload") or {}).get("account_name")
        return M3UAccount.objects.filter(name=name).first() if name else None

    @staticmethod
    def _vod_on(account):
        cp = account.custom_properties
        if isinstance(cp, str):
            try:
                cp = json.loads(cp)
            except ValueError:
                cp = {}
        return bool((cp or {}).get("enable_vod"))

    @classmethod
    def _vod_enabled(cls, account):
        from apps.m3u.models import M3UAccount

        return cls._vod_on(account) and account.account_type == M3UAccount.Types.XC

    def _vod_accounts(self):
        """(accounts Dispatcharr scans VOD for, names of accounts with VOD on that it never scans:
        not Xtream type)."""
        from apps.m3u.models import M3UAccount

        scanned, ignored = [], []
        for a in M3UAccount.objects.filter(is_active=True).order_by("id"):
            if self._vod_enabled(a):
                scanned.append(a)
            elif self._vod_on(a):
                ignored.append(a.name)
        return scanned, ignored

    def _pending(self, add=None, take=False, take_all=False, clear=False):
        """Accounts whose refresh arrived while a run was busy (ids in a small file)."""
        path = os.path.join(self.state.dir, "pending_accounts.json")
        with self._pending_lock:
            try:
                with open(path, encoding="utf-8") as f:
                    ids = json.load(f)
            except (OSError, ValueError):
                ids = []
            if add is not None and add not in ids:
                ids.append(add)
            out = ids
            if take:
                out, ids = ids[:1], ids[1:]
            elif take_all or clear:
                out, ids = ids, []
            with open(path + ".tmp", "w", encoding="utf-8") as f:
                json.dump(ids, f)
            os.replace(path + ".tmp", path)
        return out

    _pending_lock = threading.Lock()

    def _take_pending(self):
        """Queued accounts as (account, since, seen_since), dropping deleted or VOD-off ones."""
        ids = self._pending(take_all=True)
        if not ids:
            return []
        from apps.m3u.models import M3UAccount

        since = time.time() - 60  # its scan was queued a while ago
        out = []
        for a in M3UAccount.objects.filter(pk__in=ids).order_by("id"):
            if self._vod_enabled(a):
                out.append((a, since, since - self.state.STALE_SECONDS))  # it may have ended during the last run
        return out

    def _drain_pending(self, settings, release=False, run=True):
        """Runs the after-scan steps for accounts queued while this run held the lock, then
        (release) lets the lock go. A refresh queued just before the release is caught too."""
        messages, stopped = [], False
        try:
            while run and self._pending():
                if self._stopping():
                    stopped = True
                    break
                result = self._after_scan(settings)
                messages.append(result["message"])
                if result.get("stopped"):
                    stopped = True
                    break
        finally:
            if release:
                self.state.chain = None
                self.state.unlock()
                self._clear_stop()
        if release and run and not stopped and self._pending() and self.state.lock("after_scan"):
            messages.append(self._drain_pending(settings, release=True))  # queued during the release
        return "\n".join(m for m in messages if m)

    SCAN_LOCK = "task_lock_refresh_vod_content_"  # Dispatcharr's own lock, held for a whole scan

    def _vod_scan_running(self, account_id):
        """True/False whether Dispatcharr's VOD scan task for this account (None: any account)
        is queued or running; None when that can't be told.

        Running: Dispatcharr holds a Redis lock for the whole scan (it is renewed while the scan
        runs). Queued: the task workers are asked; only the workers that take scans count (the
        DVR worker always answers fast but never has one; its answer alone said "not running"
        while a busy scan worker was still mid-scan)."""
        import re

        try:
            from core.utils import RedisClient

            client = RedisClient.get_client()
            if client is not None:
                if account_id is None:
                    if next(iter(client.scan_iter(self.SCAN_LOCK + "*", count=200)), None) is not None:
                        return True
                elif client.exists(f"{self.SCAN_LOCK}{account_id}"):
                    return True
        except Exception:  # noqa: BLE001 - the workers are asked below
            pass
        try:
            from dispatcharr.celery import app

            insp = app.control.inspect(timeout=3)
            queues = insp.active_queues() or {}
            nodes = {n for n, qs in queues.items() if any((q or {}).get("name") == "celery" for q in qs or [])}
            if not nodes:
                return None
            answered = False
            for getter in (insp.active, insp.reserved, insp.scheduled):
                res = {n: v for n, v in (getter() or {}).items() if n in nodes}
                if not res:
                    continue
                answered = True
                for tasks in res.values():
                    for t in tasks or []:
                        req = t.get("request", t) if isinstance(t, dict) else {}
                        if not str(req.get("name", "")).endswith("refresh_vod_content"):
                            continue
                        if account_id is None or re.findall(r"\d+", str(req.get("args")))[:1] == [str(account_id)]:
                            return True
            return False if answered else None
        except Exception:  # noqa: BLE001
            return None

    def _wait_for_vod_scan(self, account, since, log, seen_since=None):
        from apps.vod.models import M3UMovieRelation, M3USeriesRelation

        st = {"running": True, "action": "waiting", "account": account.name, "started": time.time(), "stopped": False}
        self._clear_stop()
        seen = False
        scanned_after = _aware(seen_since or since)
        # A scan seen running is waited for longer (a new account's first scan can take
        # hours); one never seen is given up on after VOD_WAIT_START anyway.
        while time.time() - since < (self.VOD_WAIT_SEEN_MAX if seen else self.VOD_WAIT_MAX):
            if self.state.has(self.state.stop_path):
                st.update(running=False, stopped=True, finished=time.time())
                self.state.write(st)
                self._clear_stop()
                return False
            self.state.write(st)  # keeps the run "busy" (and Status informative) while waiting
            running = self._vod_scan_running(account.id)
            if running:
                seen = True
            elif seen:
                return True  # it ran and is done
            elif running is False and any(rel.objects.filter(m3u_account=account, last_seen__gte=scanned_after).exists()
                                          for rel in (M3UMovieRelation, M3USeriesRelation)):
                log.info("VOD scan of %s already finished; renaming now.", account.name)
                return True
            elif time.time() - since > self.VOD_WAIT_START:
                # Never saw it: it may have finished before we looked (the scan marks every
                # title it sees), or the workers can't be asked. Go ahead either way.
                touched = any(rel.objects.filter(m3u_account=account, last_seen__gte=_aware(since)).exists()
                              for rel in (M3UMovieRelation, M3USeriesRelation))
                log.info("VOD scan of %s %s; renaming now.", account.name,
                         "already finished" if touched else "not seen (workers didn't report it)")
                return True
            time.sleep(10)
        log.warning("VOD scan of %s still running after %d s; renaming now.", account.name, int(time.time() - since))
        return True

    def _on_m3u_refresh(self, settings, params):
        account = self._event_account(params)
        if account is None:
            return {"status": "ok", "message": "Refreshed M3U account not found; nothing renamed."}
        if not self._vod_enabled(account):
            return {"status": "ok", "message": f"{account.name}: Enable VOD Scanning is off; nothing renamed."}
        if self.state.busy() or not self.state.lock("after_scan"):
            # The run holding the lock handles it when it ends (it drains the queue).
            self._pending(add=account.id)
            return {"status": "ok", "message": f"{account.name}: a run is in progress; queued for after it."}
        result = None
        try:
            result = self._after_scan(settings, account)
        finally:
            extra = self._drain_pending(settings, release=True, run=not (result or {}).get("stopped"))
        if extra:
            result = dict(result, message=f"{result['message']}\n{extra}")
        return result

    ACCOUNTS_SEEN = "accounts_seen.json"

    def _accounts_seen(self, add=None):
        """{account id: time of its first full run}. Made on first use from the accounts there
        are then, so only accounts added later count as new."""
        path = os.path.join(self.state.dir, self.ACCOUNTS_SEEN)
        try:
            with open(path, encoding="utf-8") as f:
                seen = json.load(f)
        except (OSError, ValueError):
            seen = None
        if seen is None:
            seen = {str(a.id): time.time() for a in self._vod_accounts()[0]}
            add = add or []
        if add is not None:
            for a in add:
                seen.setdefault(str(a), time.time())
            with open(path + ".tmp", "w", encoding="utf-8") as f:
                json.dump(seen, f)
            os.replace(path + ".tmp", path)
        return seen

    def _stopping(self):
        return self.state.has(self.state.stop_path)

    def _after_scan(self, settings, account=None):
        """The steps after VOD scans. Accounts queued meanwhile join in: each account's IDs are
        found as its scan ends, the global steps (tidy, categories, language) run ONCE after the
        last one, then each account's posters and renames. Stop ends the whole chain."""
        log = logging.getLogger(LOGGER_NAME)
        has_key = bool((settings.get("tmdb_api_key") or "").strip())
        queue = [(account, time.time(), None)] if account is not None else []
        messages, stopped = [], False
        seen = self._accounts_seen()
        self._clear_stop()
        try:
            while True:
                queue.extend(q for q in self._take_pending() if all(q[0].id != x[0].id for x in queue))
                if not queue:
                    break
                done = []  # (account, find result)
                while queue and not stopped:
                    acc, since, seen_since = queue.pop(0)
                    self.state.chain = f"After scan: waiting for the VOD scan of {acc.name}"
                    if not self._wait_for_vod_scan(acc, since, log, seen_since):
                        stopped = True
                        for a in [acc] + [q[0] for q in queue] + [d[0] for d in done]:
                            self._pending(add=a.id)  # stopped (e.g. plugin reloaded): done next time
                        messages.append(f"{acc.name}: stopped while waiting for its VOD scan; queued for the next refresh.")
                        break
                    found = None
                    if has_key:
                        # first: the scan put these titles back without their IDs (cached matches:
                        # no lookups), so sorting, the language filter and renaming see them
                        self.state.chain = f"After scan of {acc.name}: find TMDB IDs"
                        found = self._step(log, "Find TMDB IDs", self._find_ids, settings, account=acc, notify=False)
                        messages.append(found["message"])
                    done.append((acc, found))
                    if not queue:
                        queue.extend(q for q in self._take_pending()
                                     if all(q[0].id != x[0].id for x in done))
                if stopped or not done:
                    break
                names = ", ".join(a.name for a, _f in done)

                def shared(label, fn):
                    nonlocal stopped
                    if stopped or self._stopping():
                        stopped = True
                        return
                    self.state.chain = f"After scan of {names}: {label}"
                    messages.append(self._step(log, label, lambda _s: fn(), settings)["message"])

                # Order: language filter first (removed titles aren't renamed), then each account's
                # posters and renames, then the joins by name (tidy), which need the titles with an
                # ID to carry their clean names already, then sorting (joined titles sort by ID).
                if settings.get("language_filter"):
                    shared("Language filter", lambda: self._language_filter(settings, remove=True, notify=False))
                else:
                    self._clear_language_skips()  # off: removed titles come back from the next scan on
                for acc, found in done:
                    if stopped or self._stopping():
                        stopped = True
                        messages.append(f"{acc.name}: stopped; posters and renames wait for its next refresh.")
                        continue
                    self.state.chain = f"After scan of {acc.name}: images"
                    messages.append(self._step(log, "Fix images", self._fix_images, settings, notify=False,
                                               account=acc)["message"])
                    if self._stopping():
                        stopped = True
                        messages.append(f"{acc.name}: stopped; not renamed.")
                        continue
                    if has_key and (found.get("stopped") or found.get("status") == "error"):
                        messages.append(f"{acc.name}: stopped while finding TMDB IDs; not renamed.")
                    elif has_key:  # the IDs were found above, before the other steps
                        self.state.chain = f"After scan of {acc.name}: rename"
                        messages.append(self._step(log, "Rename", self._rename_run, settings, account=acc,
                                                   find=False)["message"])
                if settings.get("tidy_no_id"):
                    shared("Tidy no-ID titles", lambda: {"message": self._tidy_no_id(settings)})
                shared("Streaming categories", lambda: self._group_categories(settings, notify=False))
                new = [acc for acc, _f in done if str(acc.id) not in seen]
                if new and not stopped:
                    messages.extend(self._first_run(settings, new, log))
                    seen = self._accounts_seen(add=[a.id for a in new])
                if stopped:
                    break
        finally:
            self.state.chain = None
        return {"status": "ok", "message": "\n".join(m for m in messages if m) or "Nothing to do.", "stopped": stopped}

    def _first_run(self, settings, accounts, log):
        """A new account's first scan is done (the usual steps ran): also fold legacy series
        copies and report its provider categories the category map doesn't know."""
        names = ", ".join(a.name for a in accounts)
        out = []
        self.state.chain = f"New account {names}: unify and category report"
        if self._legacy_series():
            out.append(self._step(log, "Unify Series", self._unify_series, settings, notify=False)["message"])
        report = self._step(log, "Unmapped categories", lambda _s: self._unmapped_categories(_s, accounts=accounts),
                            settings)["message"]
        out.append(report)
        self._notify(f"First full run done for {names}.\n{report}", False,
                     title="Clean Titles: new account: first full run done")
        return out

    @staticmethod
    def _legacy_series(default=False):
        """Any series row with the legacy NULL language (what Unify Series folds)?"""
        try:
            from apps.vod.models import Series

            return Series.objects.filter(language__isnull=True).exists()
        except Exception:  # noqa: BLE001 - unknown: let the step itself try (and report)
            return default

    def _step(self, log, label, fn, settings, *args, **kwargs):
        """Runs one step of a chain; a failing step is reported and the chain goes on."""
        try:
            result = fn(settings, *args, **kwargs)
            return result if isinstance(result, dict) else {"status": "ok", "message": str(result or "")}
        except Exception as exc:  # noqa: BLE001
            log.warning("%s failed: %s", label, self._safe_error(exc))
            return {"status": "error", "message": f"{label} failed: {self._safe_error(exc)}", "failed": True}

    # --- run all ----------------------------------------------------------------------
    # One run of every job, on all accounts, for the titles not done yet (each step skips
    # what it already did). Preview All is the same chain with Dry run forced on.

    RUN_ALL_REPORT = "run_all_report.txt"
    UNMAPPED_REPORT = "unmapped_categories.txt"
    RUN_ALL_SCAN_WAIT = 300  # s to wait for running VOD scans before refusing
    # Renames come before the joins by name (tidy), which match titles by their clean names.
    RUN_ALL_STEPS = ("Find TMDB IDs", "Language filter", "Fix images", "Rename + tag duplicates",
                     "Tidy no-ID titles", "Unify Series", "Streaming categories", "Unmapped categories")

    def _wait_for_scans(self, label):
        """True once no VOD scan is queued or running (or the workers don't answer); False
        after RUN_ALL_SCAN_WAIT, or on Stop."""
        start = time.time()
        while self._vod_scan_running(None):
            if self._stopping() or time.time() - start > self.RUN_ALL_SCAN_WAIT:
                return False
            self.state.write({"running": True, "action": "run_all", "label": label, "started": start,
                              "summary": f"{label}: waiting for running VOD scans to finish."})
            time.sleep(10)
        return True

    def _run_all(self, settings, preview=False):
        log = logging.getLogger(LOGGER_NAME)
        label = "Preview All" if preview else "Run All"
        settings = dict(settings, dry_run=True) if preview else dict(settings)
        dry = bool(settings.get("dry_run", True))
        key = (settings.get("tmdb_api_key") or "").strip()
        started = time.time()
        self._clear_stop()  # a stale flag from before; from here on Stop ends the chain
        self.state.chain = f"{label}: checking"
        try:
            if not self._wait_for_scans(label):
                stopped = self._stopping()
                msg = (f"{label} stopped." if stopped else
                       f"{label} not started: a VOD scan is still running after {self.RUN_ALL_SCAN_WAIT // 60} min."
                       " Try again when it is done.")
                self.state.chain = None
                self.state.write({"running": False, "action": "run_all", "label": label, "started": started,
                                  "finished": time.time(), "stopped": stopped, "summary": msg})
                return {"status": "error", "message": msg, "stopped": stopped}
            scanned, ignored = self._vod_accounts()
            head = [f"{label}{' (dry run: nothing is changed)' if dry else ''}:"
                    f" {len(scanned)} VOD accounts ({', '.join(a.name for a in scanned) or 'none'})."]
            if ignored:
                head.append(f"VOD scanning is on but Dispatcharr never scans VOD for (not Xtream): {', '.join(ignored)}.")
            if not key:
                head.append("No TMDB API key: IDs, renames and TMDB lookups are skipped.")
            if not preview:
                self._pending(clear=True)  # every account is covered by this run
            steps, find = [], None
            total = len(self.RUN_ALL_STEPS)

            def step(n, run, skip=None):
                name = self.RUN_ALL_STEPS[n - 1]
                if skip:
                    steps.append((n, name, f"skipped: {skip}", False))
                    return None
                if self._stopping():
                    raise _Stopped()
                self.state.chain = f"{label} step {n}/{total}: {name}"
                result = self._step(log, name, lambda _s: run(), settings)
                steps.append((n, name, result.get("message", ""), bool(result.get("failed"))))
                if result.get("stopped") or self._stopping():
                    raise _Stopped()
                return result

            stopped = False
            try:
                find = step(1, lambda: self._find_ids(settings, notify=False), None if key else "no TMDB API key")
                remove = bool(settings.get("language_filter")) and not preview
                if not settings.get("language_filter") and not preview:
                    self._clear_language_skips()  # off: as after a scan, removed titles may come back
                step(2, lambda: self._language_filter(settings, remove=remove, notify=False))
                step(3, lambda: self._fix_images(settings, notify=False))
                find_failed = find is not None and (find.get("failed") or find.get("status") == "error")
                step(4, lambda: self._rename_run(settings, find=False, notify=False),
                     "no TMDB API key" if not key else ("finding IDs failed" if find_failed else None))
                step(5, lambda: {"message": self._tidy_no_id(settings)},
                     None if settings.get("tidy_no_id") else "Tidy titles with no ID is off")
                step(6, lambda: self._unify_series(settings, notify=False),
                     None if self._legacy_series(default=True) else "no legacy series to fold")
                step(7, lambda: self._group_categories(settings, notify=False))
                step(8, lambda: self._unmapped_categories(settings))
            except _Stopped:
                stopped = True
            if not stopped and not preview:
                self._accounts_seen(add=[a.id for a in scanned])
        finally:
            self.state.chain = None
        lines = list(head)
        for n, name, msg, failed in steps:
            lines.append(f"{n}/{total} {name}{' FAILED' if failed else ''}: {msg}")
        if stopped:
            lines.append(f"Stopped after step {steps[-1][0] if steps else 0}; the rest was not run.")
        took = int(time.time() - started)
        lines.append(f"{label} {'stopped' if stopped else 'finished'} in {took // 60} min {took % 60} s.")
        full = "\n".join(lines)
        if key:
            full = full.replace(key, "***")
        path = os.path.join(self.state.dir, self.RUN_ALL_REPORT)
        with open(path + ".tmp", "w", encoding="utf-8") as f:
            f.write(full + "\n")
        os.replace(path + ".tmp", path)
        # Status and the notice: each step's own lines without its example lists.
        short = "\n".join(x for x in full.splitlines() if not x.startswith("  ") and x.strip() != "Examples:")
        short += f"\nFull report: {path}"
        self.state.write({"running": False, "action": "run_all", "label": label, "dry_run": dry, "started": started,
                          "finished": time.time(), "stopped": stopped, "summary": short,
                          "failed_steps": [name for _n, name, _m, failed in steps if failed]})
        log.info("%s finished: %s", label, short.replace("\n", " | "))
        self._notify(short, stopped or any(f for *_x, f in steps),
                     title=f"Clean Titles: {label.lower()} {'stopped' if stopped else 'done'}")
        return {"status": "ok", "message": short, "stopped": stopped}

    def _unmapped_categories(self, settings, accounts=None):
        """Provider categories the category map doesn't know (they fall to the catch-all and are
        sorted by TMDB only; kids categories lose kids sorting), by account, with their titles.
        Read-only. accounts: only these accounts' categories."""
        from collections import Counter

        from apps.vod import models as vm

        rules, _errors = self._parse_groups(self._category_map())
        data = self._groups_data()
        fallback = lambda k: (settings.get(k) if settings.get(k) is not None else self._default(k) or "").strip()  # noqa: E731
        saved = settings.get("platform_order")
        order = _service_list(self._default("platform_order") if saved is None else saved)
        keep = {fallback("unmatched_group") or self._default("unmatched_group"), fallback("theaters_group"),
                fallback("rent_buy_group"), *order}
        ours = {i for ctype in ("movie", "series") for i in (data["created"].get(ctype) or {}).values()}
        ids = [a.id for a in accounts] if accounts else None
        rows = []
        try:
            for ctype, rel_name, _fk in self._GROUP_TYPES:
                Rel = getattr(vm, rel_name)
                cats = {c.id: c.name for c in vm.VODCategory.objects.filter(category_type=ctype).exclude(id__in=ours)
                        if c.name not in keep and self._group_of(c.name, rules[ctype]) is None}
                if not cats:
                    continue
                # Each account's titles in such a category: those still in it, and those the
                # categories step moved out of it (their provider category is kept for the revert).
                titles = Counter()
                scope = Rel.objects.all() if ids is None else Rel.objects.filter(m3u_account_id__in=ids)
                for acct, cid in scope.filter(category_id__in=list(cats)).values_list("m3u_account__name", "category_id"):
                    titles[(acct, cid)] += 1
                moved = {int(r): v for r, v in (data["orig"].get(ctype) or {}).items() if v in cats}
                rids = list(moved)
                for i in range(0, len(rids), 5000):
                    for rid, acct, cur in scope.filter(id__in=rids[i:i + 5000]).values_list(
                            "id", "m3u_account__name", "category_id"):
                        if cur != moved[rid]:  # else already counted above
                            titles[(acct, moved[rid])] += 1
                rows.extend((acct or "?", ctype, cats[cid], n) for (acct, cid), n in titles.items() if n)
        finally:
            _release_db_connections()
        rows.sort()
        path = os.path.join(self.state.dir, self.UNMAPPED_REPORT)
        with open(path + ".tmp", "w", encoding="utf-8") as f:
            f.writelines(f"{a}\t{c}\t{n}\t{t}\n" for a, c, n, t in rows)
        os.replace(path + ".tmp", path)
        if not rows:
            return {"status": "ok", "message": "Every provider category with titles is in the category map."}
        per = Counter(a for a, *_r in rows)
        top = sorted(rows, key=lambda r: -r[3])[:8]
        msg = (f"{len(rows)} provider categories are not in the category map ({sum(r[3] for r in rows)} titles); they"
               f" are sorted by TMDB only (kids categories lose kids sorting). By account: "
               + ", ".join(f"{a} {n}" for a, n in sorted(per.items()))
               + ". Biggest: " + "; ".join(f"{n} ({c}, {t})" for _a, c, n, t in top)
               + f". Full list: {path}")
        return {"status": "ok", "message": msg, "unmapped": len(rows)}

    # --- images ---------------------------------------------------------------------
    # Some providers point posters at their own image server; when that server is down
    # the catalogue shows blank cards. The file names are usually TMDB's own poster
    # files ("/images/movies/y6tSZ13...jpg"), so the same image is on image.tmdb.org;
    # otherwise the poster is looked up by the title's TMDB ID. Only the title's logo
    # reference changes (never streams). Each refresh points the title back at the
    # provider's image, so this also runs after every M3U refresh.

    _TMDB_IMG = "https://image.tmdb.org/t/p/w600_and_h900_bestv2/"
    _TMDB_FILE = __import__("re").compile(r"^[A-Za-z0-9]{20,40}\.(?:jpe?g|png)$")

    @staticmethod
    def _dead_hosts(urls_by_host, log):
        """Hosts where none of a few sample images can even be connected to."""
        import random
        import requests

        dead = set()
        for host, urls in urls_by_host.items():
            if not host or "tmdb.org" in host:
                continue
            alive = False
            for url in random.sample(urls, min(3, len(urls))):
                try:
                    requests.get(url, timeout=6, stream=True, headers={"User-Agent": "Mozilla/5.0"}).close()
                    alive = True  # it answered (even a 404 for one file means the server is up)
                    break
                except (requests.ConnectionError, requests.Timeout):
                    continue
                except Exception:  # noqa: BLE001 - e.g. a malformed URL: not a host problem
                    alive = True
                    break
            if not alive:
                dead.add(host)
        if dead:
            log.info("Image servers not answering: %s", ", ".join(sorted(dead)))
        return dead

    def _fix_images(self, settings, notify=True, account=None):
        import logging
        from urllib.parse import urlparse

        import requests
        from apps.vod.models import Movie, Series, VODLogo

        log = logging.getLogger(LOGGER_NAME)
        dry = bool(settings.get("dry_run", True))
        key = (settings.get("tmdb_api_key") or "").strip()
        st = {"running": True, "action": "fix_images", "dry_run": dry, "started": time.time(), "dead_hosts": [],
              "total": 0, "processed": 0, "fixed": 0, "looked_up": 0, "no_image": 0, "stopped": False, "samples": []}
        self.state.write(st)
        try:
            def titles(model):
                qs = model.objects.all()
                if account is not None:  # after an M3U refresh: only that account's titles
                    qs = qs.filter(m3u_relations__m3u_account_id=account.id).distinct()
                return qs

            if account is not None:
                st["account"] = account.name
            urls_by_host = {}
            for model in (Movie, Series):
                for url in titles(model).filter(logo__isnull=False).values_list("logo__url", flat=True).distinct():
                    urls_by_host.setdefault(urlparse(url or "").netloc, []).append(url)
            dead = self._dead_hosts(urls_by_host, log)
            st["dead_hosts"] = sorted(dead)
            session = requests.Session()
            for model, kind in ((Movie, "movie"), (Series, "tv")):
                rows = [r for r in titles(model).select_related("logo").only("id", "name", "tmdb_id", "logo__url")
                        if r.logo is None or urlparse(r.logo.url or "").netloc in dead]
                st["total"] += len(rows)
                for row in rows:
                    st["processed"] += 1
                    new = None
                    name = (row.logo.url.rstrip("/").rsplit("/", 1)[-1] if row.logo else "")
                    if row.logo and self._TMDB_FILE.match(name):
                        new = self._TMDB_IMG + name
                    elif key and row.tmdb_id:
                        new = self._tmdb_poster(session, key, kind, row.tmdb_id)
                        st["looked_up"] += 1
                    if not new:
                        st["no_image"] += 1
                        continue
                    st["fixed"] += 1
                    if len(st["samples"]) < 10:
                        st["samples"].append(f"{row.name}: {row.logo.url if row.logo else '(none)'}  ->  {new}")
                    if dry:
                        continue
                    logo, _ = VODLogo.objects.get_or_create(url=new, defaults={"name": row.name[:255]})
                    model.objects.filter(pk=row.pk).update(logo=logo)
        finally:
            _release_db_connections()
        st["running"] = False
        st["finished"] = time.time()
        self.state.write(st)
        summary = self._describe(st)
        log.info("Image fix finished: %s", summary.replace("\n", " | "))
        if notify:
            self._notify(summary, False, title="Clean Titles: images fixed" if not dry else "Clean Titles: image fix (dry run)")
        return {"status": "ok", "message": summary}

    @staticmethod
    def _tmdb_poster(session, key, kind, tmdb_id):
        params, headers = {}, {"Accept": "application/json"}
        if key.startswith("eyJ"):
            headers["Authorization"] = f"Bearer {key}"
        else:
            params["api_key"] = key
        try:
            r = session.get(f"{TMDB}/{kind}/{tmdb_id}", params=params, headers=headers, timeout=15)
            path = r.json().get("poster_path") if r.ok else None
        except Exception:  # noqa: BLE001
            return None
        return Plugin._TMDB_IMG + path.lstrip("/") if path else None

    # --- unify series -----------------------------------------------------------------
    # Dispatcharr keys a series by (TMDB/IMDb id, language). Series rows from before it
    # had languages carry language NULL; every newer row (and every new provider, e.g. a
    # second M3U account) uses ''. NULL never matches '', so the same show is listed
    # once per provider. Unify folds each NULL row and its '' twin into ONE row (the
    # oldest id, so existing favourites/links keep working) with language ''. From then
    # on Dispatcharr's own refresh attaches every provider's copy of a show to that row,
    # and the player plays by M3U account priority. Folding uses Dispatcharr's own
    # absorb code; the undo data is kept in the row, so Revert Unify splits them again.

    UNIFY = "unify_undo"

    @staticmethod
    def _identity(row):
        if row.tmdb_id:
            return ("tmdb", row.tmdb_id)
        if row.imdb_id:
            return ("imdb", row.imdb_id)
        return ("name", row.name, row.year)

    def _unify_series(self, settings, notify=True):
        import logging

        from django.core.serializers.json import DjangoJSONEncoder
        from django.db import IntegrityError, transaction
        from django.db.models import Q
        from apps.vod.models import M3USeriesRelation, Series
        from apps.vod.tasks import _absorb_language_row

        log = logging.getLogger(LOGGER_NAME)
        dry = bool(settings.get("dry_run", True))
        legacy = list(Series.objects.filter(language__isnull=True).only("id", "tmdb_id", "imdb_id", "name", "year"))
        groups = {}
        for row in legacy:
            groups.setdefault(self._identity(row), set()).add(row.id)
        st = {"running": True, "action": "unify_series", "dry_run": dry, "started": time.time(),
              "total": len(groups), "processed": 0, "folded": 0, "converted": 0, "absorbed": 0,
              "failed": 0, "stopped": False, "samples": [], "failed_samples": []}
        self._clear_stop()
        self.state.write(st)
        fields = [f.attname for f in Series._meta.concrete_fields]
        try:
            for ident, ids in groups.items():
                if self.state.has(self.state.stop_path):
                    st["stopped"] = True
                    break
                st["processed"] += 1
                kind = ident[0]
                if kind == "name":
                    twins = Q(name=ident[1], year=ident[2], tmdb_id__isnull=True, imdb_id__isnull=True)
                else:
                    twins = Q(**{f"{kind}_id": ident[1]})
                rows = list(Series.objects.filter(twins).filter(Q(language__isnull=True) | Q(language="")).order_by("id"))
                if not rows:
                    continue
                keep, donors = rows[0], rows[1:]
                if donors:
                    st["folded"] += 1
                    st["absorbed"] += len(donors)
                    if len(st["samples"]) < 15:
                        accts = sorted({n for r in rows for n in r.m3u_relations.values_list("m3u_account__name", flat=True)})
                        st["samples"].append(f"{keep.name} ({len(rows)} rows -> 1: {', '.join(accts)})")
                else:
                    st["converted"] += 1
                if dry:
                    continue
                try:
                    with transaction.atomic():
                        absorbed = []
                        for donor in donors:
                            snap = json.loads(json.dumps({f: getattr(donor, f) for f in fields}, cls=DjangoJSONEncoder))
                            rel_ids = list(M3USeriesRelation.objects.filter(series_id=donor.id).values_list("id", flat=True))
                            absorbed.append({"fields": snap, "relations": rel_ids})
                            _absorb_language_row(keep, donor, M3USeriesRelation, "series", refetch_episodes=True)
                        keep.refresh_from_db()
                        cp = dict(keep.custom_properties or {}) if isinstance(keep.custom_properties, dict) else {}
                        mark = dict(cp.get(MARK) or {})
                        mark[self.UNIFY] = {"at": int(time.time()), "language": keep.language, "name": keep.name,
                                            "absorbed": absorbed}
                        name = keep.name
                        if donors and mark.get("tag"):
                            # The duplicate tag ("[NF]") made no sense any more: one row now.
                            name = mark.get("base_name") or name
                            mark.update(applied_name=name, tag=None)
                        cp[MARK] = mark
                        Series.objects.filter(pk=keep.pk).update(language="", name=name, custom_properties=cp)
                except IntegrityError as exc:
                    # e.g. its IMDb id is already used by another show's '' row
                    st["failed"] += 1
                    if donors:
                        st["folded"] -= 1
                        st["absorbed"] -= len(donors)
                    else:
                        st["converted"] -= 1
                    if len(st["failed_samples"]) < 10:
                        st["failed_samples"].append(f"{keep.name}: {str(exc).splitlines()[0][:120]}")
                if st["processed"] % 50 == 0:
                    self.state.write(st)
        finally:
            _release_db_connections()
        return self._finish(st, log, "Unify", "Clean Titles: series unified" if not dry else "Clean Titles: unify (dry run)",
                            notify=notify)

    def _revert_unify(self):
        import logging

        from django.db import IntegrityError, transaction
        from apps.vod.models import M3USeriesRelation, Series, VODLogo
        from apps.vod.tasks import _split_series_episodes

        log = logging.getLogger(LOGGER_NAME)
        rows = list(Series.objects.filter(**{f"custom_properties__{MARK}__has_key": self.UNIFY}).values_list("id", flat=True))
        st = {"running": True, "action": "revert_unify", "started": time.time(), "total": len(rows), "processed": 0,
              "reverted": 0, "restored": 0, "gone": 0, "failed": 0, "stopped": False}
        self._clear_stop()
        self.state.write(st)
        try:
            for pk in rows:
                if self.state.has(self.state.stop_path):
                    st["stopped"] = True
                    break
                st["processed"] += 1
                try:
                    with transaction.atomic():
                        keep = Series.objects.select_for_update().get(pk=pk)
                        cp = dict(keep.custom_properties or {})
                        mark = dict(cp.get(MARK) or {})
                        undo = mark.pop(self.UNIFY)
                        # Free the '' slot first: the restored rows may need it.
                        Series.objects.filter(pk=pk).update(language=undo.get("language"))
                        for item in undo.get("absorbed") or []:
                            rel_ids = list(M3USeriesRelation.objects.filter(id__in=item["relations"]).values_list("id", flat=True))
                            if not rel_ids:
                                st["gone"] += 1  # the provider no longer lists that copy
                                continue
                            f = dict(item["fields"])
                            if f.get("logo_id") and not VODLogo.objects.filter(pk=f["logo_id"]).exists():
                                f["logo_id"] = None
                            if Series.objects.filter(uuid=f.get("uuid")).exists():
                                f.pop("uuid", None)
                            if Series.objects.filter(pk=f["id"]).exists():
                                f.pop("id")
                            donor = Series(**f)
                            donor.save(force_insert=True)
                            Series.objects.filter(pk=donor.pk).update(created_at=f.get("created_at"), updated_at=f.get("updated_at"))
                            M3USeriesRelation.objects.filter(id__in=rel_ids).update(series=donor)
                            st["restored"] += 1
                        _split_series_episodes(keep)  # each episode stream back to its copy's series
                        if not mark:
                            cp.pop(MARK, None)
                        else:
                            cp[MARK] = mark
                        Series.objects.filter(pk=pk).update(custom_properties=cp or None)
                    st["reverted"] += 1
                except IntegrityError as exc:
                    st["failed"] += 1
                    log.warning("Revert unify of series %s failed: %s", pk, exc)
                if st["processed"] % 50 == 0:
                    self.state.write(st)
        finally:
            _release_db_connections()
        return self._finish(st, log, "Revert unify", "Clean Titles: unify reverted")

    def _finish(self, st, log, label, title, notify=True):
        st["running"] = False
        st["finished"] = time.time()
        self.state.write(st)
        self._clear_stop()
        summary = self._describe(st)
        log.info("%s finished: %s", label, summary.replace("\n", " | "))
        if notify:
            self._notify(summary, st.get("stopped") or st.get("failed"), title=title)
        return {"status": "ok", "message": summary, "stopped": bool(st.get("stopped"))}

    # --- streaming categories ------------------------------------------------------------
    # Providers spread one service over many categories ("NETFLIX MOVIES", "|EN| NETFLIX",
    # "NETFLIX MOVIES 4K ..."). A title's category is stored on each provider's relation
    # to it, so grouping re-points those relations at one shared category per group.
    # Group categories are linked to the built-in "custom" account, which is never VOD
    # scanned: Dispatcharr's VODs page then lists them, and a refresh's cleanup (which
    # deletes categories its provider no longer lists) never removes them, so their ids
    # stay stable for players. Every VOD scan puts titles back in the provider's category,
    # so grouping also runs after each scan. Only the category reference changes, never
    # streams. The provider category of every moved relation is kept for the revert.

    GROUPS_FILE = "category_groups.json"
    CATCH_ALL = "Other"  # never a category: its titles go to a service or the fallback

    @staticmethod
    def _default(field_id):
        return next((f.get("default") for f in _MANIFEST["fields"] if f["id"] == field_id), None)

    @staticmethod
    def _norm(s):
        import unicodedata

        # NFKC turns the providers' superscript tags ("⁴ᴷ ³⁸⁴⁰ᴾ") into plain "4K 3840P".
        return " ".join(unicodedata.normalize("NFKC", s or "").casefold().split())

    @staticmethod
    def _category_map():
        path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "category_map.txt")
        with open(path, encoding="utf-8") as f:
            return f.read()

    def _parse_groups(self, text):
        """[movies]/[series] sections of 'Group name = pattern, pattern' lines.
        Patterns ignore case and spacing; * matches anything. First matching line wins."""
        rules, errors, section = {"movie": [], "series": []}, [], None
        for n, raw in enumerate((text or "").splitlines(), 1):
            line = raw.split("#", 1)[0].strip()
            if not line:
                continue
            low = line.lower().replace(" ", "")
            if low in ("[movies]", "[movie]"):
                section = "movie"
                continue
            if low in ("[series]", "[shows]"):
                section = "series"
                continue
            name, _, pats = line.partition("=")
            pats = [self._norm(p).replace("[", "[[]") for p in pats.split(",") if p.strip()]
            if section is None or not name.strip() or not pats:
                errors.append(f"line {n}: {raw.strip()}")
                continue
            rules[section].append((name.strip(), pats))
        return rules, errors

    def _group_of(self, name, rules):
        import fnmatch

        n = self._norm(name)
        for target, pats in rules:
            if any(fnmatch.fnmatchcase(n, p) for p in pats):
                return target
        return None

    def _source_group(self, name, rules, keep):
        """What a provider category sorts as: its line in the map, else the catch-all, so a
        category the map doesn't know yet can't stay as a category. None leaves it alone."""
        target = self._group_of(name, rules) or self.CATCH_ALL
        return None if name in keep or name == target else target

    def _groups_data(self, data=None):
        path = os.path.join(self.state.dir, self.GROUPS_FILE)
        if data is not None:
            with open(path + ".tmp", "w", encoding="utf-8") as f:
                json.dump(data, f)
            os.replace(path + ".tmp", path)
            return data
        try:
            with open(path, encoding="utf-8") as f:
                data = json.load(f)
        except (OSError, ValueError):
            data = {}
        data.setdefault("created", {})
        data.setdefault("orig", {})
        return data

    _GROUP_TYPES = (("movie", "M3UMovieRelation", "movie_id"), ("series", "M3USeriesRelation", "series_id"))

    PLATFORM_CACHE = "platforms.json"
    PLATFORM_TTL = 30 * 86400  # services change their catalogue: look titles up again after ~a month

    # Last-resort services: only chosen when no other listed service streams the title
    # (a Starz original that also streams on Netflix goes to Netflix), and titles
    # filed under them by a provider are still looked up. "Premium Cable" is the providers'
    # mixed Showtime/Starz/AMC+/MGM+/OSN+ group; it keeps what TMDB can't place.
    SOFT_PLATFORMS = {"Starz", "AMC+", "MGM+", "Premium Cable"}
    SEARCH_CACHE = "title_search.json"
    _SEARCH_TAIL = __import__("re").compile(r"\s*\(Movie Version\)", __import__("re").I)
    KIDS_CACHE = "kids_ratings.json"
    TEEN_ABROAD = {"GB": {"12", "12A", "15", "18"}, "AU": {"M", "MA15+", "MA 15+", "R18+", "R 18+"},
                   "DE": {"12", "16", "18"}, "FR": {"12", "16", "18"}, "BR": {"12", "14", "16", "18"},
                   "CA": {"14+", "18+"}, "NL": {"12", "14", "16", "18"}}
    KIDS_GENRES = {10751, 10762}  # TMDB's Family and Kids
    MATURE_RATINGS = {"TV-14", "TV-MA", "PG-13", "R", "NC-17"}
    YOUNG_RATINGS = {"TV-Y", "TV-Y7", "TV-Y7-FV", "TV-G", "TV-PG", "G", "PG"}
    PRIME_FREE = "amazon prime video free with ads"  # TMDB's free tier, not its "Amazon Prime Video with Ads" plan

    @classmethod
    def _platform_name(cls, group, order):
        """The streaming service a group firmly stands for ('Netflix Kids' -> 'Netflix'), else None."""
        if not group:
            return None
        g = group[:-5].strip() if group.casefold().endswith(" kids") else group
        return g if g in order and g not in cls.SOFT_PLATFORMS else None

    @staticmethod
    def _map_service(name):
        """TMDB network/provider name -> service group. Brand channels sold through Amazon,
        Apple or Roku ('Paramount+ Amazon Channel') count as the brand."""
        n = " ".join((name or "").casefold().split())
        for suffix in (" amazon channel", " apple tv channel", " roku premium channel", " roku channel"):
            if n.endswith(suffix):  # a brand's channel resold by Amazon/Apple/Roku counts as the brand
                n = n[: -len(suffix)].strip()
                break
        if "paramount+" in n or "paramount plus" in n or "showtime" in n:  # not "Paramount Network" (cable)
            return "Paramount+"
        if "peacock" in n:
            return "Peacock"
        if "disney" in n:
            return "Disney+"
        if "hulu" in n:
            return "Hulu"
        if "hbo" in n or n == "max" or n.startswith("max "):
            return "HBO Max"
        if "starz" in n:
            return "Starz"
        if "amc+" in n or "amc plus" in n or n == "amc":  # AMC's originals stream on AMC+
            return "AMC+"
        if "mgm" in n or "epix" in n:  # Epix became MGM+
            return "MGM+"
        if "discovery" in n:
            return "Discovery+"
        if "netflix" in n:
            return "Netflix"
        if n in ("apple tv", "apple tv+", "apple tv plus"):  # renamed from Apple TV+ to Apple TV
            return "Apple TV+"
        if "prime video" in n or n == "amazon" or "mx player" in n:
            return "Prime Video"
        return None

    # The other services TMDB lists, offered in the service list. Variants of one service
    # share a key; live-TV bundles and cable-login channel apps are not catalogues.
    _EXTRA_ALIASES = {
        "hallmarktv": "Hallmark+", "hallmark+": "Hallmark+", "hallmarkplus": "Hallmark+",
        "pureflix": "Great American Pure Flix", "greatamericanpureflix": "Great American Pure Flix",
        "acorntv": "Acorn TV", "britbox": "BritBox", "crunchyroll": "Crunchyroll", "hidive": "HIDIVE",
        "historyvault": "HISTORY Vault", "curiositystream": "CuriosityStream",
        "mzchoice": "MHz Choice", "mhzchoice": "MHz Choice",
        "pbs": "PBS", "pbsmasterpiece": "PBS", "pbsdocumentaries": "PBS", "pbsliving": "PBS", "pbskids": "PBS",
        "thirteen": "PBS", "weta+": "PBS", "kqed": "PBS",
        "plex": "Plex", "plexchannel": "Plex", "tubitv": "Tubi", "tubi": "Tubi", "therokuchannel": "The Roku Channel",
        "fandangoathomefree": "Fandango at Home", "fandangoathome": "Fandango at Home",
        "youtube": "YouTube", "youtubefree": "YouTube", "youtubepremium": "YouTube",
        "justwatchtvplus": "JustWatch TV", "justwatchtvfree": "JustWatch TV", "vix": "ViX", "vixpremium": "ViX",
        "shoutfactory": "Shout! Factory TV", "shoutfactorytv": "Shout! Factory TV", "mubi": "MUBI",
        "allblk": "ALLBLK", "indieflix": "IndieFlix", "indieflixshorts": "IndieFlix", "midnightpulp": "Midnight Pulp",
        "lifetimemovieclub": "Lifetime Movie Club", "cineverse": "Cineverse", "fandor": "Fandor",
        "filmmovementplus": "Film Movement Plus", "kocowa": "Kocowa", "arrow": "ARROW",
    }
    _EXTRA_BLOCK = {
        "fubotv", "philo", "youtubetv", "spectrumondemand", "slingtv", "directv", "directvstream", "xfinitystream",
        "tcm", "history", "ae", "usanetwork", "oxygen", "trutv", "tbs", "tnt", "vh1", "lifetime", "nbc", "abc",
        "cbs", "fox", "adultswim", "bravo", "syfy", "freeform", "fxnow", "comedycentral", "mtv", "bet", "hgtv",
        "tlc", "amc", "vicetv", "foodnetwork", "discoverygo", "nickelodeon", "cartoonnetwork",
    }

    # Pay-per-title stores: TMDB lists them as providers, but only subscription and free
    # listings decide a title's service, so picking one would do nothing.
    _STORES = {"amazonvideo", "appletvstore", "googleplaymovies", "justwatchtvstore", "fandango"}
    SERVICE_CACHE = "region_services.json"
    SERVICE_TTL = 30 * 86400

    def _service_names(self, results, region):
        """Service names from TMDB's provider lists, most popular first. One entry per
        service, named as the order setting needs them."""
        import re

        best = {}
        for row in results:
            raw = row.get("provider_name")
            name = self._map_service(raw) or self._canon(raw)[1]
            key = re.sub(r"[^a-z0-9+]", "", (name or "").casefold())
            if not key or key in self._STORES:
                continue
            rank = (row.get("display_priorities") or {}).get(region, row.get("display_priority", 9999))
            if key not in best or rank < best[key][0]:
                best[key] = (rank, name)
        return [name for _, name in sorted(best.values(), key=lambda item: (item[0], item[1].casefold()))]

    @staticmethod
    def _fetch_services(key, region):
        """TMDB's provider rows for a region, movies and series together."""
        import requests

        params, headers = {"watch_region": region}, {"Accept": "application/json"}
        if key.startswith("eyJ"):
            headers["Authorization"] = f"Bearer {key}"
        else:
            params["api_key"] = key
        rows = []
        for kind in ("movie", "tv"):
            reply = requests.get(f"{TMDB}/watch/providers/{kind}", params=params, headers=headers, timeout=5)
            reply.raise_for_status()
            rows += reply.json().get("results") or []
        return rows

    def _region_services(self, settings):
        """The region's services, from TMDB at most once a month per region. Runs while the
        plugin loads, so any failure just leaves the last list, or none."""
        region = (settings.get("platform_region") or self._default("platform_region") or "US").strip().upper()
        path = os.path.join(self.state.dir, self.SERVICE_CACHE)
        try:
            with open(path, encoding="utf-8") as f:
                cache = json.load(f)
        except (OSError, ValueError):
            cache = {}
        entry = cache.get(region) or {}
        key = (settings.get("tmdb_api_key") or "").strip()
        if not key or time.time() - entry.get("at", 0) < self.SERVICE_TTL:
            return entry.get("names") or []
        try:
            names = self._service_names(self._fetch_services(key, region), region)
            cache[region] = {"at": time.time(), "names": names}
            tmp = f"{path}.{os.getpid()}.{threading.get_ident()}.tmp"  # loads can overlap
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(cache, f)
            os.replace(tmp, path)
            return names
        except Exception as e:  # the message can hold the request URL, and with it the API key
            logging.getLogger(LOGGER_NAME).warning("Could not list streaming services: %s", type(e).__name__)
            return entry.get("names") or []

    def _canon(self, raw):
        """(key, display name) of a service TMDB lists that isn't one of the named ones, else (None, None)."""
        import re

        memo = self.__dict__.setdefault("_canon_memo", {})
        if raw in memo:
            return memo[raw]
        memo[raw] = (None, None)
        if not raw or self._map_service(raw):
            return None, None
        full = re.sub(r"[^a-z0-9+]", "", raw.casefold())
        if full in self._EXTRA_ALIASES:  # e.g. "The Roku Channel" is a service, not a resale suffix
            memo[raw] = (full, self._EXTRA_ALIASES[full])
            return memo[raw]
        name = re.sub(r"\s+(amazon channel|apple tv channel|roku premium channel|roku channel)\s*$", "",
                      " ".join(raw.split()), flags=re.I).strip()
        key = re.sub(r"[^a-z0-9+]", "", name.casefold())
        if not key or key in self._EXTRA_BLOCK:
            return None, None
        memo[raw] = (key, self._EXTRA_ALIASES.get(key, name))
        return memo[raw]

    def _service_key(self, raw):
        """One spelling-proof key per service, so TMDB's names match the selected ones."""
        import re

        memo = self.__dict__.setdefault("_key_memo", {})
        if raw not in memo:
            name = self._map_service(raw) or self._canon(raw)[1] or raw or ""
            memo[raw] = re.sub(r"[^a-z0-9+]", "", name.casefold())
        return memo[raw]

    def _pick_platform(self, networks, flatrate, order, free=()):
        """The selected service a title belongs to, else "". Only selected services count,
        and the first one selected wins, paid or free, except that a title free with ads on
        Prime Video goes there, even if a service higher in the order has it too."""
        nets = [self._map_service(n) for n in networks]
        for p in nets:  # a series' original network decides first (a Paramount+ original -> Paramount+)
            if p in order and p not in self.SOFT_PLATFORMS:
                return p
        if "Prime Video" in order and any(" ".join(x.casefold().split()) == self.PRIME_FREE for x in free):
            return "Prime Video"
        found = {self._service_key(x) for x in (*flatrate, *free)} | {self._service_key(n) for n in nets if n}
        listed = [p for p in order if self._service_key(p) in found]  # a Starz original on Netflix -> Netflix
        return next((p for p in listed if p not in self.SOFT_PLATFORMS), next(iter(listed), ""))

    @staticmethod
    def _watch(session, key, kind, tmdb_id, region, limiter):
        """(networks, subscription, free and rent/buy services in region) for a title, or None if
        TMDB has no such title."""
        url = f"{TMDB}/{'movie' if kind == 'movie' else 'tv'}/{tmdb_id}"
        params = {"append_to_response": "watch/providers"}
        headers = {"Accept": "application/json"}
        if key.startswith("eyJ"):
            headers["Authorization"] = f"Bearer {key}"
        else:
            params["api_key"] = key
        for attempt in range(4):
            limiter.wait()
            r = session.get(url, params=params, headers=headers, timeout=15)
            if r.status_code == 429:
                time.sleep(float(r.headers.get("Retry-After", 2)) + attempt)
                continue
            if r.status_code == 404:
                return None
            if r.status_code == 401:
                raise PermissionError("TMDB rejected the API key (401).")
            r.raise_for_status()
            d = r.json()
            prov = (((d.get("watch/providers") or {}).get("results") or {}).get(region) or {})
            return ([n.get("name", "") for n in d.get("networks") or []],
                    [x.get("provider_name", "") for x in prov.get("flatrate") or []],
                    [x.get("provider_name", "") for x in (prov.get("free") or []) + (prov.get("ads") or [])],
                    sorted({x.get("provider_name", "") for x in (prov.get("rent") or []) + (prov.get("buy") or [])}))
        raise RuntimeError("TMDB kept rate-limiting (429).")

    @staticmethod
    def _store_only(entry):
        """True for a cached answer listing a title for rent or sale and nowhere else, not even
        on a subscription or free service that isn't selected."""
        return bool(entry) and len(entry) >= 6 and bool(entry[5]) and not entry[3] and not entry[4]

    def _platforms_for(self, ctype, title_ids, settings, order, st, log, want_stores=False):
        """({title id: service}, {title id: TMDB id}, title ids only rented or sold) for
        these titles, from the cache or TMDB. want_stores looks up titles with no selected
        service again if their cached answer is from before store listings were kept."""
        import requests
        from apps.vod.models import Movie, Series

        if not title_ids:
            return {}, {}, set()
        model = Movie if ctype == "movie" else Series
        region = (settings.get("platform_region") or self._default("platform_region") or "US").strip().upper()
        key = (settings.get("tmdb_api_key") or "").strip()
        path = os.path.join(self.state.dir, self.PLATFORM_CACHE)
        try:
            with open(path, encoding="utf-8") as f:
                cache = json.load(f)
        except (OSError, ValueError):
            cache = {}

        def save():
            with open(path + ".tmp", "w", encoding="utf-8") as f:
                json.dump(cache, f)
            os.replace(path + ".tmp", path)

        ids = list(title_ids)
        tmdb_of = {}
        for i in range(0, len(ids), 5000):
            tmdb_of.update((pk, t) for pk, t in model.objects.filter(id__in=ids[i:i + 5000])
                           .exclude(tmdb_id__isnull=True).exclude(tmdb_id="").values_list("id", "tmdb_id"))
        now = time.time()
        ck = lambda t: f"{ctype}:{region}:{t}"  # noqa: E731
        for t in set(tmdb_of.values()):  # re-decide from TMDB's stored answer (rules or order may have changed)
            e = cache.get(ck(t))
            if e and len(e) >= 5:
                pass  # re-decided below, once every answer is in
            elif e and (e[0] in self.SOFT_PLATFORMS or not e[0]):
                cache.pop(ck(t))  # no service yet, and TMDB's full answer wasn't kept: ask again

        def stale(t):
            e = cache.get(ck(t)) or [None, 0]
            if now - e[1] > self.PLATFORM_TTL + (int(t) % 7 if str(t).isdigit() else 0) * 86400:
                return True
            if len(e) < 5:  # from before TMDB's full answer was kept: it can't be re-decided
                return True
            return want_stores and len(e) == 5 and not self._pick_platform(e[2], e[3], order, e[4])

        todo = sorted({t for t in tmdb_of.values() if stale(t)})
        pst = st.setdefault("platform", {"looked_up": 0, "to_look_up": 0, "errors": 0})
        pst["to_look_up"] += len(todo)
        if todo and not key:
            pst["no_key"] = True
            todo = []
        if todo:
            limiter = _RateLimiter(settings.get("requests_per_second") or 20)
            session = requests.Session()
            log.info("Looking up streaming services of %d %s on TMDB", len(todo), ctype)
            try:
                with ThreadPoolExecutor(max_workers=8) as pool:
                    futures = {pool.submit(self._watch, session, key, ctype, t, region, limiter): t for t in todo}
                    for fut in as_completed(futures):
                        t = futures[fut]
                        pst["looked_up"] += 1
                        try:
                            res = fut.result()
                            res = res or ([], [], [], [])
                            cache[ck(t)] = [self._pick_platform(res[0], res[1], order, res[2]), time.time(), *res]
                        except PermissionError as exc:
                            pst["error"] = str(exc)
                        except Exception as exc:  # noqa: BLE001 - counted; looked up again next time
                            pst["errors"] += 1
                            if pst["errors"] <= 3:
                                log.warning("Streaming lookup %s %s failed: %s", ctype, t, str(exc).replace(key, "***"))
                        if pst.get("error") or self.state.has(self.state.stop_path):
                            st["stopped"] = st["stopped"] or self.state.has(self.state.stop_path)
                            for f in futures:
                                f.cancel()
                            break
                        if pst["looked_up"] % 200 == 0:
                            self.state.write(st)
                            save()
            finally:
                save()
        entries = [cache[ck(t)] for t in set(tmdb_of.values()) if len(cache.get(ck(t)) or []) >= 5]
        for e in entries:
            e[0] = self._pick_platform(e[2], e[3], order, e[4])
        in_store = {pk for pk, t in tmdb_of.items() if self._store_only(cache.get(ck(t)))}
        return ({pk: cache[ck(t)][0] for pk, t in tmdb_of.items() if (cache.get(ck(t)) or [""])[0]},
                tmdb_of, in_store)

    @classmethod
    def _is_mature(cls, kind, d):
        """True if TMDB's answer shows a title for older viewers: a teen or adult US rating and
        no Kids or Family genre, or for a series, teen ratings in three or more other countries
        (a TV-PG Family show on TMDB can still be rated 12 in the UK, France and Germany).
        A title with neither stays with its provider's label."""
        if kind != "movie":
            rows = (d.get("content_ratings") or {}).get("results") or []
            if len({r.get("iso_3166_1") for r in rows
                    if r.get("rating") in cls.TEEN_ABROAD.get(r.get("iso_3166_1"), ())}) >= 3:
                return True
        if any(g.get("id") in cls.KIDS_GENRES for g in d.get("genres") or []):
            return False
        if kind == "movie":
            ratings = {c.get("certification") for r in (d.get("release_dates") or {}).get("results") or []
                       if r.get("iso_3166_1") == "US" for c in r.get("release_dates") or []}
        else:
            ratings = {r.get("rating") for r in (d.get("content_ratings") or {}).get("results") or []
                       if r.get("iso_3166_1") == "US"}
        return bool(ratings & cls.MATURE_RATINGS) and not ratings & cls.YOUNG_RATINGS

    @classmethod
    def _mature_info(cls, session, key, kind, tmdb_id, limiter):
        """Whether TMDB shows this title is for older viewers. False if TMDB has no such title."""
        url = f"{TMDB}/{'movie' if kind == 'movie' else 'tv'}/{str(tmdb_id).strip('/')}"
        params = {"append_to_response": "release_dates" if kind == "movie" else "content_ratings"}
        headers = {"Accept": "application/json"}
        if key.startswith("eyJ"):
            headers["Authorization"] = f"Bearer {key}"
        else:
            params["api_key"] = key
        for attempt in range(4):
            limiter.wait()
            r = session.get(url, params=params, headers=headers, timeout=15)
            if r.status_code == 429:
                time.sleep(float(r.headers.get("Retry-After", 2)) + attempt)
                continue
            if r.status_code == 404:
                return False
            if r.status_code == 401:
                raise PermissionError("TMDB rejected the API key (401).")
            r.raise_for_status()
            return cls._is_mature(kind, r.json())
        raise RuntimeError("TMDB kept rate-limiting (429).")

    def _mature_titles(self, ctype, title_ids, settings, st, log):
        """Those of these titles, all in a provider's kids category, that aren't for kids. A title
        that can't be looked up stays in the kids category."""
        import requests
        from apps.vod.models import Movie, Series

        if not title_ids:
            return set()
        model = Movie if ctype == "movie" else Series
        path = os.path.join(self.state.dir, self.KIDS_CACHE)
        try:
            with open(path, encoding="utf-8") as f:
                cache = json.load(f)
        except (OSError, ValueError):
            cache = {}
        ids = list(title_ids)
        tmdb_of = {}
        for i in range(0, len(ids), 5000):
            tmdb_of.update((pk, t) for pk, t in model.objects.filter(id__in=ids[i:i + 5000])
                           .exclude(tmdb_id__isnull=True).exclude(tmdb_id="").values_list("id", "tmdb_id"))
        now = time.time()
        ck = lambda t: f"{ctype}:{t}"  # noqa: E731
        todo = sorted({t for t in tmdb_of.values() if now - (cache.get(ck(t)) or [False, 0])[1] > self.PLATFORM_TTL})
        key = (settings.get("tmdb_api_key") or "").strip()
        pst = st.setdefault("platform", {"looked_up": 0, "to_look_up": 0, "errors": 0})
        if todo and key:
            pst["to_look_up"] += len(todo)
            limiter = _RateLimiter(settings.get("requests_per_second") or 20)
            session = requests.Session()
            log.info("Looking up the ratings of %d %s in kids categories on TMDB", len(todo), ctype)
            try:
                with ThreadPoolExecutor(max_workers=8) as pool:
                    futures = {pool.submit(self._mature_info, session, key, ctype, t, limiter): t for t in todo}
                    for fut in as_completed(futures):
                        pst["looked_up"] += 1
                        try:
                            cache[ck(futures[fut])] = [fut.result(), time.time()]
                        except PermissionError as exc:
                            pst["error"] = str(exc)
                        except Exception as exc:  # noqa: BLE001 - counted; looked up again next time
                            pst["errors"] += 1
                            if pst["errors"] <= 3:
                                log.warning("Rating lookup %s %s failed: %s", ctype, futures[fut], str(exc).replace(key, "***"))
                        stopped = self.state.has(self.state.stop_path)
                        if pst.get("error") or stopped:
                            st["stopped"] = st["stopped"] or stopped
                            for f in futures:
                                f.cancel()
                            break
            finally:
                with open(path + ".tmp", "w", encoding="utf-8") as f:
                    json.dump(cache, f)
                os.replace(path + ".tmp", path)
        return {pk for pk, t in tmdb_of.items() if (cache.get(ck(t)) or [False])[0]}

    def _now_playing(self, settings, log):
        """TMDB ids of the movies TMDB lists as now playing in the region's cinemas (cached 12 h)."""
        import requests

        region = (settings.get("platform_region") or self._default("platform_region") or "US").strip().upper()
        path = os.path.join(self.state.dir, "now_playing.json")
        try:
            with open(path, encoding="utf-8") as f:
                c = json.load(f)
        except (OSError, ValueError):
            c = {}
        if c.get("region") == region and time.time() - c.get("at", 0) < 12 * 3600:
            return set(c.get("ids") or [])
        key = (settings.get("tmdb_api_key") or "").strip()
        if not key:
            return set(c.get("ids") or [])
        params, headers = {"region": region}, {"Accept": "application/json"}
        if key.startswith("eyJ"):
            headers["Authorization"] = f"Bearer {key}"
        else:
            params["api_key"] = key
        ids, page, pages = set(), 1, 1
        try:
            with requests.Session() as session:
                while page <= min(pages, 40):
                    r = session.get(f"{TMDB}/movie/now_playing", params={**params, "page": page}, headers=headers, timeout=15)
                    if r.status_code == 429:
                        time.sleep(float(r.headers.get("Retry-After", 2)))
                        continue
                    r.raise_for_status()
                    d = r.json()
                    ids.update(str(x["id"]) for x in d.get("results") or [])
                    pages = int(d.get("total_pages") or 1)
                    page += 1
        except Exception as exc:  # noqa: BLE001 - keep the last list
            log.warning("Could not fetch the movies in theaters: %s", str(exc).replace(key, "***"))
            return set(c.get("ids") or [])
        with open(path + ".tmp", "w", encoding="utf-8") as f:
            json.dump({"region": region, "at": time.time(), "ids": sorted(ids)}, f)
        os.replace(path + ".tmp", path)
        return ids

    def _group_categories(self, settings, notify=True):
        import logging
        from collections import Counter, defaultdict

        from django.db import transaction
        from django.db.models import Count
        from apps.m3u.models import M3UAccount
        from apps.vod import models as vm

        log = logging.getLogger(LOGGER_NAME)
        dry = bool(settings.get("dry_run", True))
        rules, errors = self._parse_groups(self._category_map())
        saved = settings.get("platform_order")
        order = _service_list(self._default("platform_order") if saved is None else saved)
        fallback = lambda k: (settings.get(k) if settings.get(k) is not None else self._default(k) or "").strip()  # noqa: E731
        theaters = fallback("theaters_group")
        rent_buy = fallback("rent_buy_group")
        unmatched = (settings.get("unmatched_group") or "").strip() or self._default("unmatched_group")
        now_playing = self._now_playing(settings, log) if theaters else set()
        st = {"running": True, "action": "group_categories", "dry_run": dry, "started": time.time(),
              "errors": errors[:5], "types": {}, "stopped": False}
        if not order:
            st.update(running=False, finished=time.time(), off=True)
            self.state.write(st)
            return {"status": "ok", "message": self._describe(st)}
        self._clear_stop()
        self.state.write(st)
        holder = M3UAccount.objects.filter(locked=True, account_type="STD").order_by("id").first()
        data = self._groups_data()
        try:
            for ctype, rel_name, fk in self._GROUP_TYPES:
                Rel = getattr(vm, rel_name)
                created = {n: i for n, i in data["created"].get(ctype, {}).items()
                           if vm.VODCategory.objects.filter(id=i).exists()}
                orig = {int(k): v for k, v in data["orig"].get(ctype, {}).items()}
                ours = set(created.values())
                # Existing categories used as a group (Dispatcharr's own "Uncategorized"): moved
                # titles are tracked there too, but the category itself is never removed.
                used = {n: i for n, i in data.setdefault("used", {}).get(ctype, {}).items()
                        if vm.VODCategory.objects.filter(id=i).exists()}
                cats = {c.id: c.name for c in vm.VODCategory.objects.filter(category_type=ctype).exclude(id__in=ours)}
                keep = {unmatched, theaters, rent_buy, *order}
                src_target = {}
                for cid, cname in cats.items():
                    t = self._source_group(cname, rules[ctype], keep)
                    if t:
                        src_target[cid] = t

                def target_id(t):
                    if t in created:
                        return created[t]
                    c = vm.VODCategory.objects.filter(name=t, category_type=ctype).first()
                    if c is not None:
                        used[t] = c.id  # an existing category of that exact name: use it
                        return c.id
                    if dry:
                        return ("new", t)
                    c = vm.VODCategory.objects.create(name=t, category_type=ctype)
                    created[t] = c.id
                    ours.add(c.id)
                    return c.id

                moves, keep_orig, moved_titles = defaultdict(list), {}, set()
                # Every relation that belongs to a group: (id, current category, title, provider category).
                rows = []
                for rid, cur, title in (Rel.objects.filter(category_id__in=ours | set(used.values()))
                                        .values_list("id", "category_id", fk)):
                    o = orig.get(rid)
                    if o is None or o not in cats:
                        if o is not None:
                            keep_orig[rid] = o
                        continue  # provider category unknown or gone: leave it; the next scan resets it
                    rows.append((rid, cur, title, o))
                for src in src_target:
                    rows.extend((rid, src, title, src)
                                for rid, title in Rel.objects.filter(category_id=src).values_list("id", fk))

                # Titles in a genre or catch-all group go to their streaming service: the one a
                # provider already files them under (a service group), else the one TMDB names.
                platform_of = {}
                for _rid, _cur, title, o in rows:
                    p = self._platform_name(src_target.get(o), order)
                    if p:
                        platform_of.setdefault(title, p)
                need = {title for _rid, _cur, title, o in rows
                        if src_target.get(o) and not self._platform_name(src_target[o], order)
                        and title not in platform_of}
                found, tmdb_of, in_store = self._platforms_for(ctype, need, settings, order, st, log, want_stores=bool(rent_buy))
                platform_of.update(found)
                mature = self._mature_titles(ctype, {title for _rid, _cur, title, o in rows
                                                     if "kids" in (src_target.get(o) or "").casefold()},
                                             settings, st, log)
                rule_names = {t for t, _ in rules[ctype]}
                sorted_titles, theater_titles, rent_titles, unmatched_titles = set(), set(), set(), set()

                for rid, cur, title, o in rows:
                    t = src_target.get(o)  # None: its rule is gone, back to the provider category
                    if t and not self._platform_name(t, order):
                        p = platform_of.get(title)
                        if p:
                            p = f"{p} Kids" if "kids" in t.casefold() and f"{p} Kids" in rule_names else p
                            if p != t:
                                sorted_titles.add(title)
                        elif theaters and ctype == "movie" and str(tmdb_of.get(title)) in now_playing:
                            p = theaters  # still in cinemas, not streaming anywhere yet
                            theater_titles.add(title)
                        elif rent_buy and title in in_store:
                            p = rent_buy  # only for rent or sale: on no subscription or free service
                            rent_titles.add(title)
                        else:
                            p = unmatched  # on none of the selected services (or not on TMDB at all)
                            unmatched_titles.add(title)
                        t = p or t
                    if t and title in mature and t.casefold().endswith(" kids") and self._platform_name(t, order):
                        t = t[:-5].strip()  # a provider's kids category, but not a kids title
                    want = target_id(t) if t else o
                    if t:
                        keep_orig[rid] = o
                    if want != cur:
                        moves[want].append(rid)
                        moved_titles.add(title)

                counts = Counter(dict(Rel.objects.exclude(category_id=None).values_list("category_id")
                                      .annotate(n=Count("id"))))
                before = sum(1 for n in counts.values() if n)
                after_counts = Counter(counts)
                cur_of = dict(Rel.objects.filter(id__in=[r for ids in moves.values() for r in ids])
                              .values_list("id", "category_id")) if moves else {}
                for want, ids in moves.items():
                    for rid in ids:
                        after_counts[cur_of.get(rid)] -= 1
                        after_counts[want] += 1
                after = sum(1 for k, n in after_counts.items() if n > 0 and k is not None)

                if not dry:
                    with transaction.atomic():
                        for want, ids in moves.items():
                            for i in range(0, len(ids), 2000):
                                Rel.objects.filter(id__in=ids[i:i + 2000]).update(category_id=want)
                        if holder is not None:
                            for cid in created.values():
                                vm.M3UVODCategoryRelation.objects.get_or_create(
                                    m3u_account=holder, category_id=cid,
                                    defaults={"enabled": True, "custom_properties": {}})
                        # A group left empty (rule removed, or nothing in it now) is dropped.
                        for name, cid in list(created.items()):
                            if not Rel.objects.filter(category_id=cid).exists():
                                vm.VODCategory.objects.filter(id=cid).delete()
                                del created[name]
                    data["created"][ctype] = created
                    data["used"][ctype] = used
                    data["orig"][ctype] = {str(k): v for k, v in keep_orig.items()}
                    self._groups_data(data)
                st["types"][ctype] = {"before": before, "after": after, "titles": len(moved_titles),
                                      "groups": len({t for t in src_target.values()}),
                                      "sorted": len(sorted_titles), "theaters": len(theater_titles), "rent_buy": len(rent_titles),
                                      "unmatched": len(unmatched_titles)}
                self.state.write(st)
        except Exception as exc:  # noqa: BLE001
            log.exception("Streaming categories failed")
            st["failed"] = str(exc)
        finally:
            _release_db_connections()
        st["running"] = False
        st["finished"] = time.time()
        self.state.write(st)
        summary = self._describe(st)
        log.info("Streaming categories finished: %s", summary.replace("\n", " | "))
        if notify:
            self._notify(summary, bool(st.get("failed")),
                         title="Clean Titles: streaming categories applied" if not dry else "Clean Titles: streaming categories (dry run)")
        return {"status": "ok", "message": summary}

    # --- language filter ------------------------------------------------------------
    # Dispatcharr can't hide a title, so the filter deletes it, and every VOD scan brings back
    # what the provider still lists: it runs again after each scan. TMDB knows a title's
    # original and spoken languages but not the dubs in a provider's file, so anime is kept
    # on request. Unknown stays: a title is only removed when TMDB clearly says so.

    LANG_CACHE = "languages.json"
    LANG_REPORT = "language_report.txt"
    LANG_TTL = 90 * 86400
    LANG_MAX_SHARE = 0.4  # more than this of a catalogue looks like a wrong setting: refuse
    ANIMATION_GENRE = 16
    _ANIME_CATEGORY = __import__("re").compile(r"anime|animi|manga|crunchyroll", __import__("re").I)

    @classmethod
    def _language_verdict(cls, info, lang, keep_anime):
        """'keep', 'unknown', 'anime' or 'remove' for [original, spoken, animation, crunchyroll]."""
        if not info or info[0] in ("", "xx", None):  # xx: TMDB's "no language"
            return "unknown"
        original, spoken, animation, crunchyroll = info[:4]
        if original == lang or lang in spoken:
            return "keep"
        if keep_anime and (crunchyroll or (original == "ja" and animation)):
            return "anime"
        return "remove"

    @classmethod
    def _language_info(cls, session, key, kind, tmdb_id, limiter):
        """[original language, spoken languages, is animation, on Crunchyroll in any region]."""
        url = f"{TMDB}/{'movie' if kind == 'movie' else 'tv'}/{str(tmdb_id).strip('/')}"
        params = {"append_to_response": "watch/providers"}
        headers = {"Accept": "application/json"}
        if key.startswith("eyJ"):
            headers["Authorization"] = f"Bearer {key}"
        else:
            params["api_key"] = key
        for attempt in range(4):
            limiter.wait()
            r = session.get(url, params=params, headers=headers, timeout=15)
            if r.status_code == 429:
                time.sleep(float(r.headers.get("Retry-After", 2)) + attempt)
                continue
            if r.status_code == 404:
                return ["", [], False, False]
            if r.status_code == 401:
                raise PermissionError("TMDB rejected the API key (401).")
            r.raise_for_status()
            d = r.json()
            names = {x.get("provider_name", "") for region in ((d.get("watch/providers") or {}).get("results") or {}).values()
                     for offers in region.values() if isinstance(offers, list) for x in offers}
            return [d.get("original_language") or "", [x.get("iso_639_1") for x in d.get("spoken_languages") or []],
                    any(g.get("id") == cls.ANIMATION_GENRE for g in d.get("genres") or []),
                    any("crunchyroll" in n.casefold() for n in names)]
        raise RuntimeError("TMDB kept rate-limiting (429).")

    def _language_cache(self, wanted, settings, st, log):
        """{(type, TMDB id): info}, from the cache or TMDB. Failed lookups are left out."""
        import requests

        path = os.path.join(self.state.dir, self.LANG_CACHE)
        try:
            with open(path, encoding="utf-8") as f:
                cache = json.load(f)
        except (OSError, ValueError):
            cache = {}

        def save():
            with open(path + ".tmp", "w", encoding="utf-8") as f:
                json.dump(cache, f)
            os.replace(path + ".tmp", path)

        now = time.time()
        ck = lambda kind, t: f"{kind}:{t}"  # noqa: E731
        todo = sorted(w for w in wanted if now - (cache.get(ck(*w)) or [0] * 5)[4] > self.LANG_TTL)
        key = (settings.get("tmdb_api_key") or "").strip()
        st["to_look_up"] = len(todo)
        if todo and not key:
            st["error"] = "Set the TMDB API key first."
            return None
        if todo:
            limiter = _RateLimiter(settings.get("requests_per_second") or 20)
            session = requests.Session()
            log.info("Looking up the languages of %d titles on TMDB", len(todo))
            try:
                with ThreadPoolExecutor(max_workers=8) as pool:
                    futures = {pool.submit(self._language_info, session, key, kind, t, limiter): (kind, t) for kind, t in todo}
                    for fut in as_completed(futures):
                        st["looked_up"] += 1
                        try:
                            cache[ck(*futures[fut])] = [*fut.result(), time.time()]
                        except PermissionError as exc:
                            st["error"] = str(exc)
                        except Exception as exc:  # noqa: BLE001 - that title is kept; looked up again next time
                            st["errors"] += 1
                            if st["errors"] <= 3:
                                log.warning("Language lookup %s failed: %s", futures[fut], str(exc).replace(key, "***"))
                        stopped = self.state.has(self.state.stop_path)
                        if st.get("error") or stopped:
                            st["stopped"] = stopped
                            for f in futures:
                                f.cancel()
                            break
                        if st["looked_up"] % 200 == 0:
                            self.state.write(st)
                            save()
            finally:
                save()
        return {w: cache[ck(*w)] for w in wanted if ck(*w) in cache}

    def _anime_titles(self, ctype, rel_name, fk):
        """Title ids in an anime category, now or (from the sorting's records) at the provider."""
        from apps.vod import models as vm

        Rel = getattr(vm, rel_name)
        cats = {i for i, n in vm.VODCategory.objects.filter(category_type=ctype).values_list("id", "name")
                if self._ANIME_CATEGORY.search(n or "")}
        titles = set(Rel.objects.filter(category_id__in=cats).values_list(fk, flat=True))
        rids = [int(r) for r, c in self._groups_data()["orig"].get(ctype, {}).items() if c in cats]
        for i in range(0, len(rids), 5000):
            titles.update(Rel.objects.filter(id__in=rids[i:i + 5000]).values_list(fk, flat=True))
        return titles

    @staticmethod
    def _english_titles(rel_name, fk, pks):
        """Of these title ids, those a provider names with an English tag (_english_tagged)."""
        from apps.vod import models as vm

        Rel = getattr(vm, rel_name)
        out = set()
        for i in range(0, len(pks), 2000):
            for pk, cp in Rel.objects.filter(**{f"{fk}__in": pks[i:i + 2000]}).values_list(fk, "custom_properties"):
                if pk not in out and isinstance(cp, dict) and _english_tagged((cp.get("basic_data") or {}).get("name")):
                    out.add(pk)
        return out

    def _language_filter(self, settings, remove=False, notify=True):
        """Reports (or with remove, deletes) titles not in the Title language."""
        import logging
        from collections import Counter

        from django.db import transaction
        from apps.vod import models as vm

        log = logging.getLogger(LOGGER_NAME)
        lang = (settings.get("language") or self._default("language") or "en-US").split("-")[0].strip().lower()
        keep_anime = settings.get("keep_anime", self._default("keep_anime"))
        dry = bool(settings.get("dry_run", True))
        st = {"running": True, "action": "language_filter", "remove": remove, "dry_run": dry, "language": lang,
              "started": time.time(), "types": {}, "looked_up": 0, "to_look_up": 0, "errors": 0, "stopped": False}
        self._clear_stop()
        self.state.write(st)
        try:
            rows = {}
            for ctype, rel_name, fk in self._GROUP_TYPES:
                model = vm.Movie if ctype == "movie" else vm.Series
                rows[ctype] = list(model.objects.exclude(tmdb_id__isnull=True).exclude(tmdb_id="")
                                   .values_list("id", "tmdb_id", "name", "year"))
            wanted = {(ctype, t) for ctype, items in rows.items() for _i, t, _n, _y in items}
            infos = self._language_cache(wanted, settings, st, log)
            if infos is not None and not st.get("error") and not st.get("stopped"):
                gone, report, languages = {}, [], Counter()
                for ctype, rel_name, fk in self._GROUP_TYPES:
                    model = vm.Movie if ctype == "movie" else vm.Series
                    anime_ids = self._anime_titles(ctype, rel_name, fk) if keep_anime else set()
                    tally = Counter()
                    gone[ctype] = []
                    verdicts = [(pk, t, name, year, infos.get((ctype, t))) for pk, t, name, year in rows[ctype]]
                    verdicts = [(*v, self._language_verdict(v[4], lang, keep_anime)) for v in verdicts]
                    doubtful = [v[0] for v in verdicts if v[5] == "remove"]
                    tagged = self._english_titles(rel_name, fk, doubtful) if lang == "en" and doubtful else set()
                    for pk, t, name, year, info, verdict in verdicts:
                        if verdict == "remove" and pk in anime_ids:
                            verdict = "anime"
                        if verdict == "remove" and (pk in tagged or (lang == "en" and _english_tagged(name))):
                            verdict = "tagged"  # the provider calls it English: kept
                        tally[verdict] += 1
                        if verdict == "remove":
                            gone[ctype].append(pk)
                            languages[info[0]] += 1
                            report.append((ctype, info[0], name or "", year or ""))
                    total = model.objects.count()
                    st["types"][ctype] = {"total": total, "matched": tally["remove"], "anime": tally["anime"],
                                          "unknown": tally["unknown"], "tagged": tally["tagged"]}
                    if total and tally["remove"] > total * self.LANG_MAX_SHARE:
                        st["refused"] = (f"Nothing removed: {tally['remove']} of {total} {ctype} titles is more than "
                                         f"{self.LANG_MAX_SHARE:.0%}. Check Title language.")
                path = os.path.join(self.state.dir, self.LANG_REPORT)
                with open(path + ".tmp", "w", encoding="utf-8") as f:
                    f.writelines(f"{c}\t{code}\t{n}\t{y}\n" for c, code, n, y in sorted(report, key=lambda r: tuple(map(str, r))))
                os.replace(path + ".tmp", path)
                st["report"] = path
                st["languages"] = languages.most_common(10)
                st["samples"] = [f"{r[2]} ({r[1]})" for r in report[:: max(1, len(report) // 10)][:10]]
                if remove and not dry and not st.get("refused"):
                    skips = self._language_skips_for(settings)
                    try:
                        for ctype, pks in gone.items():
                            model = vm.Movie if ctype == "movie" else vm.Series
                            for i in range(0, len(pks), 500):
                                with transaction.atomic():
                                    streams = self._streams_of(ctype, pks[i:i + 500])
                                    model.objects.filter(id__in=pks[i:i + 500]).delete()
                                skips[ctype].update(streams)  # only once the delete has committed
                                self.state.write(st)
                    finally:
                        self._save_language_skips(skips)
                    st["skip_list"] = sum(len(skips[c]) for c in ("movie", "series"))
                    st["done"] = True
        except Exception as exc:  # noqa: BLE001
            log.exception("Language filter failed")
            st["failed"] = f"Failed: {exc}"
        finally:
            _release_db_connections()
        st["running"] = False
        st["finished"] = time.time()
        self.state.write(st)
        summary = self._describe(st)
        log.info("Language filter finished: %s", summary.replace("\n", " | "))
        if notify or st.get("refused") or st.get("failed"):
            self._notify(summary, bool(st.get("refused") or st.get("failed")), title="Clean Titles: language filter")
        return {"status": "ok", "message": summary}

    def _language_skips_for(self, settings):
        """The skip list for the current rule (a list made under another rule starts over)."""
        data = _language_skips()
        rule = _language_rule(settings)
        if data.get("rule") != rule:
            data = {}
        return {"rule": rule, "movie": dict(data.get("movie") or {}), "series": dict(data.get("series") or {})}

    def _save_language_skips(self, skips):
        path = os.path.join(self.state.dir, LANG_SKIP)
        with open(path + ".tmp", "w", encoding="utf-8") as f:
            json.dump(skips, f)
        os.replace(path + ".tmp", path)

    def _clear_language_skips(self):
        path = os.path.join(self.state.dir, LANG_SKIP)
        if os.path.exists(path):
            os.remove(path)

    @staticmethod
    def _streams_of(ctype, pks):
        """{"account:stream": [provider name, time]} for the streams of these titles, so the
        next scans skip them instead of adding the titles back with new IDs."""
        from apps.vod import models as vm

        model_name, rel_name, fk, _item_id, rel_id = _SCAN_KINDS[ctype]
        max_length = getattr(vm, model_name)._meta.get_field("name").max_length
        now = int(time.time())
        out = {}
        for account_id, sid, cp in (getattr(vm, rel_name).objects.filter(**{f"{fk}_id__in": pks})
                                    .values_list("m3u_account_id", rel_id, "custom_properties")):
            basic = (cp or {}).get("basic_data") if isinstance(cp, dict) else None
            name = _provider_name((basic or {}).get("name"), max_length)
            if name:
                out[f"{account_id}:{sid}"] = [name, now]
        return out

    def _revert_groups(self):
        import logging
        from collections import defaultdict

        from django.db import transaction
        from apps.vod import models as vm

        log = logging.getLogger(LOGGER_NAME)
        data = self._groups_data()
        st = {"running": True, "action": "revert_groups", "started": time.time(), "reverted": 0, "left": 0, "stopped": False}
        self.state.write(st)
        try:
            for ctype, rel_name, _fk in self._GROUP_TYPES:
                Rel = getattr(vm, rel_name)
                created = data["created"].get(ctype, {})
                orig = {int(k): v for k, v in data["orig"].get(ctype, {}).items()}
                exists = set(vm.VODCategory.objects.filter(id__in=set(orig.values())).values_list("id", flat=True))
                moves = defaultdict(list)
                used = set(data.get("used", {}).get(ctype, {}).values())
                mine = set(created.values())
                for rid, cid in Rel.objects.filter(category_id__in=mine | used).values_list("id", "category_id"):
                    o = orig.get(rid)
                    if o in exists:
                        moves[o].append(rid)
                    elif cid in mine:  # in a plugin group with no known provider category
                        st["left"] += 1
                    # else: a title Dispatcharr itself put in its Uncategorized: not ours, untouched
                with transaction.atomic():
                    for o, ids in moves.items():
                        for i in range(0, len(ids), 2000):
                            st["reverted"] += Rel.objects.filter(id__in=ids[i:i + 2000]).update(category_id=o)
                    for name, cid in list(created.items()):
                        if not Rel.objects.filter(category_id=cid).exists():
                            vm.VODCategory.objects.filter(id=cid).delete()
                            del created[name]
                data["created"][ctype] = created
                data.setdefault("used", {})[ctype] = {}
                data["orig"][ctype] = {}
                self._groups_data(data)
        except Exception as exc:  # noqa: BLE001
            log.exception("Revert streaming categories failed")
            st["failed"] = str(exc)
        finally:
            _release_db_connections()
        return self._finish(st, log, "Revert streaming categories", "Clean Titles: streaming categories reverted")

    # --- revert -----------------------------------------------------------------

    def _revert_all(self):
        """Revert renames (and tags) to the provider's original names."""
        import logging

        from django.db import IntegrityError, transaction
        from apps.vod.models import Movie, Series

        log = logging.getLogger(LOGGER_NAME)
        st = {"running": True, "action": "revert_all", "started": time.time(), "processed": 0,
              "reverted": 0, "conflicts": 0, "total": 0, "stopped": False}
        self.state.write(st)
        try:
            for model in (Movie, Series):
                rows = model.objects.filter(custom_properties__has_key=MARK).only("id", "name", "custom_properties")
                st["total"] += rows.count()
                for obj in rows.iterator(chunk_size=500):
                    st["processed"] += 1
                    cp = dict(obj.custom_properties or {})
                    mark = cp.pop(MARK, None) or {}
                    if not mark.get("applied_name"):
                        continue
                    original = mark.get("original_name") or obj.name
                    if mark.get(self.UNIFY):
                        cp[MARK] = {self.UNIFY: mark[self.UNIFY]}  # keep: Revert Unify still works
                    try:
                        with transaction.atomic():
                            model.objects.filter(pk=obj.pk).update(name=original, custom_properties=cp or None)
                        st["reverted"] += 1
                    except IntegrityError:
                        st["conflicts"] += 1
                    if st["processed"] % 200 == 0:
                        self.state.write(st)
        finally:
            _release_db_connections()
        st["running"] = False
        st["finished"] = time.time()
        self.state.write(st)
        summary = self._describe(st)
        log.info("Revert finished: %s", summary.replace("\n", " | "))
        self._notify(summary, False, title="Clean Titles: revert done")
        return {"status": "ok", "message": summary}

    # --- reporting ----------------------------------------------------------------

    @classmethod
    def _describe(cls, st):
        if not st:
            return "No run yet."
        if st.get("action") == "run_all":
            return st.get("summary") or f"{st.get('label', 'Run All')} {'running' if st.get('running') else 'finished'}."
        text = cls._describe_step(st)
        return f"{st['chain']}\n{text}" if st.get("chain") and st.get("running") else text

    @staticmethod
    def _describe_step(st):
        if not st:
            return "No run yet."
        state = "running" if st.get("running") else ("stopped" if st.get("stopped") else "finished")
        if st.get("action") == "waiting":
            if not st.get("running"):
                return f"Stopped while waiting for the VOD scan of {st.get('account')}; it is handled at the next refresh."
            return f"Waiting for the VOD scan of {st.get('account')} to finish, then its new titles get renamed."
        if st.get("action") == "group_categories":
            if st.get("off"):
                return "Streaming categories are off (no streaming services are selected)."
            dry = st.get("dry_run")
            lines = [f"Streaming categories {'dry run ' if dry else ''}{state}."]
            for ctype, label in (("movie", "Movies"), ("series", "Series")):
                t = (st.get("types") or {}).get(ctype)
                if t:
                    lines.append(f"{label}: {t['before']} categories with titles -> {t['after']}"
                                 f" ({t['titles']} titles {'would be' if dry else ''} moved into {t['groups']} groups).")
            srt = sum((t or {}).get("sorted", 0) for t in (st.get("types") or {}).values())
            thr = sum((t or {}).get("theaters", 0) for t in (st.get("types") or {}).values())
            unm = sum((t or {}).get("unmatched", 0) for t in (st.get("types") or {}).values())
            rnt = sum((t or {}).get("rent_buy", 0) for t in (st.get("types") or {}).values())
            pl = st.get("platform")
            if pl:
                lines.append(f"Streaming services: {srt} titles {'would be' if dry else ''} filed under their service"
                             f" ({pl.get('looked_up', 0)}/{pl.get('to_look_up', 0)} looked up on TMDB"
                             f"{', ' + str(pl['errors']) + ' lookups failed' if pl.get('errors') else ''}).")
                if thr or rnt or unm:
                    lines.append(f"{thr} movies in theaters, {rnt} titles for rent or sale only,"
                                 f" {unm} titles on no streaming service (Uncategorized).")
                if pl.get("no_key"):
                    lines.append("Set the TMDB API key to look up streaming services of new titles.")
                if pl.get("error"):
                    lines.append(pl["error"])
            if st.get("errors"):
                lines.append("Lines not understood: " + "; ".join(st["errors"]))
            if st.get("failed"):
                lines.append(f"Failed: {st['failed']}")
            return "\n".join(lines).replace("  ", " ")
        if st.get("action") == "language_filter":
            removing = st.get("remove") and not st.get("dry_run")
            lines = [f"Language filter {'' if removing else 'preview '}{state}: keeping titles in {st.get('language')}."]
            for ctype, label in (("movie", "Movies"), ("series", "Series")):
                t = (st.get("types") or {}).get(ctype)
                if t:
                    lines.append(f"{label}: {t['matched']} of {t['total']} {'removed' if st.get('done') else 'would be removed'},"
                                 f" {t['anime']} kept as anime, {t.get('tagged', 0)} kept as tagged English by the provider,"
                                 f" {t['unknown']} kept with no language on TMDB.")
            lines.append(f"{st.get('looked_up', 0)}/{st.get('to_look_up', 0)} looked up on TMDB"
                         f"{', ' + str(st['errors']) + ' lookups failed (those titles are kept)' if st.get('errors') else ''}.")
            if st.get("languages"):
                lines.append("Languages: " + ", ".join(f"{k} {n}" for k, n in st["languages"]))
            if st.get("samples"):
                lines.append("Examples: " + "; ".join(st["samples"]))
            if st.get("report"):
                lines.append(f"Full list: {st['report']}")
            if st.get("skip_list"):
                lines.append(f"{st['skip_list']} removed streams are skipped by VOD scans, so they don't come back.")
            for key in ("refused", "error", "failed"):
                if st.get(key):
                    lines.append(st[key])
            return "\n".join(lines)
        if st.get("action") == "revert_groups":
            return (f"Revert streaming categories {state}: {st.get('reverted', 0)} titles back in their provider categories"
                    f"{', ' + str(st['left']) + ' left for the next refresh to reset' if st.get('left') else ''}"
                    f"{'. Failed: ' + st['failed'] if st.get('failed') else ''}.")
        if st.get("action") == "fix_images":
            dry = st.get("dry_run")
            hosts = ", ".join(st.get("dead_hosts") or []) or "none"
            lines = [f"Image fix {'dry run ' if dry else ''}{state}: image servers not answering: {hosts}.",
                     f"{st.get('processed', 0)}/{st.get('total', 0)} titles without a working image:"
                     f" {st.get('fixed', 0)} {'would get' if dry else 'got'} the TMDB poster"
                     f" ({st.get('looked_up', 0)} looked up on TMDB), {st.get('no_image', 0)} have no replacement."]
            if st.get("samples"):
                lines.append("Examples:")
                lines.extend(f"  {x}" for x in st["samples"])
            return "\n".join(lines)
        if st.get("action") == "unify_series":
            dry = st.get("dry_run")
            lines = [f"Unify series {'dry run ' if dry else ''}{state}: {st.get('processed', 0)}/{st.get('total', 0)} legacy shows."
                     f" {st.get('folded', 0)} {'would be' if dry else ''} combined with their other copies"
                     f" ({st.get('absorbed', 0)} duplicate rows {'would be' if dry else ''} folded in),"
                     f" {st.get('converted', 0)} {'would be' if dry else ''} updated with no duplicate, {st.get('failed', 0)} failed."]
            if st.get("samples"):
                lines.append("Examples:")
                lines.extend(f"  {s}" for s in st["samples"])
            if st.get("failed_samples"):
                lines.append("Failed:")
                lines.extend(f"  {s}" for s in st["failed_samples"])
            return "\n".join(lines).replace("  ", " ").replace("\n ", "\n  ")
        if st.get("action") == "revert_unify":
            return (f"Revert unify {state}: {st.get('reverted', 0)}/{st.get('total', 0)} shows split back,"
                    f" {st.get('restored', 0)} copies restored as their own show,"
                    f" {st.get('gone', 0)} not restored (the provider no longer lists them), {st.get('failed', 0)} failed.")
        if st.get("action") == "find_ids":
            dry = st.get("dry_run")
            head = "Find TMDB IDs sample (writes nothing)" if st.get("sample") else f"Find TMDB IDs {'dry run ' if dry else ''}"
            if st.get("phase"):
                head = f"Rename Run step 1 of 2: {head}"
            lines = [f"{head} {state}{' for ' + st['account'] if st.get('account') else ''}:"
                     f" {st.get('processed', 0)}/{st.get('total', 0)} titles with no ID, {st.get('searched', 0)} searched on TMDB."]
            done = st.get("found", 0) + st.get("no_match", 0)
            rate = f" ({st.get('found', 0) * 100 // done}%)" if done else ""
            lines.append(f"{st.get('found', 0)} matched exactly once{rate}, {st.get('no_match', 0)} with no single match"
                         f"{', ' + str(st['errors']) + ' searches failed (tried again next run)' if st.get('errors') else ''}.")
            for t, (n, hit) in (st.get("by_type") or {}).items():
                lines.append(f"{'Movies' if t == 'movie' else 'Series'}: {hit} of {n} matched.")
            if not dry:
                lines.append(f"{st.get('saved', 0)} IDs saved, {st.get('joined', 0)} joined to the title with that ID,"
                             f" {st.get('skipped', 0)} skipped (runtime differs), {st.get('failed', 0)} failed."
                             + (" Renamed next, in step 2." if st.get("phase") else " Rename Run renames them."))
            elif st.get("phase") and st.get("found"):
                lines.append("Dry run: these IDs are not saved, so step 2 cannot rename those titles yet.")
            for k in ("message", "failed_run"):
                if st.get(k):
                    lines.append(st[k])
            if st.get("samples"):
                lines.append("Examples:")
                lines.extend(f"  {s}" for s in st["samples"])
            if st.get("report"):
                lines.append(f"Full list: {st['report']}")
            return "\n".join(lines).replace("  ", " ").replace("\n ", "\n  ")
        if st.get("action") == "revert_all":
            return (f"Revert {state}: {st.get('reverted', 0)} restored, {st.get('conflicts', 0)} skipped "
                    f"(name already taken), {st.get('processed', 0)}/{st.get('total', 0)} processed.")
        verb = "would rename" if st.get("dry_run") else "renamed"
        lines = [st["find_summary"]] if st.get("find_summary") else []
        lines += [
            f"{'Step 2 of 2: ' if st.get('phase') else ''}"
            f"{'Dry run' if st.get('dry_run') else 'Rename run'} {state}: {st.get('processed', 0)}/{st.get('total', 0)} looked up. "
            f"{st.get('renamed', 0)} {verb}, {st.get('unchanged', 0)} already correct, "
            f"{st.get('not_found', 0)} not on TMDB, {st.get('conflicts', 0)} skipped (name already taken), "
            f"{st.get('errors', 0)} errors."
        ]
        if st.get("message"):
            lines.append(st["message"])
        if st.get("tags"):
            t = st["tags"]
            lines.append(f"Duplicates: tagged {t['tagged']} titles in {t['groups']} groups sharing a TMDB ID"
                         f" ({t['ambiguous']} could not be told apart).")
        if st.get("samples"):
            lines.append("Examples:")
            lines.extend(f"  {s}" for s in st["samples"])
        return "\n".join(lines)

    def _notify(self, message, warning, title=None):
        import logging

        try:
            from core.models import SystemNotification
            from core.utils import send_websocket_notification

            prefix = "imdb-titles-run-"
            SystemNotification.objects.filter(notification_key__startswith=prefix).delete()
            kind = SystemNotification.NotificationType
            n = SystemNotification.objects.create(
                notification_key=f"{prefix}{int(time.time())}",
                notification_type=kind.WARNING if warning else kind.INFO,
                priority=SystemNotification.Priority.HIGH,
                title=title or f"Clean Titles: run {'stopped' if warning else 'done'}",
                message=message,
                is_active=True,
                admin_only=True,
            )
            send_websocket_notification(n)
        except Exception as exc:  # noqa: BLE001 - a notification must never fail the run
            logging.getLogger(LOGGER_NAME).warning("Could not send the notification: %s", exc)


# --- stable IDs across VOD scans -------------------------------------------------
# A VOD scan finds the title of a provider row with no TMDB/IMDb ID by its exact name and
# year among titles that also have no ID (lookup_by_name_year). A title this plugin renamed,
# gave an ID or joined to another is not found that way, so the scan made a new title, moved
# the stream to it and deleted the old one: a new ID each scan, for every such title. Here the
# scan is told the title the stream already belongs to (its own relation), as long as the
# provider still calls it the same thing. Titles the language filter removed stay away: the
# scan skips their streams instead of adding them back. Anything unexpected leaves the scan
# exactly as Dispatcharr wrote it.
_PINS = threading.local()
LANG_SKIP = "language_skip.json"
_CONFIG = {"at": 0.0, "value": None}
_SKIP = {"mtime": None, "data": {}}


def _data_dir():
    return os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "imdb_titles_data")


def _plugin_config():
    """(enabled, settings), read at most every 30 seconds (a scan runs many batches)."""
    now = time.monotonic()
    if _CONFIG["value"] is None or now - _CONFIG["at"] > 30:
        from apps.plugins.models import PluginConfig

        row = PluginConfig.objects.filter(key="clean_titles").values_list("enabled", "settings").first()
        _CONFIG.update(at=now, value=(bool(row and row[0]), (row[1] if row else None) or {}))
    return _CONFIG["value"]


def _language_rule(settings):
    """What a removal was decided under: entries made under another rule are not used."""
    lang = (settings.get("language") or Plugin._default("language") or "en-US").split("-")[0].strip().lower()
    return [lang, bool(settings.get("keep_anime", Plugin._default("keep_anime")))]


# A title the provider itself labels English stays, whatever TMDB says: a name starting with
# an English tag ("EN - ", "EN| ", "[EN] ", "EN:") or carrying a bracket tag naming English
# audio ("(ENG - ITA)", "(ENG DUB)"), but not English subtitles ("(FRENCH ENG-SUB)").
# Upper case only and whole tokens, so words like "En Title" or "Open" never match.
_EN = r"(?:EN|ENG|ENGLISH)"
_EN_PREFIX = re.compile(r"^\s*[\[\(|]?\s*" + _EN + r"\s*(?:[\]\)|]\s*[-–:|]?|[-–:|])")
_EN_GROUP = re.compile(r"[\(\[]([^\(\)\[\]]{1,40})[\)\]]")
_EN_TOKEN = re.compile(r"(?<![A-Za-z])" + _EN + r"(?![A-Za-z])")
_EN_AUDIO = re.compile(r"(?<![A-Za-z])" + _EN + r"[\s\-]*(?:DUB|DUBBED|AUDIO|DUAL)(?![A-Za-z])", re.I)
_SUB = re.compile(r"SUB", re.I)


def _english_tagged(name):
    """True when a provider name labels the title English (see above)."""
    name = name or ""
    if _EN_PREFIX.match(name):
        return True
    return any(_EN_TOKEN.search(g) and (not _SUB.search(g) or _EN_AUDIO.search(g)) for g in _EN_GROUP.findall(name))


def _language_skips():
    """{"rule": [...], "movie": {"account:stream": [name, at]}, "series": {...}}, cached by mtime."""
    path = os.path.join(_data_dir(), LANG_SKIP)
    try:
        mtime = os.stat(path).st_mtime_ns
    except OSError:
        return {}
    if _SKIP["mtime"] != mtime:
        try:
            with open(path, encoding="utf-8") as f:
                data = json.load(f)
        except (OSError, ValueError):
            data = {}
        _SKIP.update(mtime=mtime, data=data if isinstance(data, dict) else {})
    return _SKIP["data"]


def _provider_name(value, max_length):
    """The name exactly as Dispatcharr's scan keys it."""
    return str(value or "").strip()[:max_length]


_SCAN_KINDS = {"movie": ("Movie", "M3UMovieRelation", "movie", "stream_id", "stream_id"),
               "series": ("Series", "M3USeriesRelation", "series", "series_id", "external_series_id")}


def _prepare_batch(ctype, account, batch):
    """The batch without the language filter's streams; pins this batch's known streams."""
    from apps.vod import models as vm

    enabled, settings = _plugin_config()
    if not enabled or not batch:
        return batch
    model_name, rel_name, fk, item_id, rel_id = _SCAN_KINDS[ctype]
    model, rel_model = getattr(vm, model_name), getattr(vm, rel_name)
    max_length = model._meta.get_field("name").max_length
    skips = _language_skips() if settings.get("language_filter") else {}
    gone = (skips.get(ctype) or {}) if skips.get("rule") == _language_rule(settings) else {}
    gone_en = bool(gone) and skips["rule"][0] == "en"  # provider-tagged English streams come back
    kept, names = [], {}
    for data in batch:
        sid = str(data.get(item_id))
        name = _provider_name(data.get("name"), max_length)
        entry = gone.get(f"{account.id}:{sid}")
        if entry and entry[0] == name and not (gone_en and _english_tagged(name)):
            continue  # removed by the language filter: not added back
        kept.append(data)
        names[sid] = name
    pins = {}
    ids = list(names)
    for i in range(0, len(ids), 2000):
        for rel in rel_model.objects.filter(m3u_account=account, **{f"{rel_id}__in": ids[i:i + 2000]}).select_related(fk):
            row = getattr(rel, fk)
            name = names.get(str(getattr(rel, rel_id)))
            before = ((rel.custom_properties or {}).get("basic_data") or {}) if isinstance(rel.custom_properties, dict) else {}
            if not name or _provider_name(before.get("name"), max_length) != name:
                continue  # new, or the provider renamed it: Dispatcharr decides
            if not row.tmdb_id and not row.imdb_id and row.name == name:
                continue  # Dispatcharr finds this one itself
            cp = row.custom_properties if isinstance(row.custom_properties, dict) else {}
            if MARK not in cp and not row.tmdb_id and not row.imdb_id:
                continue  # not changed by this plugin
            pins.setdefault((name, row.language), {})[row.pk] = row
    if pins or len(kept) < len(batch):
        logging.getLogger(LOGGER_NAME).info("VOD scan batch: %d known %s titles kept their IDs, %d removed streams skipped",
                                            sum(len(r) for r in pins.values()), ctype, len(batch) - len(kept))
    _PINS.rows = {model_name: pins}
    return kept


def _wrap_batch(ctype, original):
    def process_batch(account, batch, *args, **kwargs):
        _PINS.rows = None
        try:
            batch = _prepare_batch(ctype, account, batch)
        except Exception:  # noqa: BLE001 - never stand in the way of a scan
            _PINS.rows = None
            logging.getLogger(LOGGER_NAME).exception("Stable IDs: batch left as Dispatcharr wrote it")
        try:
            return original(account, batch, *args, **kwargs)
        finally:
            _PINS.rows = None

    process_batch.clean_titles_original = original
    process_batch.__name__ = getattr(original, "__name__", "process_batch")
    return process_batch


def _wrap_lookup(original):
    def lookup_by_name_year(model, name_year_language_keys):
        found = original(model, name_year_language_keys)
        try:
            pins = (getattr(_PINS, "rows", None) or {}).get(model.__name__)
            if pins:
                for key in set(name_year_language_keys):
                    rows = pins.get((key[0], key[2]))
                    if key not in found and rows and len(rows) == 1:
                        found[key] = next(iter(rows.values()))
        except Exception:  # noqa: BLE001
            logging.getLogger(LOGGER_NAME).exception("Stable IDs: lookup left as Dispatcharr wrote it")
        return found

    lookup_by_name_year.clean_titles_original = original
    return lookup_by_name_year


def _patch_vod_scan():
    """Wraps Dispatcharr's originals (never an earlier wrap), so a reload replaces the patch."""
    from apps.vod import tasks as vt

    for attr, wrap in (("lookup_by_name_year", _wrap_lookup),
                       ("process_movie_batch", lambda o: _wrap_batch("movie", o)),
                       ("process_series_batch", lambda o: _wrap_batch("series", o))):
        current = getattr(vt, attr)
        setattr(vt, attr, wrap(getattr(current, "clean_titles_original", current)))


try:
    _patch_vod_scan()
except ImportError:  # outside Dispatcharr, as in the tests
    pass
except Exception:  # noqa: BLE001 - the plugin still loads; scans run unpatched
    logging.getLogger(LOGGER_NAME).exception("Could not patch the VOD scan")


# A Celery worker process keeps the plugin code it loaded when it started or last ran a
# plugin action. Dispatcharr's VOD scan task never checks for a newer plugin, so a scan
# that lands on such a process ran with the old code (no patch above): an update or reload
# did not reach it. Before each VOD scan, this asks Dispatcharr to load the newest plugin
# code in that process (a cheap file-time check when nothing changed), which re-runs the
# patch above. Kept small and self-contained: the first copy connected in a process stays
# connected there for its whole life, whatever version is loaded later.
SCAN_TASK = "apps.vod.tasks.refresh_vod_content"


def _fresh_plugins_before_scan(sender=None, task=None, **_kwargs):
    try:
        if getattr(task or sender, "name", None) != SCAN_TASK:
            return
        from apps.plugins.loader import PluginManager

        manager = PluginManager.get()
        seen = getattr(manager, "_last_reload_token", None)
        manager.discover_plugins(sync_db=False, use_cache=True, release_connections=False)
        if getattr(manager, "_last_reload_token", None) != seen:
            logging.getLogger(LOGGER_NAME).info("VOD scan: loaded the newest plugin code first")
    except Exception:  # noqa: BLE001 - never stand in the way of a scan
        logging.getLogger(LOGGER_NAME).exception("Could not check for newer plugin code before a VOD scan")


def _hook_vod_scan():
    from celery.signals import task_prerun

    task_prerun.connect(_fresh_plugins_before_scan, weak=False, dispatch_uid="clean_titles_fresh_before_vod_scan")


try:
    _hook_vod_scan()
except ImportError:  # outside Dispatcharr, as in the tests
    pass
except Exception:  # noqa: BLE001
    logging.getLogger(LOGGER_NAME).exception("Could not hook the VOD scan")


# --- drag and search ----------------------------------------------------------
# Dispatcharr's multi-select can't be sorted or searched, and plugins have no way to add to
# the settings page. Its page is rendered by this same Python process, so the browser code
# goes in as the page is sent. Nothing on disk changes, and any failure leaves the stock page.
PAGE_SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "drag_and_search.js")


def add_page_script(html, script):
    """The page with the script added at the end of its body."""
    tag = "<script>" + script.replace("</", "<\\/") + "</script>"
    return html.replace("</body>", tag + "</body>", 1)


def _page_script_on():
    from apps.plugins.models import PluginConfig

    config = PluginConfig.objects.filter(key="clean_titles").first()
    return bool(config and config.enabled and (config.settings or {}).get("drag_and_search", True))


def _add_to_page(response):
    try:
        if _page_script_on():
            with open(PAGE_SCRIPT, encoding="utf-8") as handle:
                response.content = add_page_script(response.content.decode("utf-8"), handle.read()).encode("utf-8")
    except Exception:  # noqa: BLE001 - the page must always load
        logging.getLogger(LOGGER_NAME).exception("Could not add drag and search to the page")


def _patch_page():
    """Runs once per process. A reloaded plugin keeps the first patch, which reads the
    setting and the script on every page."""
    from django.views.generic import TemplateView

    if getattr(TemplateView, "clean_titles_patched", False):
        return
    original = TemplateView.render_to_response

    def render_to_response(self, context, **kwargs):
        response = original(self, context, **kwargs)
        if self.template_name == "index.html":
            response.add_post_render_callback(_add_to_page)
        return response

    TemplateView.render_to_response = render_to_response
    TemplateView.clean_titles_patched = True


try:
    _patch_page()
except ImportError:  # outside Dispatcharr, as in the tests
    pass

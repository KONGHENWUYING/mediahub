"""Rebuild the nine page-1 library snapshots + poster table.

Used by GitHub Actions (or locally) so the deployed service can refresh its
first-screen data without a redeploy. Writes snapshots.json and posters.json
in the current directory. Reads TMDB_TOKEN from the environment (optional).
"""
import io
import json
import os
import re
import sys
import time
import urllib.parse as U
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

import mediahub_fast as F  # noqa: E402

H = F.H
F.activate()
H.SPIDER = H._load_spider(os.getenv("MH_SPIDER", "mediahub_zhetian"))
for k, v in (("timeout", 10), ("max_retries", 2)):
    pass
try:
    cfg = getattr(H.SPIDER, "config", None)
    if cfg is not None and hasattr(cfg, "set"):
        cfg.set("retry", "timeout", value=10)
        cfg.set("retry", "max_retries", value=2)
        cfg.set("pagination", "page_size", value=100)
        cfg.set("detail", "dav_inline", value=False)
except Exception:
    pass

F.schedule = H._warm_posters_async = lambda pairs: None      # no background queue in a builder
F.read_baked()


def main():
    try:
        old_posters = json.loads((ROOT / "posters.json").read_text("utf-8"))
    except (ValueError, OSError):
        old_posters = {}
    old_hits = sum(1 for u in old_posters.values() if F.clean(u))
    classes = F.classes()
    doc = {"generated_at": int(time.time()), "classes": {}}
    posters = {}
    missing = []
    for c in classes:
        tid, _ = c["_tid"], c["type_id"]
        t0 = time.time()
        try:
            res = H.SPIDER.categoryContent(tid, "1", False, {})
        except Exception as exc:
            print("fail", tid, type(exc).__name__, flush=True)
            continue
        raw = H._as_list(res)
        pagecount, total, limit = H._paging_from(res, 1, len(raw))
        rows = []
        for it in raw:
            if not isinstance(it, dict):
                continue
            rows.append({k: str(it.get(k) or "")[:600] for k in
                         ("vod_id", "vod_name", "vod_year", "vod_remarks", "vod_class")})
            if not F.UID.fullmatch(rows[-1]["vod_id"]):
                rows.pop()
        # Resolve artwork for every row (all at once, so we only wait one round).
        def art(it):
            t, y = H._poster_lookup_key(it)
            u = F.peek(t, y)
            if not u:
                u = F.clean(F.ORIG_LOOKUP(t, y, 4.0))
                if u:
                    F.remember(F.ck(t, y), u)
            return it["vod_id"], u

        with ThreadPoolExecutor(max_workers=6) as pool:
            found = dict(pool.map(art, rows))
        items = []
        for it in rows:
            u = found.get(it["vod_id"]) or ""
            if u:
                posters[F.ck(*H._poster_lookup_key(it))] = u
            else:
                missing.append(it["vod_name"])
            items.append(dict(it, vod_pic=u))
        doc["classes"][tid] = {"name": c["type_name"], "pagecount": pagecount,
                               "total": total, "limit": limit, "items": items}
        print("%-16s n=%3d posters=%3d %.1fs" % (c["type_name"], len(items),
              sum(1 for x in items if x["vod_pic"]), time.time() - t0), flush=True)

    new_hits = sum(1 for u in posters.values() if F.clean(u))
    if old_hits and new_hits < old_hits * 0.97:
        print("poster coverage dropped: %d -> %d; keeping previous files" % (old_hits, new_hits))
        return
    for name, data in (("snapshots.json", doc), ("posters.json", posters)):
        text = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
        if re.search("(?i)(sign=|token=|api_key|password=|vod_play|/cover.png|favicon.ico)", text):
            raise ValueError("refusing to publish unexpected fields in " + name)
        (ROOT / name).write_text(text, encoding="utf-8")
    print("rows", sum(len(v["items"]) for v in doc["classes"].values()),
          "posters", len(posters), "missing", len(missing))


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
MediaHub 资源库 · 零服务器迷你宿主（TVBox CMS JSON 接口）

把 mediahub_spider.py / mediahub_zhetian.py 的爬虫逻辑包成一个标准 MacCMS 风格的
JSON 接口，任何 TVBox / 影视仓 / 猫影视 都能直接当「type=1（CMS）」源用——
不需要 Java spider、不需要 drpy、不需要公网服务器，手机或电脑上跑这一条命令即可：

    python3 mediahub_host.py                 # 0.0.0.0:8765
    python3 mediahub_host.py --port 9000
    python3 mediahub_host.py --spider mediahub_zhetian

对外接口：
    /api.php/provide/vod/?ac=list                 分类 + 第一页
    /api.php/provide/vod/?ac=videolist&pg=1&t=1   分类翻页（t = 分类序号）
    /api.php/provide/vod/?ac=videolist&wd=繁花&pg=1   搜索
    /api.php/provide/vod/?ac=detail&ids=<vod_id>  详情
    /tvbox.json                                   TVBox 配置（填到「配置地址」即可）
    /                                            状态页 / 帮助

只用 Python 标准库 + requests（爬虫本身用），Windows / macOS / Linux / Termux 通用。
"""

from __future__ import annotations

import argparse
import hashlib
import importlib
import importlib.util
import copy
import json
import os
import queue
import re
import socket
import sys
import threading
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Optional, Tuple


# --------------------------------------------------------------------
# 加载爬虫（同目录的 .py）
# --------------------------------------------------------------------

def _load_spider(module_name: str) -> Any:
    base_dir = os.path.dirname(os.path.abspath(__file__))
    module_path = os.path.join(base_dir, module_name + ".py")
    if os.path.exists(module_path):
        spec = importlib.util.spec_from_file_location(module_name + "_hosted", module_path)
        module = importlib.util.module_from_spec(spec)
        assert spec is not None and spec.loader is not None
        spec.loader.exec_module(module)
    else:
        module = importlib.import_module(module_name)

    for class_name in ("MediaHubSpider", "SpiderCustom", "Spider"):
        cls = getattr(module, class_name, None)
        if cls is not None:
            return cls()
    raise SystemExit("找不到爬虫类（MediaHubSpider / SpiderCustom / Spider）: %s" % module_name)


SPIDER: Any = None
CLASSES: Optional[List[Dict[str, str]]] = None
CLASS_LOCK = threading.Lock()


def get_classes() -> List[Dict[str, str]]:
    """分类表：优先用爬虫的 class_name/class_url，否则用 homeContent()['class']。
    对外 type_id 用 "1","2",... 数字序号；_tid 保存爬虫内部 tid。
    """
    global CLASSES
    if CLASSES is not None:
        return CLASSES
    with CLASS_LOCK:
        if CLASSES is not None:
            return CLASSES
        result: List[Dict[str, str]] = []
        names = list(getattr(SPIDER, "class_name", None) or [])
        urls = list(getattr(SPIDER, "class_url", None) or [])
        if names and urls and len(names) == len(urls):
            for index, (name, url) in enumerate(zip(names, urls), 1):
                result.append({"type_id": str(index), "type_name": str(name), "_tid": str(url)})
        if not result:
            try:
                home = SPIDER.homeContent(False) or {}
                for index, item in enumerate(home.get("class", []) or [], 1):
                    if isinstance(item, dict):
                        result.append({
                            "type_id": str(index),
                            "type_name": str(item.get("type_name", "")),
                            "_tid": str(item.get("type_id", "")),
                        })
            except Exception as exc:
                print("[host] 读取分类失败: %s" % exc)
        CLASSES = result
        return CLASSES


def public_classes() -> List[Dict[str, str]]:
    return [{"type_id": item["type_id"], "type_name": item["type_name"]} for item in get_classes()]


def resolve_tid(type_id: Any) -> str:
    text = str(type_id or "").strip()
    for item in get_classes():
        if item["type_id"] == text:
            return item["_tid"]
    return text or "latest"


def _first(qs: Dict[str, List[str]], *keys: str, default: str = "") -> str:
    for key in keys:
        values = qs.get(key)
        if values and values[0] != "":
            return values[0]
    return default


def _to_int(value: Any, default: int = 1) -> int:
    try:
        return int(str(value).strip())
    except Exception:
        return default


def _as_list(result: Any) -> List[Any]:
    if isinstance(result, dict):
        value = result.get("list", [])
        return value if isinstance(value, list) else []
    if isinstance(result, list):
        return result
    return []


# --------------------------------------------------------------------
# CMS JSON 结果组装
# --------------------------------------------------------------------

def _wrap_list(items: List[Any], page: int, pagecount: int, total: int, limit: int) -> Dict[str, Any]:
    return {
        "code": 1,
        "msg": "数据列表",
        "page": int(page),
        "pagecount": int(max(pagecount, 1)) if total > 0 else 0,
        "limit": str(int(limit or len(items) or 20)),
        "total": int(total or 0),
        "list": items,
    }


def _paging_from(result: Any, page: int, item_count: int) -> Tuple[int, int, int]:
    """从爬虫返回的 dict 里取 (pagecount, total, limit)；拿不到就兜底。"""
    pagecount, total, limit = 1, item_count, item_count or 24
    if isinstance(result, dict):
        try:
            pagecount = int(result.get("pagecount", pagecount) or pagecount)
        except Exception:
            pass
        try:
            total = int(result.get("total", total) or total)
        except Exception:
            pass
        try:
            limit = int(result.get("limit", limit) or limit)
        except Exception:
            pass
    if total <= 0 and item_count > 0:
        total = item_count
    if pagecount <= 0:
        pagecount = 1
    return pagecount, total, limit


def _detail_one_safe(vod_id: str) -> List[Any]:
    try:
        return _as_list(SPIDER.detailContent([vod_id]))
    except Exception as exc:
        print("[host] 详情失败 %s: %s" % (vod_id[:16], exc))
        return []


def _detail_items(ids_string: str) -> List[Any]:
    """ids 可能是 "a,b,c..." 一整串（影视仓会一次批量取多条详情）。
    单条直接查；多条用线程池并发查，避免串行太慢被客户端超时断连。
    """
    id_list = [part.strip() for part in str(ids_string or "").split(",") if part.strip()]
    if not id_list:
        return []
    if len(id_list) == 1:
        return _detail_one_safe(id_list[0])
    results: List[Any] = []
    working = min(4, len(id_list))
    try:
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=working) as pool:
            for chunk in pool.map(_detail_one_safe, id_list):
                results.extend(chunk)
    except Exception as exc:
        print("[host] 批量详情并发失败（改串行）: %s" % exc)
        results = []
        for vod_id in id_list:
            results.extend(_detail_one_safe(vod_id))
    return results


def _rewrite_play_urls(items: List[Any], base: str) -> List[Any]:
    """CMS(type=1) 模式下 TVBox/影视仓 不会回调 spider 的 playerContent，必须给可直接播放的 URL。
    spider 的剧集 id 是 "资源id|base64(文件名)"，这里改写成 http://<宿主>/play?e=<id>&f=<线路>，
    由宿主的 /play 去调 /dav 拿直链并 302 跳转（播放器自动跟随）。"""
    if not base:
        return items
    for vod in items:
        if not isinstance(vod, dict):
            continue
        froms = str(vod.get("vod_play_from", "") or "").split("$$$")
        groups = str(vod.get("vod_play_url", "") or "").split("$$$")
        new_groups: List[str] = []
        for index, group in enumerate(groups):
            flag = froms[index] if index < len(froms) else ""
            episodes: List[str] = []
            for part in group.split("#"):
                if not part:
                    continue
                if "$" in part:
                    label, play_id = part.split("$", 1)
                else:
                    label, play_id = part, part
                play_id = play_id.strip()
                if play_id and not play_id.startswith("http"):
                    play_id = "%s/play?e=%s&f=%s" % (
                        base,
                        urllib.parse.quote(play_id, safe=""),
                        urllib.parse.quote(flag, safe=""),
                    )
                episodes.append("%s$%s" % (label, play_id))
            new_groups.append("#".join(episodes))
        vod["vod_play_url"] = "$$$".join(new_groups)
    return items


# --------------------------------------------------------------------
# 封面（站点没有封面图，只有 SVG favicon，播放器渲染不出 → 用标题占位图兜底）
# --------------------------------------------------------------------
_MH_POSTER_TECH = re.compile(
    r"[.\s_\[\]()（）-]*(?:2160p|1080p|720p|480p|4k|8k|web[-.]?dl|webrip|blu[-.]?ray|remux|"
    r"hdr10\+?|hdr|dovi|dolby|hevc|h\.?26[45]|x26[45]|10bit|8bit|60fps|ddp\d?(?:\.\d)?|"
    r"dts(?:-hd)?|atmos|aac|truehd|lpcm|s0\d+e\d+|第\s*\d+\s*[季集]|全\s*\d+\s*[集部])",
    re.I,
)


def _poster_name(vod: Dict[str, Any], limit: int = 12) -> str:
    """从 vod_name 里抠出一个干净的短标题（去掉 hash / 年份 / 技术尾巴），用于封面。"""
    s = str(vod.get("vod_name", "") or "").strip()
    s = re.sub(r"^\s*\d+[\.、]\s*", "", s)                              # 去掉开头序号
    s = re.sub(r"^[【\[][^】\]]*[】\]]+\s*", "", s)                       # 去掉开头装饰 【...】
    s = re.sub(r"[【\[][^】\]]*[】\]]+\s*$", "", s).strip()              # 去掉结尾装饰 【...】
    s = re.sub(r"[\[\{][\w\-.:/;()（）]+[\]\}]\s*$", "", s).strip()      # 去掉结尾 [hash] / {tmdb}
    s = re.sub(r"[\(（]\d{4}[\)）]\s*$", "", s).strip()                  # 去掉结尾 (年份)
    s = _MH_POSTER_TECH.sub("", s)                                        # 去掉技术尾巴
    s = re.sub(r"\(.*\)|（.*）", "", s)                                   # 去掉残余括号
    s = re.sub(r"[.\s_\-·]+", " ", s).strip(" .-_·")
    if limit and len(s) > limit:
        s = s[:limit - 1] + "…"
    return s


# ---- 豆瓣海报（subject_suggest 查封面；图片走同源 /img 代理，避免防盗链）----
_DOUBAN_CACHE: Dict[str, Tuple[float, str]] = {}
_DOUBAN_LOCK = threading.Lock()
_DOUBAN_TTL = 6 * 3600
_DOUBAN_THROTTLED = 0.0
_DOUBAN_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")


_DOUBAN_UA_MOBILE = ("Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 "
                     "(KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36")


def _douban_candidates(title: str) -> List[str]:
    """把脏标题（带序号/画质/字幕组/年份/括号）提炼成几个可搜的候选词。"""
    raw = str(title or "").strip()
    out: List[str] = []

    def clean(x: Any) -> str:
        t = str(x or "")
        t = t.replace("_", " ")
        t = re.sub(r"[【\[\(（『「［].*$", "", t)        # 第一个括号/书名号（含）之后全砍
        t = re.sub(r"\s+", " ", t)
        return t.strip(" .-_·:：")

    def add(x: Any) -> None:
        t = clean(x)
        if len(t) < 2 or t in out:
            return
        if re.fullmatch(r"[0-9]+", t):                 # 纯数字（110、2026）→ 不要
            return
        if re.fullmatch(r"[A-Za-z0-9 .\-]+", t) and len(t) < 3:
            return
        out.append(t)

    # 中文之间夹的点去掉（凡.人.修.仙.传 → 凡人修仙传）；空格要保留（“海角七号 蓝光原盘”）
    raw = re.sub(r"(?<=[\u4e00-\u9fff])[.．]+(?=[\u4e00-\u9fff])", "", raw)
    # 反复剥开头：序号（110. / Top084. / 序号010.）+ 字幕组标签（[LoliHouse] / 【AYWDXNH】）+ 单字母前缀（F- / X.）
    text0 = raw
    for _ in range(4):
        before = text0
        text0 = re.sub(r"^(?:(?:序号|第|共)\s*)?[A-Za-z]{0,5}\s*\d{1,4}\s*[.、\-_)]\s*", "", text0)
        text0 = re.sub(r"^(?:[\[【(（][^\]】）)]*[\]】）)]\s*)+", "", text0)
        text0 = re.sub(r"^[A-Za-z]{1,2}\s*[-—._]\s*(?=[\u4e00-\u9fff])", "", text0)
        if text0 == before:
            break
    step1 = text0.strip()
    add(step1)
    step2 = clean(step1)
    add(step2)
    add(re.split(r"(?:19|20)\d{2}", step2)[0])                       # 年份前
    m = re.search(r"[\u4e00-\u9fff][\u4e00-\u9fff·：: ]{1,20}", step2)   # 第一段中文
    if m:
        add(m.group(0))
    m2 = re.search(r"[\u4e00-\u9fff]{2,12}", step2)                  # 连续中文（不带空格）
    if m2:
        add(m2.group(0))
    # 中文 + 紧随的英文译名（如 “泥面人 Clayface”“重庆森林 Chungking Express”）
    m3 = re.search(r"([\u4e00-\u9fff][\u4e00-\u9fff·：: ]{1,16}\s+[A-Za-z][A-Za-z0-9'&.:\- ]{1,30})", step2)
    if m3:
        add(m3.group(1))
    add(re.sub(r"(中文|国语|粤语|双语|中字|高清|未删减|无删减|完整版|全集|完结)$", "", step2))
    # 合集/系列：去掉“合集/系列/全N部/全集…”后用核心名去搜 → 合集显示代表/第一部作品的海报
    flat = re.sub(r"[【\[（(]", " ", raw)
    flat = re.sub(r"[】\]）)]", " ", flat)
    flat = re.sub(r"(合集|系列|全集|合辑|套装|全\s*\d+\s*部|\d+\s*部全|\d+\s*部|全\s*\d+\s*集|\d+\s*集)", " ", flat)
    flat = re.sub(r"\s+", " ", flat).strip(" .-_·")
    if flat and flat != raw:
        add(flat)
        add(re.split(r"(?:19|20)\d{2}", flat)[0])
        add(re.sub(r"(DVD|HDTV|BluRay|REMUX|4K|1080P|720P).*$", "", flat, flags=re.I))
    # 去掉结尾的 「蓝光原盘/REMUX/HDR」之类尾巴（海角七号 蓝光原盘REMUX → 海角七号）
    for cand in list(out):
        bare = re.sub(r"\s*(?:蓝光原盘|蓝光|原盘|REMUX|Remux|BluRay|Blu-ray|BD|HDTV|WEB-DL|1080[Pp]|720[Pp]|4K).*$", "", cand).strip()
        if bare and bare != cand:
            add(bare)
    # 点号分隔的英文名（He.He.Xun.Yuan.S01）→ 空格版 + 去季标记版
    for cand in list(out):
        if "." in cand:
            spaced = cand.replace(".", " ")
            spaced = re.sub(r"\s+", " ", spaced).strip()
            add(spaced)
            add(re.sub(r"\s+S\d{1,2}(\s|$)", " ", spaced).strip())
    # 去掉结尾数字/季数（飞驰人生1-3 → 飞驰人生；某剧 第一季 → 某剧）
    for cand in list(out):
        bare = re.sub(r"\s*\d+\s*(?:[-–~～至]\s*\d+)?\s*季?\s*$", "", cand).strip()
        bare = re.sub(r"\s*第[一二三四五六七八九十\d]+季\s*$", "", bare).strip()
        if bare and bare != cand:
            add(bare)
    # 去掉结尾的季标记（S02/S01）和英文名点号后面的部分，再各加一个候选
    for cand in list(out):
        bare = re.sub(r"\s+S\d{1,2}\s*$", "", cand).strip()
        if bare and bare != cand:
            add(bare)
        head = cand.split(".")[0].strip()
        if head and head != cand and len(head) >= 2:
            add(head)
    # 纯英文候选：点号换成空格，取年份/技术词之前的一段（The.End.Of.Oak.Street.2026 → The End Of Oak Street）
    sp_all = raw.replace(".", " ").replace("_", " ")
    for mm in re.finditer(r"[A-Za-z][A-Za-z'& ]{2,}", sp_all):
        seg = mm.group(0).strip()
        seg = re.split(r"\b(?:2160p|1080p|720p|4k|uhd|web|bluray|blu-ray|remux|hdr10\+?|hdr|hevc|h26[45]|x26[45]|10bit|ddp|dts|atmos|aac|amzn|nf|hdtv|20\d{2}|19\d{2})\b", seg, flags=re.I)[0]
        seg = re.sub(r"\s+", " ", seg).strip(" -_")
        if len(seg) >= 4:
            add(seg)
    # 过滤掉没用的候选：只剩 “合集/系列/全集” 或纯分辨率词（1080p、4K…）
    junk_words = ("合集", "系列", "全集", "合辑", "套装", "序号")
    out = [c for c in out if not any(w in c for w in junk_words)]
    tech_only = re.compile(r"^[\s\d×()xX*\-]*(?:4k|8k|1080p|720p|480p|uhd|hdr|dv|remux|bluray)?[\s\d×()xX*\-]*$", re.I)
    out = [c for c in out if c and not tech_only.match(c)]
    # 短候选优先：更干净、命中率更高（“重庆森林” 优先于 “Top084 重庆森林 Chungking Express ...”）
    out.sort(key=lambda x: (len(x), x))
    return out[:5]


def _douban_suggest(query: str, year: str = "", attempts: int = 2) -> str:
    """豆瓣 subject_suggest：返回海报 img URL（可指定尝试次数）。"""
    global _DOUBAN_THROTTLED
    tries = max(1, int(attempts or 1))
    for attempt in range(tries):
        try:
            api_url = "https://movie.douban.com/j/subject_suggest?q=" + urllib.parse.quote(query)
            req = urllib.request.Request(api_url, headers={
                "User-Agent": _DOUBAN_UA, "Referer": "https://movie.douban.com/"})
            with urllib.request.urlopen(req, timeout=8) as r:
                payload = json.loads(r.read().decode("utf-8", "ignore") or "[]")
            if not payload:
                _DOUBAN_THROTTLED = time.time()   # 空数组 = 被限流/无结果
            else:
                _DOUBAN_THROTTLED = 0.0
            if isinstance(payload, list) and payload:
                picked = ""
                for item in payload:
                    if not isinstance(item, dict):
                        continue
                    img = str(item.get("img", "") or "").replace("\\/", "/")
                    if img.startswith("//"):
                        img = "https:" + img
                    if not img.startswith("http"):
                        continue
                    if not picked:
                        picked = img
                    if year and str(item.get("year", "")) == str(year):
                        return img
                if picked:
                    return picked
        except Exception:
            pass
        if attempt < tries - 1:
            time.sleep(0.6)
    return ""


def _douban_rexxar(query: str, year: str = "") -> str:
    """豆瓣 rexxar 搜索兜底：取 subjects[].target.cover_url。"""
    try:
        api_url = ("https://m.douban.com/rexxar/api/v2/search?q=%s&type=movie&count=5"
                   % urllib.parse.quote(query))
        req = urllib.request.Request(api_url, headers={
            "User-Agent": _DOUBAN_UA_MOBILE, "Referer": "https://m.douban.com/"})
        with urllib.request.urlopen(req, timeout=8) as r:
            data = json.loads(r.read().decode("utf-8", "ignore") or "{}")
        items = ((data.get("subjects") or {}).get("items") or []) if isinstance(data, dict) else []
        picked = ""
        for it in items:
            t = it.get("target") or {}
            cover = str(t.get("cover_url") or "")
            if not cover:
                continue
            if not picked:
                picked = cover
            if year and str(t.get("year") or "") == str(year):
                return cover
        return picked
    except Exception:
        return ""


_TMDB_TOKEN = (os.environ.get("TMDB_TOKEN", "") or "").strip()
_TMDB_BASES = ["https://api.tmdb.org/3", "https://api.themoviedb.org/3"]


_TMDB_ERR = ""


def _tmdb_lookup(title: str, year: str = "") -> str:
    """用 TMDB 搜海报（中文片名走 language=zh-CN）；未配置 TMDB_TOKEN 时返回 ''。
    带相似度打分，避免 “110” 这类词匹配到无关影片。"""
    global _TMDB_ERR
    if not _TMDB_TOKEN:
        _TMDB_ERR = "no token"
        return ""
    q = str(title or "").strip()
    if not q:
        return ""
    ql = q.lower().strip()
    for base in _TMDB_BASES:
        try:
            url = ("%s/search/multi?api_key=%s&query=%s&language=zh-CN"
                   % (base, _TMDB_TOKEN, urllib.parse.quote(q)))
            req = urllib.request.Request(url, headers={"User-Agent": _DOUBAN_UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=8) as r:
                data = json.loads(r.read().decode("utf-8", "ignore") or "{}")
            results = data.get("results") or [] if isinstance(data, dict) else []
            best_score = 0
            best_path = ""
            first_path = ""
            for it in results:
                if not isinstance(it, dict):
                    continue
                path = str(it.get("poster_path") or "")
                if not path.startswith("/"):
                    continue
                if not first_path:
                    first_path = path
                name = str(it.get("title") or it.get("name") or "").strip()
                nl = name.lower()
                date = str(it.get("release_date") or it.get("first_air_date") or "")
                score = 0
                if nl and nl == ql:
                    score += 4
                elif nl and (nl in ql or ql in nl):
                    score += 2
                elif nl and len(nl) >= 2 and any(tok and tok in nl for tok in ql.split()):
                    score += 1
                if year and date[:4] == str(year):
                    score += 2
                if score > best_score:
                    best_score, best_path = score, path
            if best_path and best_score >= 1:
                return "https://image.tmdb.org/t/p/w342" + best_path
            if first_path and len(q) >= 4:
                # 打分全 0（如罗马字 ↔ 中文译名）时，接受 TMDB 的相关度首条（短词不做兜底）
                return "https://image.tmdb.org/t/p/w342" + first_path
        except Exception as exc:
            _TMDB_ERR = "%s: %s" % (type(exc).__name__, str(exc)[:120])
            continue
    return ""


def _tmdb_lookup_any(candidates: List[str], year: str = "") -> str:
    """并行问 TMDB（最多 4 个候选词），谁先命中用谁（剩下的不阻塞，交给共享线程池慢慢跑完）。"""
    if not _TMDB_TOKEN or not candidates:
        return ""
    try:
        from concurrent.futures import as_completed
        pool = _get_tmdb_pool()
        futures = [pool.submit(_tmdb_lookup, c, year) for c in candidates[:4]]
        for fut in as_completed(futures):
            try:
                hit = fut.result()
            except Exception:
                hit = ""
            if hit:
                return hit
    except Exception as exc:
        print("[host] TMDB 并行查询失败: %s" % exc)
    return ""


def _tmdb_by_id(tid: str) -> str:
    """片名里带 {tmdbid-220102} → 直接查 TMDB 详情拿海报（tv 优先，再 movie）。"""
    if not _TMDB_TOKEN or not tid:
        return ""
    for kind in ("tv", "movie"):
        try:
            url = ("https://api.tmdb.org/3/%s/%s?api_key=%s&language=zh-CN"
                   % (kind, tid, _TMDB_TOKEN))
            req = urllib.request.Request(url, headers={"User-Agent": _DOUBAN_UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=8) as r:
                d = json.loads(r.read().decode("utf-8", "ignore") or "{}")
            path = str(d.get("poster_path") or "")
            if path.startswith("/"):
                return "https://image.tmdb.org/t/p/w342" + path
        except Exception:
            continue
    return ""


def _tmdb_by_imdb(imdb_id: str) -> str:
    """片名里的 tt0109424 → TMDB /find 按 IMDb 号找海报。"""
    if not _TMDB_TOKEN or not imdb_id:
        return ""
    try:
        url = ("https://api.tmdb.org/3/find/%s?api_key=%s&external_source=imdb_id&language=zh-CN"
               % (imdb_id, _TMDB_TOKEN))
        req = urllib.request.Request(url, headers={"User-Agent": _DOUBAN_UA, "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=8) as r:
            d = json.loads(r.read().decode("utf-8", "ignore") or "{}")
        for field in ("tv_results", "movie_results"):
            for it in (d.get(field) or []):
                path = str((it or {}).get("poster_path") or "")
                if path.startswith("/"):
                    return "https://image.tmdb.org/t/p/w342" + path
    except Exception:
        pass
    return ""


def _douban_lookup(title: str, year: str = "", budget: float = 4.0) -> str:
    """查海报：TMDB(有 token) → 豆瓣(多候选 suggest → rexxar) → 空。整条限时 budget 秒。"""
    key = str(title or "").strip()
    if not key:
        return ""
    cache_key = key + "|" + str(year or "")
    now = time.time()
    with _DOUBAN_LOCK:
        hit = _DOUBAN_CACHE.get(cache_key)
        if hit:
            if hit[1]:
                if (now - hit[0]) < _DOUBAN_TTL:
                    return hit[1]
            elif (now - hit[0]) < 300:
                return ""

    img_url = ""
    # 片名里带 TMDB id（{tmdbid-220102} / {tmdb-425274} / tmdbid=...）或 IMDb id（tt0109424）→ 直接查，最准
    m_tmdb = re.search(r"tmdb[^0-9]{0,4}(\d{2,8})", key, re.I)
    if m_tmdb:
        img_url = _tmdb_by_id(m_tmdb.group(1))
    if not img_url:
        m_imdb = re.search(r"\b(tt\d{6,9})\b", key, re.I)
        if m_imdb:
            img_url = _tmdb_by_imdb(m_imdb.group(1))
    if img_url:
        with _DOUBAN_LOCK:
            _DOUBAN_CACHE[cache_key] = (now, img_url)
        return img_url

    candidates = _douban_candidates(key)
    deadline = time.monotonic() + max(1.0, float(budget or 4.0))
    cut_off = False
    if _TMDB_TOKEN:
        img_url = _tmdb_lookup_any(candidates, year)
    if img_url:
        with _DOUBAN_LOCK:
            _DOUBAN_CACHE[cache_key] = (now, img_url)
        return img_url

    for cand in candidates:
        if time.monotonic() > deadline:
            cut_off = True
            break
        img_url = _douban_suggest(cand, year, attempts=1)
        if img_url:
            break
    if not img_url and not cut_off and time.monotonic() < deadline:
        for cand in candidates[:2]:
            if time.monotonic() > deadline:
                cut_off = True
                break
            img_url = _douban_rexxar(cand, year)
            if img_url:
                break
    if img_url:
        with _DOUBAN_LOCK:
            _DOUBAN_CACHE[cache_key] = (now, img_url)
    elif not cut_off:
        # 只有「确实查完没查到」才记负缓存；因超时被打断的下次还能重试
        with _DOUBAN_LOCK:
            _DOUBAN_CACHE[cache_key] = (now, "")
    return img_url


def _poster_debug(title: str) -> Dict[str, Any]:
    """诊断：分别试 TMDB / 豆瓣 suggest / rexxar，返回各自结果或错误。"""
    out: Dict[str, Any] = {"title": title, "tmdb_token": bool(_TMDB_TOKEN),
                           "douban_throttled_ago": (round(time.time() - _DOUBAN_THROTTLED, 1) if _DOUBAN_THROTTLED else None)}
    try:
        out["candidates"] = _douban_candidates(title)
    except Exception as exc:
        out["candidates_err"] = str(exc)[:100]
    try:
        out["tmdb"] = _tmdb_lookup(title, "")[:140]
        out["tmdb_err"] = _TMDB_ERR
    except Exception as exc:
        out["tmdb_exc"] = "%s: %s" % (type(exc).__name__, str(exc)[:120])
    try:
        out["douban_suggest"] = _douban_suggest(title, "", attempts=1)[:140]
    except Exception as exc:
        out["suggest_exc"] = "%s: %s" % (type(exc).__name__, str(exc)[:120])
    try:
        out["douban_rexxar"] = _douban_rexxar(title, "")[:140]
    except Exception as exc:
        out["rexxar_exc"] = "%s: %s" % (type(exc).__name__, str(exc)[:120])
    return out


def _load_baked_posters() -> int:
    """启动时载入 posters.json（预置海报缓存，避免每次部署后都要重新查 3-5 分钟）。"""
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "posters.json")
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
    except Exception:
        return 0
    if not isinstance(data, dict):
        return 0
    now = time.time()
    n = 0
    with _DOUBAN_LOCK:
        for k, v in data.items():
            if isinstance(k, str) and isinstance(v, str) and v.startswith("http") and k not in _DOUBAN_CACHE:
                _DOUBAN_CACHE[k] = (now, v)
                n += 1
    print("[host] 预置海报缓存已载入: %d 条" % n)
    return n


def _douban_peek(title: str, year: str = "") -> str:
    """只读缓存（绝不联网、不排后台队）。"""
    key = str(title or "").strip()
    if not key:
        return ""
    cache_key = key + "|" + str(year or "")
    now = time.time()
    with _DOUBAN_LOCK:
        hit = _DOUBAN_CACHE.get(cache_key)
        if hit:
            if hit[1]:
                return hit[1] if (now - hit[0]) < _DOUBAN_TTL else ""
            if (now - hit[0]) < 300:
                return ""
    return ""


_LOOKUP_POOL = None
_TMDB_POOL = None
_POOL_LOCK = threading.Lock()
_LOOKUP_INFLIGHT: Dict[str, float] = {}


def _get_lookup_pool():
    global _LOOKUP_POOL
    if _LOOKUP_POOL is None:
        with _POOL_LOCK:
            if _LOOKUP_POOL is None:
                from concurrent.futures import ThreadPoolExecutor
                _LOOKUP_POOL = ThreadPoolExecutor(max_workers=6)
    return _LOOKUP_POOL


def _get_tmdb_pool():
    global _TMDB_POOL
    if _TMDB_POOL is None:
        with _POOL_LOCK:
            if _TMDB_POOL is None:
                from concurrent.futures import ThreadPoolExecutor
                _TMDB_POOL = ThreadPoolExecutor(max_workers=20)
    return _TMDB_POOL


_WARM_POOL = None


def _get_warm_pool():
    global _WARM_POOL
    if _WARM_POOL is None:
        with _POOL_LOCK:
            if _WARM_POOL is None:
                from concurrent.futures import ThreadPoolExecutor
                _WARM_POOL = ThreadPoolExecutor(max_workers=6)
    return _WARM_POOL


def _warm_posters_async(pairs: List[Tuple[str, str]]) -> None:
    """预热用：把一批 (标题,年份) 丢给一个小线程池慢慢查（3 并发，带 inflight 去重）。"""
    try:
        pool = _get_warm_pool()
        now = time.time()
        with _DOUBAN_LOCK:
            for (t, y) in pairs:
                key = str(t or "").strip()
                if not key:
                    continue
                ck = key + "|" + str(y or "")
                hit = _DOUBAN_CACHE.get(ck)
                if hit and (hit[1] or (now - hit[0]) < 300):
                    continue
                if _LOOKUP_INFLIGHT.get(ck) and (now - _LOOKUP_INFLIGHT[ck]) < 60:
                    continue
                _LOOKUP_INFLIGHT[ck] = now
                pool.submit(_douban_lookup, key, y, 2.5)
    except Exception as exc:
        print("[host] 预热海报入队失败: %s" % exc)


def _douban_prefetch(pairs: List[Tuple[str, str]], budget: float = 2.0, workers: int = 6) -> None:
    """同步预取：并行查一批 (标题, 年份)，最多等 budget 秒；查到的进缓存，没查完的进后台队列。"""
    todo: List[Tuple[str, str]] = []
    seen = set()
    for t, y in pairs:
        key = str(t or "").strip()
        if not key:
            continue
        ck = key + "|" + str(y or "")
        if ck in seen:
            continue
        seen.add(ck)
        now = time.time()
        with _DOUBAN_LOCK:
            hit = _DOUBAN_CACHE.get(ck)
            if hit and (hit[1] or (now - hit[0]) < 300):
                continue
        todo.append((key, y))
    if not todo:
        return
    try:
        from concurrent.futures import wait as _wait
        pool = _get_lookup_pool()
        futures = []
        now2 = time.time()
        with _DOUBAN_LOCK:
            for (t, y) in todo:
                ck = t + "|" + str(y or "")
                if _LOOKUP_INFLIGHT.get(ck) and (now2 - _LOOKUP_INFLIGHT[ck]) < 30:
                    continue
                _LOOKUP_INFLIGHT[ck] = now2
                futures.append(pool.submit(_douban_lookup, t, y, 2.0))
        if futures:
            _wait(futures, timeout=max(0.3, float(budget)))
    except Exception as exc:
        print("[host] 海报预取异常: %s" % exc)
    left = [(t, y) for (t, y) in todo if not _douban_peek(t, y)]
    if left:
        _douban_warm(left)


def _douban_cached(title: str, year: str = "") -> str:
    """只读缓存，绝不等网络：去重后丢进后台队列，由单 worker 慢慢查（避免豆瓣限流）。"""
    key = str(title or "").strip()
    if not key:
        return ""
    cache_key = key + "|" + str(year or "")
    now = time.time()
    with _DOUBAN_LOCK:
        hit = _DOUBAN_CACHE.get(cache_key)
        if hit:
            if hit[1]:
                return hit[1] if (now - hit[0]) < _DOUBAN_TTL else ""
            if (now - hit[0]) < 300:
                return ""
    _douban_warm([(key, year)])
    return ""


_DOUBAN_Q: "queue.Queue" = queue.Queue(maxsize=4000)
_DOUBAN_SEEN: Dict[str, float] = {}
_DOUBAN_WORKER_STARTED = False


def _douban_worker() -> None:
    while True:
        item = _DOUBAN_Q.get()
        try:
            t, y = item
            _douban_lookup(t, y, budget=2.5)
        except Exception:
            pass
        finally:
            try:
                _DOUBAN_Q.task_done()
            except Exception:
                pass
        time.sleep(0.05)


def _douban_warm(pairs: List[Tuple[str, str]]) -> None:
    """把 (标题, 年份) 加入后台查询队列（去重、丢弃太久以前的重复）。"""
    global _DOUBAN_WORKER_STARTED
    if not _DOUBAN_WORKER_STARTED:
        with _DOUBAN_LOCK:
            if not _DOUBAN_WORKER_STARTED:
                for _i in range(4):
                    th = threading.Thread(target=_douban_worker, daemon=True)
                    th.start()
                _DOUBAN_WORKER_STARTED = True
    now = time.time()
    for t, y in pairs:
        key = str(t or "").strip()
        if not key:
            continue
        cache_key = key + "|" + str(y or "")
        with _DOUBAN_LOCK:
            seen = _DOUBAN_SEEN.get(cache_key)
            if seen and (now - seen) < 1800:
                continue
            _DOUBAN_SEEN[cache_key] = now
            if len(_DOUBAN_SEEN) > 5000:
                for k in list(_DOUBAN_SEEN)[:2000]:
                    del _DOUBAN_SEEN[k]
        try:
            _DOUBAN_Q.put_nowait((key, y))
        except Exception:
            break


_IMG_CACHE: Dict[str, Tuple[float, bytes, str]] = {}
_IMG_LOCK = threading.Lock()
_IMG_TTL = 6 * 3600


def _fetch_image(url: str, referer: str = "") -> Tuple[bytes, str]:
    """带 Referer 拉图片（豆瓣 418 防盗链 / 外站图床），带 6 小时内存缓存。"""
    u = str(url or "").strip()
    if not u:
        return b"", "image/jpeg"
    host = (urllib.parse.urlparse(u).hostname or "").lower()
    ok_host = (host.endswith("doubanio.com") or host.endswith("douban.com") or host.endswith("tmdb.org"))
    if not ok_host and referer:
        ok_host = True     # 外站封面（/img?u=...&k=feikuai）：带了 referer 白名单，允许拉任意图床
    if not ok_host:
        return b"", "image/jpeg"
    now = time.time()
    with _IMG_LOCK:
        hit = _IMG_CACHE.get(u)
        if hit and (now - hit[0]) < _IMG_TTL:
            return hit[1], hit[2]
    data, ctype = b"", "image/jpeg"
    try:
        req = urllib.request.Request(u, headers={
            "User-Agent": _DOUBAN_UA, "Referer": referer or "https://movie.douban.com/"})
        with urllib.request.urlopen(req, timeout=10) as r:
            ctype = r.headers.get("Content-Type") or "image/jpeg"
            data = r.read()
    except Exception as exc:
        print("[host] 拉豆瓣图片失败 %s: %s" % (u, exc))
    if data:
        with _IMG_LOCK:
            _IMG_CACHE[u] = (now, data, ctype)
            if len(_IMG_CACHE) > 2000:
                for k in list(_IMG_CACHE)[:800]:
                    del _IMG_CACHE[k]
    return data, ctype


def _poster_url(vod: Dict[str, Any], base: str = "") -> str:
    title = _poster_name(vod)
    if not title:
        return ""
    if base:
        return base + "/cover.png?t=" + urllib.parse.quote(title, safe="")
    return "https://placehold.co/600x840/0b1120/6ea8fe/png?text=" + urllib.parse.quote(title, safe="")


_COLLECTION_HINTS = ("合集", "系列", "全集", "合辑", "套装", "top250", "全6部", "全 6 部", "多部")


def _is_collection_name(name: str) -> bool:
    """合集/系列 类资源没有单一海报（别拿其中一部顶上去），保留文字封面。"""
    low = str(name or "").lower()
    return any(h in low for h in _COLLECTION_HINTS)


_FAST_BUILD = False   # 预热时置 True：跳过 1 秒同步预取，海报交给后台队列


def _poster_lookup_key(it: Dict[str, Any]) -> Tuple[str, str]:
    """海报查询用的 (标题, 年份)：用原始 vod_name（_poster_name 会清坏 [4K] 类标题）。"""
    raw_name = str(it.get("vod_name", "") or "").strip()
    title = raw_name or _poster_name(it, limit=0)
    year = str(it.get("vod_year", "") or "")
    if not year:
        matched = re.search(r"(?:19|20)\d{2}", raw_name)
        year = matched.group(0) if matched else ""
    return title, year


def _reposter(items: List[Any], base: str) -> List[Any]:
    """缓存响应复用时，按当前海报缓存把文字封面升级成海报（纯内存查，很快）。"""
    for it in items:
        if not isinstance(it, dict):
            continue
        pic = str(it.get("vod_pic", "") or "")
        if "/cover.png" not in pic:
            continue
        title, year = _poster_lookup_key(it)
        durl = _douban_peek(title, year) if title else ""
        if durl and base:
            it["vod_pic"] = base + "/img?u=" + urllib.parse.quote(durl, safe="")
    return items


def _with_poster(items: List[Any], base: str = "", fast: bool = False) -> List[Any]:
    """给缺封面的条目补海报：
    1) 查内存缓存（有就用 /img 代理海报）；
    2) 没命中 → 先给文字封面，并**同步预取 2 秒**（并行查），能查到的当场替换成海报；
    3) 2 秒还没查完的丢后台队列，下次请求就到位。"""
    pending: List[Tuple[Dict[str, Any], str, str]] = []
    for it in items:
        if not isinstance(it, dict):
            continue
        pic = str(it.get("vod_pic", "") or "")
        if not (pic.endswith("favicon.ico") or pic == "" or "/cover.png" in pic):
            continue
        title = _poster_name(it, limit=0)
        # 查海报用「原始片名」生成候选词（_poster_name 会把 “[4K]…” 类杂项清坏）
        raw_name = str(it.get("vod_name", "") or "").strip()
        lookup_title = raw_name or title
        year = str(it.get("vod_year", "") or "")
        if not year:
            matched = re.search(r"(?:19|20)\d{2}", raw_name)
            year = matched.group(0) if matched else ""
        durl = _douban_peek(lookup_title, year) if lookup_title else ""
        if durl and base:
            it["vod_pic"] = base + "/img?u=" + urllib.parse.quote(durl, safe="")
        else:
            alt = _poster_url(it, base)
            if alt:
                it["vod_pic"] = alt
            if lookup_title and base:
                pending.append((it, lookup_title, year))
    if pending and not fast:
        _douban_prefetch([(t, y) for (_it, t, y) in pending], budget=1.2, workers=10)
        for it, title, year in pending:
            durl = _douban_peek(title, year)
            if durl:
                it["vod_pic"] = base + "/img?u=" + urllib.parse.quote(durl, safe="")
    return items


# ---- 服务器端生成封面（不依赖外网，手机能直接连到本接口源）----
_COVER_CACHE: Dict[str, bytes] = {}
_COVER_ERR = ""
_COVER_LOCK = threading.Lock()
_COVER_FONTS = [
    "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc",
    "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
    "/usr/share/fonts/truetype/noto/NotoSansCJK-Regular.ttc",
    "/usr/share/fonts/truetype/wqy/wqy-microhei.ttc",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
]


def _pick_cover_font(size: int):
    try:
        from PIL import ImageFont
    except Exception:
        return None
    for path in _COVER_FONTS:
        try:
            return ImageFont.truetype(path, size)
        except Exception:
            continue
    try:
        return ImageFont.load_default()
    except Exception:
        return None


def _wrap_cover_title(title: str, per_line: int = 8, max_lines: int = 4) -> List[str]:
    t = str(title or "").strip() or "MediaHub"
    return [t[i:i + per_line] for i in range(0, min(len(t), per_line * max_lines), per_line)] or ["MediaHub"]


def _make_cover(title: str) -> bytes:
    """用 PIL 画一张 600x840 的深色标题海报，返回 PNG 字节。失败返回 b''。"""
    global _COVER_ERR
    key = str(title or "")
    with _COVER_LOCK:
        if key in _COVER_CACHE:
            return _COVER_CACHE[key]
    data = b""
    try:
        from PIL import Image, ImageDraw
        import io
        W, H = 600, 840
        img = Image.new("RGB", (W, H), (11, 17, 32))
        draw = ImageDraw.Draw(img)
        draw.rectangle([0, 0, W, 14], fill=(76, 141, 255))
        lines = _wrap_cover_title(key)
        n = len(lines)
        size = 104 if n == 1 else (88 if n == 2 else (72 if n == 3 else 58))
        max_chars = max(len(x) for x in lines) or 1
        size = min(size, max(40, int((W - 96) / max_chars)))   # 长标题自适应缩小，避免超出画布
        font = _pick_cover_font(size)
        line_h = int(size * 1.28)
        y = (H - line_h * n) // 2 - 24
        for ln in lines:
            try:
                bbox = draw.textbbox((0, 0), ln, font=font)
                w = bbox[2] - bbox[0]
            except Exception:
                w = size * len(ln)
            draw.text(((W - w) // 2, y), ln, font=font, fill=(234, 241, 255))
            y += line_h
        try:
            f2 = _pick_cover_font(26)
            draw.text((40, H - 68), "MediaHub", font=f2, fill=(120, 150, 200))
        except Exception:
            pass
        buf = io.BytesIO()
        img.save(buf, format="PNG")
        data = buf.getvalue()
    except Exception as exc:
        print("[host] 生成封面失败: %s" % exc)
        _COVER_ERR = "%s: %s" % (type(exc).__name__, exc)
        data = b""
    with _COVER_LOCK:
        _COVER_CACHE[key] = data
        if len(_COVER_CACHE) > 3000:
            for k in list(_COVER_CACHE)[:1000]:
                del _COVER_CACHE[k]
    return data


def resolve_play(play_id: str, flag: str = "") -> str:
    """把剧集 id 解析成最终播放直链（调 spider.playerContent → /dav URL）。"""
    try:
        result = SPIDER.playerContent(flag or "MediaHub", play_id)
    except Exception as exc:
        print("[host] playerContent 异常: %s" % exc)
        return ""
    if isinstance(result, dict):
        return str(result.get("url", "") or "")
    return ""


_VOD_CACHE: Dict[str, Tuple[float, Any]] = {}
_VOD_CACHE_TTL = 600.0
_VOD_CACHE_LOCK = threading.Lock()


_HOT_CLASSES: Dict[str, float] = {}   # 最近被访问过的分类 tid -> 时间
_DEEPEST_PAGE: Dict[str, int] = {}      # 用户滑到过的最深页码
_REFRESHING: Dict[str, float] = {}


def _spawn_refresh(qs: Dict[str, List[str]], key: str) -> None:
    """后台刷新一个缓存项（同一 key 最多一个刷新线程，60 秒内不重复）。"""
    now = time.time()
    with _VOD_CACHE_LOCK:
        last = _REFRESHING.get(key)
        if last and (now - last) < 60:
            return
        _REFRESHING[key] = now

    def _run() -> None:
        try:
            _warm_one(qs)
        except Exception as exc:
            print("[host] 后台刷新失败 %s: %s" % (key[:40], exc))
        finally:
            with _VOD_CACHE_LOCK:
                _REFRESHING.pop(key, None)

    threading.Thread(target=_run, daemon=True).start()


def _prefetch_next(qs: Dict[str, List[str]]) -> None:
    """看完第 N 页时，后台把第 N+1、N+2 页也抓出来 —— 用户一直往下滑都不会卡。"""
    if not _first(qs, "t", "tid", "type"):
        return
    pg = _to_int(_first(qs, "pg", "page", default="1"), 1)
    for step in (1, 2, 3):
        nxt = dict(qs)
        nxt["pg"] = [str(pg + step)]
        nxt.pop("page", None)
        k = _vod_cache_key(nxt)
        with _VOD_CACHE_LOCK:
            if k in _VOD_CACHE:
                continue
        _spawn_refresh(nxt, k)


def _vod_cache_key(qs: Dict[str, List[str]]) -> str:
    return "ac=%s|pg=%s|t=%s|wd=%s|ids=%s" % (
        _first(qs, "ac", default="list").lower(),
        _to_int(_first(qs, "pg", "page", default="1"), 1),
        _first(qs, "t", "tid", "type"),
        _first(qs, "wd", "keyword", "k", "key"),
        _first(qs, "ids", "id"),
    )


def _warm_one(qs: Dict[str, List[str]]) -> None:
    """后台预热：强制重建并写缓存（不走缓存读，保证数据新鲜）。上游失败(空列表)不写缓存。
    fast=True：不查海报（列表先缓存，海报等用户真看这页时再补）。"""
    data = None
    for attempt in range(2):
        data = _handle_vod_core(qs, "{BASE}", fast=True)
        if data.get("list"):
            break
        if attempt == 0:
            time.sleep(1.0)
    if not data or not data.get("list"):
        return                      # 抓失败不写缓存（避免把空页写进缓存 → 播放器以为没数据）
    with _VOD_CACHE_LOCK:
        _VOD_CACHE[_vod_cache_key(qs)] = (time.time(), copy.deepcopy(data))
    # 列表缓存好之后，后台把这一页的海报也查掉（只对「用户走到附近」的页做，别把预热池灌满）
    try:
        _t = str(_first(qs, "t", "tid", "type") or "")
        _pg = _to_int(_first(qs, "pg", "page", default="1"), 1)
        _near = _pg <= max(1, _DEEPEST_PAGE.get(_t, 0) + 1)
        if _near:
            pairs = []
            for it in (data.get("list") or []):
                if isinstance(it, dict):
                    title, year = _poster_lookup_key(it)
                    if title:
                        pairs.append((title, year))
            if pairs:
                _warm_posters_async(pairs)
    except Exception:
        pass


def handle_vod(qs: Dict[str, List[str]], base_url: str = "") -> Dict[str, Any]:
    """CMS 接口响应缓存（10 分钟）：翻页/重进秒回。base_url 用 {BASE} 占位，避免缓存绑定 host。"""
    key = _vod_cache_key(qs)
    now = time.time()
    _hot_tid = _first(qs, "t", "tid", "type")
    if _hot_tid:
        _HOT_CLASSES[str(_hot_tid)] = now
        _pg_now = _to_int(_first(qs, "pg", "page", default="1"), 1)
        if _pg_now > _DEEPEST_PAGE.get(str(_hot_tid), 0):
            _DEEPEST_PAGE[str(_hot_tid)] = _pg_now
    with _VOD_CACHE_LOCK:
        hit = _VOD_CACHE.get(key)
    if hit:
        if (now - hit[0]) >= _VOD_CACHE_TTL:
            _spawn_refresh(qs, key)          # 过期：先回旧数据，后台刷新（stale-while-revalidate）
        _prefetch_next(qs)                   # 顺手把后两页也备好（无限下滑）
        data = copy.deepcopy(hit[1])
        _with_poster(data.get("list") or [], base_url)   # 缓存里的文字封面 → 现查海报补上（最多等 1s）
        return data
    data = _handle_vod_core(qs, base_url)
    with _VOD_CACHE_LOCK:
        _VOD_CACHE[key] = (now, copy.deepcopy(data))
        if len(_VOD_CACHE) > 600:
            for k in list(_VOD_CACHE)[:250]:
                del _VOD_CACHE[k]
    _reposter(data.get("list") or [], base_url)
    _prefetch_next(qs)          # 新抓的这一页看完了 → 提前备好后面两页
    return data


def _handle_vod_core(qs: Dict[str, List[str]], base_url: str = "", fast: bool = False) -> Dict[str, Any]:
    ac = _first(qs, "ac", default="list").lower()
    page = max(1, _to_int(_first(qs, "pg", "page", default="1"), 1))
    ids = _first(qs, "ids", "id")
    keyword = _first(qs, "wd", "keyword", "k", "key")
    type_id = _first(qs, "t", "tid", "type")

    # ---- 详情（必须带 ids）----
    if ids:
        items = _with_poster(_rewrite_play_urls(_detail_items(ids), base_url), base_url, fast)
        return {
            "code": 1,
            "msg": "数据列表",
            "page": 1,
            "pagecount": 1,
            "limit": str(len(items) or 1),
            "total": len(items),
            "list": items,
        }

    # ---- 搜索（注意：影视仓搜索会发 ac=detail&wd=xxx，不能当详情处理）----
    if keyword:
        try:
            result = SPIDER.searchContent(key=keyword, pg=page)
        except TypeError:
            result = SPIDER.searchContent(keyword, str(page))
        except Exception as exc:
            print("[host] 搜索失败: %s" % exc)
            result = {}
        items = _with_poster(_as_list(result), base_url, fast)
        pagecount, total, limit = _paging_from(result, page, len(items))
        return _wrap_list(items, page, pagecount, total, limit)

    # ---- 分类 / 首页 ----
    if type_id:
        tid = resolve_tid(type_id)
        try:
            result = SPIDER.categoryContent(tid, str(page), False, {})
        except Exception as exc:
            print("[host] 分类失败 %s: %s" % (tid, exc))
            result = {}
        if not _as_list(result) and page > 1:
            # 上游偶发失败会返回空列表 → 播放器会以为「没有更多数据」，重试一次
            time.sleep(0.6)
            try:
                result = SPIDER.categoryContent(tid, str(page), False, {})
            except Exception:
                pass
        items = _with_poster(_as_list(result), base_url, fast)
        pagecount, total, limit = _paging_from(result, page, len(items))
        response = _wrap_list(items, page, pagecount, total, limit)
        if ac in ("list", "class"):
            response["class"] = public_classes()
        return response

    # ---- 无 t 无 wd：首页第一页 + 分类 ----
    tids = [item["_tid"] for item in get_classes()] or ["latest"]
    result: Any = {}
    try:
        result = SPIDER.categoryContent(tids[0], "1", False, {})
    except Exception as exc:
        print("[host] 首页失败: %s" % exc)
        try:
            result = SPIDER.homeContent(False)
        except Exception:
            result = {}
    items = _with_poster(_as_list(result), base_url, fast)
    pagecount, total, limit = _paging_from(result, 1, len(items))
    response = _wrap_list(items, 1, pagecount, total, limit)
    response["class"] = public_classes()
    return response


# --------------------------------------------------------------------
# TVBox 配置
# --------------------------------------------------------------------

# 影视仓/ TVBox 的「配置地址」需要一个 spider jar 才会认为配置有效（纯 CMS 站用不到它，
# 但配置里没有 spider 会被判「接口无效」，spider 为空串又会「jar加载失败」）。
# 为了让手机端下载 jar 100% 稳定（不依赖外部域名），宿主自己在 /spider.jar 提供这份 jar：
# 首次请求时从公开源下载并校验 md5 后缓存；配置里的 spider 写成 http://<本机>/spider.jar;md5;<md5>。
# 注意：每个源有各自的 md5（不同 jar），所以按 (url, md5) 配对。
SPIDER_JARS = [
    ("https://raw.liucn.cc/box/fty.jar", "3d161697458ecbcd2651a749db761ba1"),
    ("https://img2.gelonghui.com/library/e8e98-1943892b-5e65-47df-a8e0-5e11db6adde1.png", "e8e98bebfbddd850cf4e8cff101c3e58"),
]

_JAR_CACHE: Optional[bytes] = None
_JAR_MD5: Optional[str] = None
_JAR_LOCK = threading.Lock()


def get_spider_jar() -> Optional[bytes]:
    """按顺序尝试公开的 TVBox 标准 spider jar（dex jar），各自校验 md5 后缓存到内存。"""
    global _JAR_CACHE, _JAR_MD5
    if _JAR_CACHE is not None:
        return _JAR_CACHE
    with _JAR_LOCK:
        if _JAR_CACHE is not None:
            return _JAR_CACHE
        for url, expected_md5 in SPIDER_JARS:
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
                with urllib.request.urlopen(req, timeout=30) as resp:
                    chunk = resp.read()
            except Exception as exc:
                print("[host] 下载 spider jar 失败 %s: %s" % (url, exc))
                continue
            actual_md5 = hashlib.md5(chunk).hexdigest() if chunk else ""
            if chunk and actual_md5 == expected_md5:
                _JAR_CACHE = chunk
                _JAR_MD5 = expected_md5
                print("[host] spider jar 已就绪: %d 字节, md5=%s (来源 %s)" % (len(chunk), expected_md5, url))
                return _JAR_CACHE
            print("[host] spider jar md5 不匹配（期望 %s 实得 %s），换下一个源: %s" % (expected_md5, actual_md5, url))
        print("[host] 所有 spider jar 源均不可用（网络连不上公开源）")
        return None


# --------------------------------------------------------------------
# 免扫4K 专区（移植自 EasyTV 公开配置，20 个站点；jar 由本宿主代理 /easyjar）
# --------------------------------------------------------------------
EASY_JAR_URL = "https://s1.tuoguanyun.cn/autoupload/f/0s7l7/20261223/KWW2/0X0/easy12.23-1.png"
EASY_JAR_MD5 = "4180420526d70160333d3badbbaf05fe"
_EASY_JAR: Optional[bytes] = None
_EASY_JAR_LOCK = threading.Lock()

EASY_BUNDLE_JSON = r'''{"sites": [{"key": "河豚影视", "name": "气泡鱼 | 免扫4K", "type": 3, "api": "csp_AppHT", "searchable": 1, "quickSearch": 1, "filterable": 1}, {"key": "热播影视", "name": "热映 | 免扫4K", "type": 3, "api": "csp_AppRJ", "searchable": 1, "quickSearch": 1, "filterable": 0, "ext": {"url": "http://v.rbotv.cn"}}, {"key": "一起影视", "name": "一起看 | 免扫4K", "type": 3, "api": "csp_AppYQK", "searchable": 1, "quickSearch": 1, "filterable": 0}, {"key": "天鹅", "name": "‌鸿鹄 | 免扫4K", "type": 3, "api": "csp_AppTe", "searchable": 1, "quickSearch": 1, "filterable": 0}, {"key": "咕噜", "name": "轱辘 | 免扫4K", "type": 3, "api": "csp_Gulu", "searchable": 1, "quickSearch": 1, "filterable": 1}, {"key": "极影", "name": "极致 | 免扫4K", "type": 3, "api": "https://gh-proxy.com/https://raw.githubusercontent.com/EasyXC/EasyTVbox/main/js/极影.js", "searchable": 1, "quickSearch": 1, "filterable": 1, "changeable": 1, "playable": 1, "ext": "http://cmsyun2.qijiyun.vip/api.php/app/"}, {"key": "韩圈", "name": "韩流 | 免扫4K", "type": 3, "api": "csp_Hxq", "searchable": 1, "quickSearch": 1, "filterable": 1}, {"key": "多多apk", "name": "满满 | 免扫4K", "type": 3, "api": "csp_YunDuo", "searchable": 1, "quickSearch": 1, "filterable": 1, "ext": {"host": "https://dduotv.com", "id": "WF-2c064bc5b3400788f31b848849bc3a60f835423ba2dfe69d7ea93974c216e4f2", "dev": "com.web.player", "sk": "WEB-50a8e9c84a1dc05669a692ded99a2dac46527229e607a7be15db88dbc59059d1", "x_client": "8f3d2a1c7b6e5d4c9a0b1f2e3d4c5b6a", "web-sign": "ddtvf65f3a83d8d9ad6f"}}, {"key": "师兄", "name": "大徒弟 | 免扫4K", "type": 3, "api": "csp_AppV7", "ext": {"host": "http://appp.dsx.ac/ndsx.php", "version": "4.0.6", "version_number": "4006", "pk_id": "com.qdsj.zxt.hzjc", "build_time": "1790053427039", "sign_md5": "56a4bb80bd67422e9c5b48f003d445c8", "apk_length": "59954699", "platform": "", "platform_version": "TP1A.220624.014", "user_agent": "Dart/3.11 (dart:io)", "private_key": "MIICdgIBADANBgkqhkiG9w0BAQEFAASCAmAwggJcAgEAAoGBAO9omsi+ys7fmBH3w1d0DfvRAQlj0wLB1BI3Xsb9WSiu4lEc1Me+XubnzTxaQPCBbnuZURerRrO981n9GhsQkDcWmtW+X1mpCllOWt8bbnWwKPsHqemRFxncDWE/d0nA9yrZn6nLVy/J7DJ3cVJlIs9bNLArqEiR8KVrAf1PNSLXAgMBAAECgYBGPn3z2q8s5cP7uaOSHFYiBZ/1PlniXDa6JY7ked9YJX/35qqz9LJps6evRpf5OTDOiRyXAkUbZedqBu5K9KArSGVyxp/Vym4b0siEVeM8qq9Gbf74lHPH+L+X/NmXemydwZHR1lU9PiLJVMsh8o6aAazkB8ijZcsNMyYZUSH36QJBAPvHq511Uz45lx5BtVSZClcUnqPRFSmNnRdjATikDzFTObemnGJU3eL/7VIPWtjEj9LvGP/WyX6gyo1zKc8BRtUCQQDza9oFnSmMHPkvrll/zMxcy3FeOTW0hctBhdIMbBmjJJyhlfTmBOvxwm8I91F05ydkSZ1yLuLhAjLxbjqs2fD7AkB/KOHQvW+UTqu22ULGfiCNyFkyrSc9/EqphBQa0ijmJX1R9nCm7Ou/eLgYKK8eKW/l/WGn3IeZT4XdGJu185QdAkBthqmivQRktuSoP5qlllCdsCxiaPtxLoI2CTBpxnoCngab7g0zMiO3s/Sh5CYSo69lwHnHVrFe7M5fM2nTPHzhAkEAiJETUvYFwCVKNGTYMzUg7v3QblqYXB+IhzcU37sHZOn6a46V5eJDadavIvuEmoxJHWTybi+1ZkN7LeUUg4ylCw=="}}, {"key": "剧圈99", "name": "剧坛 | 免扫4K", "type": 3, "api": "csp_App99", "ext": {"host": "http://124.221.3.182:19987/app/bn", "versionName": "1.2.0", "name": "剧圈圈", "package": "com.qingtangxiaozhuan.xyz", "buildNumber": "2002", "buildSignature": "054FA8DDA4319C6B6A9B954CA5777541C993F00B1B0BD4394F7EDE48184C4594"}}, {"key": "半日99", "name": "半日暇 | 免扫4K", "type": 3, "api": "csp_App99", "ext": {"host": "http://103.217.190.91:19987/app/bn", "versionName": "3.5.8", "name": "半日闲", "package": "com.yf.lelian", "buildNumber": "2001", "buildSignature": "A40DA80A59D170CAA950CF15C18C454D47A39B26989D8B640ECD745BA71BF5DC"}}, {"key": "天堂", "name": "影乐园 | 免扫4K", "type": 3, "api": "csp_AppDrama", "searchable": 1, "quickSearch": 1, "filterable": 1, "ext": {"appName": "电影天堂", "publicKey": "MIGfMA0GCSqGSIb3DQEBAQUAA4GNADCBiQKBgQCduNEnfxGaLuQRk5ABzXHhPV43zi00sCHjLo8BYc+Wi6xXm2b4v0i28Sq4WlNCKhseft9fz8kO/qLr6/022o1RcuOU7e4GFL3U9WnNODwRBYSYWd+K8nqpI/tAUDmZEBGRWqjrc7x6aMl3A+xpnWkLbPCLsuhbuuUE3tv09oeOpwIDAQAB", "dataKey": "D2KREWRIBVNAUJJYEDL4VFHOY2Q0PQ==", "dataIv": "OC1A06E197EF10CF3F6058CA7A803B5E", "pkg": "com.dytiantang.one", "host": "", "site": "https://dyttandroid04-1372779881.cos.ap-shanghai.myqcloud.com/app_dyttandroid.txt", "version": "3.0.0.7", "decrypt": "1"}}, {"key": "苹果", "name": "青苹 | 免扫4K", "type": 3, "api": "csp_AppDrama", "searchable": 1, "quickSearch": 1, "filterable": 1, "ext": {"appName": "小苹果", "commonKey": "ed5fdsgucxumegqa", "publicKey": "MIGfMA0GCSqGSIb3DQEBAQUAA4GNADCBiQKBgQCduNEnfxGaLuQRk5ABzXHhPV43zi00sCHjLo8BYc+Wi6xXm2b4v0i28Sq4WlNCKhseft9fz8kO/qLr6/022o1RcuOU7e4GFL3U9WnNODwRBYSYWd+K8nqpI/tAUDmZEBGRWqjrc7x6aMl3A+xpnWkLbPCLsuhbuuUE3tv09oeOpwIDAQAB", "dataKey": "S0VNDTJHOFHHCNMRAW5IV2TOS2PBPQ==", "dataIv": "OC1A06E197EF10CF3F6058CA7A803B5E", "pkg": "com.juechufsh.android.xpg1", "host": "", "site": "https://xpgandroid03-1372779881.cos.ap-beijing.myqcloud.com/app_xpg_android.txt", "version": "1.0.0.3", "decrypt": "1"}}, {"key": "橘汁", "name": "橘浆 | 免扫4K", "type": 3, "api": "csp_AppJZ", "searchable": 1, "quickSearch": 1, "filterable": 1}, {"key": "华谊", "name": "华友 | 免扫4K", "type": 3, "api": "csp_AppDrama", "searchable": 1, "quickSearch": 1, "filterable": 1, "ext": {"appName": "华谊", "publicKey": "MIGfMA0GCSqGSIb3DQEBAQUAA4GNADCBiQKBgQCr8SzZhjYy+rsya1K09t8d2K50pWFoBkgUqMpKOiW+3IEVKd4eTdvg9RSOjQ82kypL6R9BnsmrS1V8s4PVDwjQbUtYhTPPC9Hz16qY7rpD6m0d2vr09/UpWQ5uOy9PR0QTrsioveZ+DIe9jc3C+zBCu/kZSY/R8stwJoiitki3gwIDAQAB", "dataKey": "V04XQZNYRWN6T0JODZFIAG5CTZB3PT0=", "dataIv": "OC1A06E197EF10CF3F6058CA7A803B5E", "pkg": "com.lxf.sncgtzxyx", "host": "", "site": "https://1851089669.cdn.123clouddisk.com/1851089669/44107727", "version": "6.0.0.1", "decrypt": "0"}}, {"key": "蓝鹰", "name": "苍鹰 | 免扫4K", "type": 3, "api": "csp_AppQi", "searchable": 1, "changeable": 1, "ext": {"site": "https://xinlanyinghb.oss-cn-wuhan-lr.aliyuncs.com/lysjzx.txt", "dataKey": "URTv126FWgep6QQy", "dataIv": "URTv126FWgep6QQy", "init": "initV122", "ua": "okhttp/3.10.0"}}, {"key": "蓝鸟", "name": "青鸟 | 免扫4K", "type": 3, "api": "csp_AppQi", "searchable": 1, "changeable": 1, "ext": {"site": "https://lanyingjisu.oss-cn-wuhan-lr.aliyuncs.com/lyjszx.txt", "dataKey": "oW5UxZ5kWVr1DI69", "dataIv": "oW5UxZ5kWVr1DI69", "init": "initV122", "ua": "okhttp/3.10.0"}}, {"key": "星缘", "name": "星缘 | 免扫4K", "type": 3, "api": "csp_AppGet", "searchable": 1, "changeable": 1, "ext": {"site": "https://ys.vidz.asia/yz.txt", "dataKey": "29f93259f461f29c", "dataIv": "29f93259f461f29c"}}, {"key": "魔方", "name": "幻方 | 免扫4K", "type": 3, "api": "csp_AppGet", "searchable": 1, "changeable": 1, "ext": {"url": "https://www.douy32mf.top", "dataKey": "1234567887654321", "dataIv": "1234567887654321"}}, {"key": "Easy-EmbyJS", "name": "简易 | Emby免扫4K", "type": 3, "api": "https://gh-proxy.com/https://raw.githubusercontent.com/EasyXC/EasyTVbox/main/js/Emby-Easy.js", "searchable": 1, "changeable": 1, "quickSearch": 1, "filterable": 1}], "parses": [{"name": "聚合", "type": 3, "url": "Web"}, {"name": "自定义解析（配置中心设置）", "type": 1, "url": "http://127.0.0.1:9978/proxy?do=jxp&url="}, {"name": "虾米", "type": 0, "url": "https://jx.xmflv.com/?url=", "ext": {"header": {"user-agent": "Mozilla/5.0 (Linux; Android 13; V2049A Build/TP1A.220624.014; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/116.0.0.0 Mobile Safari/537.36"}}}, {"name": "云解", "type": 0, "url": "https://yparse.ik9.cc/index.php?url=", "ext": {"header": {"user-agent": "Mozilla/5.0 (Linux; Android 13; V2049A Build/TP1A.220624.014; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/116.0.0.0 Mobile Safari/537.36"}}}, {"name": "咸鱼", "type": 0, "url": "https://jx.xymp4.cc/?url=", "ext": {"header": {"user-agent": "Mozilla/5.0 (Linux; Android 13; V2049A Build/TP1A.220624.014; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/116.0.0.0 Mobile Safari/537.36"}}}, {"name": "淘片", "type": 0, "url": "https://jx.yparse.com/index.php?url=", "ext": {"header": {"user-agent": "Mozilla/5.0 (Linux; Android 13; V2049A Build/TP1A.220624.014; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/116.0.0.0 Mobile Safari/537.36"}}}, {"name": "冰豆", "type": 0, "url": "https://bd.jx.cn/?url=", "ext": {"header": {"user-agent": "Mozilla/5.0 (Linux; Android 13; V2049A Build/TP1A.220624.014; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/116.0.0.0 Mobile Safari/537.36"}}}, {"name": "七七", "type": 0, "url": "https://jx.77flv.cc/?url=", "ext": {"header": {"user-agent": "Mozilla/5.0 (Linux; Android 13; V2049A Build/TP1A.220624.014; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/116.0.0.0 Mobile Safari/537.36"}}}, {"name": "盘古", "type": 0, "url": "https://www.playm3u8.cn/jiexi.php?url=", "ext": {"header": {"user-agent": "Mozilla/5.0 (Linux; Android 13; V2049A Build/TP1A.220624.014; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/116.0.0.0 Mobile Safari/537.36"}}}, {"name": "夜幕", "type": 0, "url": "https://yemu.xyz/?url=", "ext": {"header": {"user-agent": "Mozilla/5.0 (Linux; Android 13; V2049A Build/TP1A.220624.014; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/116.0.0.0 Mobile Safari/537.36"}}}, {"name": "AB", "type": 0, "url": "http://jx.abplayer.top/?url="}], "lives": [{"name": "Easy央广", "type": 0, "url": "https://gh-proxy.com/https://raw.githubusercontent.com/EasyXC/EasyTVbox/main/api/tv.png", "timeout": 10, "changeable": 1, "playerType": 2}, {"name": "央广", "type": 0, "url": "http://129.204.52.87:1800", "timeout": 10, "changeable": 1, "playerType": 2}, {"name": "央广-聚合", "type": 0, "url": "http://45.192.97.170:5211/801210", "timeout": 10, "changeable": 1, "playerType": 2}], "flags": ["youku", "优酷", "优 酷", "优酷视频", "qq", "腾讯", "腾 讯", "腾讯视频", "iqiyi", "qiyi", "奇艺", "爱奇艺", "爱 奇 艺", "m1905", "xigua", "letv", "leshi", "乐视", "乐 视", "sohu", "搜狐", "搜 狐", "搜狐视频", "tudou", "pptv", "mgtv", "芒果", "imgo", "芒果TV", "芒 果 T V", "bilibili", "哔 哩", "哔 哩 哔 哩"], "ijk": [{"group": "软解码", "options": [{"category": 4, "name": "opensles", "value": "0"}, {"category": 4, "name": "overlay-format", "value": "842225234"}, {"category": 4, "name": "framedrop", "value": "1"}, {"category": 4, "name": "soundtouch", "value": "1"}, {"category": 4, "name": "start-on-prepared", "value": "1"}, {"category": 1, "name": "http-detect-range-support", "value": "0"}, {"category": 1, "name": "fflags", "value": "fastseek"}, {"category": 2, "name": "skip_loop_filter", "value": "48"}, {"category": 4, "name": "reconnect", "value": "1"}, {"category": 4, "name": "enable-accurate-seek", "value": "0"}, {"category": 4, "name": "mediacodec", "value": "0"}, {"category": 4, "name": "mediacodec-auto-rotate", "value": "0"}, {"category": 4, "name": "mediacodec-handle-resolution-change", "value": "0"}, {"category": 4, "name": "mediacodec-hevc", "value": "0"}, {"category": 1, "name": "dns_cache_timeout", "value": "600000000"}]}, {"group": "硬解码", "options": [{"category": 4, "name": "opensles", "value": "0"}, {"category": 4, "name": "overlay-format", "value": "842225234"}, {"category": 4, "name": "framedrop", "value": "1"}, {"category": 4, "name": "soundtouch", "value": "1"}, {"category": 4, "name": "start-on-prepared", "value": "1"}, {"category": 1, "name": "http-detect-range-support", "value": "0"}, {"category": 1, "name": "fflags", "value": "fastseek"}, {"category": 2, "name": "skip_loop_filter", "value": "48"}, {"category": 4, "name": "reconnect", "value": "1"}, {"category": 4, "name": "enable-accurate-seek", "value": "0"}, {"category": 4, "name": "mediacodec", "value": "1"}, {"category": 4, "name": "mediacodec-auto-rotate", "value": "1"}, {"category": 4, "name": "mediacodec-handle-resolution-change", "value": "1"}, {"category": 4, "name": "mediacodec-hevc", "value": "1"}, {"category": 1, "name": "dns_cache_timeout", "value": "600000000"}]}], "rules": [{"name": "农民", "hosts": ["toutiaovod.com"], "regex": ["video/tos/cn"]}, {"name": "火山", "hosts": ["huoshan.com"], "regex": ["item_id="]}, {"name": "抖音", "hosts": ["douyin.com"], "regex": ["is_play_url="]}, {"name": "磁力广告", "hosts": ["magnet"], "regex": ["更多", "请访问", "example", "社 區", "x u u", "直 播", "更 新", "社 区", "有趣", "有 趣", "英皇体育", "全中文AV在线", "澳门皇冠赌场", "哥哥快来", "美女荷官", "裸聊", "新片首发", "UUE29"]}, {"name": "饭团点击", "hosts": ["dadagui", "freeok", "dadagui"], "script": ["document.querySelector(\"#playleftiframe\").contentWindow.document.querySelector(\"#start\").click();"]}, {"name": "毛驴点击", "hosts": ["www.maolvys.com"], "script": ["document.getElementsByClassName('swal-buttonswal-button--confirm')[0].click()"]}], "doh": [{"name": "Google", "url": "https://dns.google/dns-query", "ips": ["8.8.4.4", "8.8.8.8"]}, {"name": "Cloudflare", "url": "https://cloudflare-dns.com/dns-query", "ips": ["1.1.1.1", "1.0.0.1", "2606:4700:4700::1111", "2606:4700:4700::1001"]}, {"name": "AdGuard", "url": "https://dns.adguard.com/dns-query", "ips": ["94.140.14.140", "94.140.14.141"]}, {"name": "DNSWatch", "url": "https://resolver2.dns.watch/dns-query", "ips": ["84.200.69.80", "84.200.70.40"]}, {"name": "Quad9", "url": "https://dns.quad9.net/dns-quer", "ips": ["9.9.9.9", "149.112.112.112"]}], "ads": ["static-mozai.4gtv.tv"]}'''


def _easy_bundle() -> Dict[str, Any]:
    try:
        data = json.loads(EASY_BUNDLE_JSON)
        return data if isinstance(data, dict) else {"sites": []}
    except Exception:
        return {"sites": []}


def get_easy_jar() -> Optional[bytes]:
    global _EASY_JAR
    if _EASY_JAR is not None:
        return _EASY_JAR
    with _EASY_JAR_LOCK:
        if _EASY_JAR is not None:
            return _EASY_JAR
        try:
            req = urllib.request.Request(EASY_JAR_URL, headers={"User-Agent": "okhttp/3.10.0"})
            with urllib.request.urlopen(req, timeout=60) as resp:
                chunk = resp.read()
            got = hashlib.md5(chunk).hexdigest() if chunk else ""
            if chunk and got == EASY_JAR_MD5:
                _EASY_JAR = chunk
                print("[host] easyjar 已就绪: %d 字节" % len(chunk))
                return _EASY_JAR
            print("[host] easyjar md5 不匹配: %s" % got)
        except Exception as exc:
            print("[host] easyjar 下载失败: %s" % exc)
        return None


# ===================== 外站 CMS 代理（补封面 / 补 list 数据 / 防盗链映射） =====================
_EXT_CMS = {
    "feikuai": {"base": "https://feikuai.in", "referer": "https://feikuai.in/"},
    "mj2046": {"base": "https://www.mj2046.cc", "referer": "https://www.mj2046.cc/"},
    "bahaotv": {"base": "https://www.bahaotv.com", "referer": "https://www.bahaotv.com/"},
}
_EXT_CACHE: Dict[str, Tuple[float, Any]] = {}
_EXT_TTL = 180.0
_EXT_LOCK = threading.Lock()


def _ext_get_json(url: str, referer: str = "", timeout: int = 20) -> Any:
    hdr = {"User-Agent": "okhttp/3.10.0"}
    if referer:
        hdr["Referer"] = referer
    req = urllib.request.Request(url, headers=hdr)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "ignore") or "{}")


def _ext_fix_pics(items: List[Any], key: str, base_url: str) -> None:
    """把封面统一改成走本机 /img 代理（带 Referer，能过防盗链）。"""
    cfg = _EXT_CMS.get(key) or {}
    origin = cfg.get("base", "")
    for it in items or []:
        if not isinstance(it, dict):
            continue
        pic = str(it.get("vod_pic") or "").strip()
        if not pic:
            continue
        if pic.startswith("//"):
            pic = "https:" + pic
        elif pic.startswith("/"):
            pic = origin + pic
        if base_url and pic.startswith("http") and "/img?" not in pic:
            it["vod_pic"] = "%s/img?u=%s&k=%s" % (base_url, urllib.parse.quote(pic, safe=""), key)


def handle_ext_cms(key: str, qs: Dict[str, List[str]], base_url: str = "") -> Dict[str, Any]:
    """转发外站 CMS 接口：ac=list 时补上带封面的列表；封面统一改写为本机 /img 代理。"""
    cfg = _EXT_CMS.get(key) or {}
    origin = cfg.get("base") or ""
    referer = cfg.get("referer") or ""
    ac = _first(qs, "ac", default="list").lower()
    ck = "%s|%s" % (key, "|".join("%s=%s" % (k, ",".join(qs[k])) for k in sorted(qs)))
    now = time.time()
    with _EXT_LOCK:
        hit = _EXT_CACHE.get(ck)
    if hit and (now - hit[0]) < _EXT_TTL:
        data = copy.deepcopy(hit[1])
        _ext_fix_pics(data.get("list") or [], key, base_url)
        return data

    out: Dict[str, Any] = {"code": 1, "msg": "数据列表", "page": 1, "pagecount": 1,
                           "limit": "20", "total": 0, "list": [], "class": []}
    try:
        if ac == "list":
            d = _ext_get_json(origin + "/api.php/provide/vod/?ac=list", referer)
            classes = d.get("class") or [] if isinstance(d, dict) else []
            out["class"] = classes
            # 用第一类的 videolist 补一个带封面的列表（外站的 ac=list 不返回 vod_pic）
            if classes:
                t0 = classes[0].get("type_id") or classes[0].get("type") or 1
                v = _ext_get_json(
                    origin + "/api.php/provide/vod/?ac=videolist&pg=1&t=%s" % urllib.parse.quote(str(t0)),
                    referer)
                if isinstance(v, dict):
                    out["list"] = v.get("list") or []
                    out["total"] = v.get("total", 0)
                    out["pagecount"] = v.get("pagecount", 1)
        else:
            url = origin + "/api.php/provide/vod/?" + urllib.parse.urlencode(
                {k: ",".join(v) for k, v in qs.items()}, doseq=False)
            d = _ext_get_json(url, referer, timeout=25)
            if isinstance(d, dict):
                out = d
    except Exception as exc:
        print("[host] ext cms %s 失败: %s" % (key, exc))

    with _EXT_LOCK:
        _EXT_CACHE[ck] = (now, copy.deepcopy(out))
        if len(_EXT_CACHE) > 200:
            for k in list(_EXT_CACHE)[:80]:
                _EXT_CACHE.pop(k, None)
    data = copy.deepcopy(out)
    _ext_fix_pics(data.get("list") or [], key, base_url)
    return data


def _extra_cms_sites(base: str) -> List[Dict[str, Any]]:
    """3 个外站 CMS 源，统一走本机 /ext 代理。"""
    return [
        {"key": "feikuai", "name": "飞快TV", "type": 1, "api": base + "/ext/feikuai/api.php/provide/vod/",
         "searchable": 1, "quickSearch": 1, "filterable": 0},
        {"key": "mj2046", "name": "美剧2046", "type": 1, "api": base + "/ext/mj2046/api.php/provide/vod/",
         "searchable": 0, "quickSearch": 0, "filterable": 0},
        {"key": "bahaotv", "name": "八号影视", "type": 1, "api": base + "/ext/bahaotv/api.php/provide/vod/",
         "searchable": 0, "quickSearch": 0, "filterable": 0},
    ]


def build_easy4k_config(host_header: str, proto: str = "http") -> Dict[str, Any]:
    base = "%s://%s" % (proto, host_header)
    bundle = _easy_bundle()
    sites = [{
        "key": "mediahub",
        "name": "MediaHub资源库",
        "type": 1,
        "api": base + "/api.php/provide/vod/",
        "searchable": 1,
        "quickSearch": 1,
        "filterable": 0,
    }] + list(bundle.get("sites") or []) + _extra_cms_sites(base)
    return {
        "spider": base + "/easyjar;md5;" + EASY_JAR_MD5,
        "sites": sites,
        "lives": bundle.get("lives") or [],
        "parses": bundle.get("parses") or [],
        "flags": bundle.get("flags") or [],
        "ijk": bundle.get("ijk") or [],
        "rules": bundle.get("rules") or [],
        "doh": bundle.get("doh") or [],
        "ads": bundle.get("ads") or [],
        "wallpaper": "",
        "warningText": "免扫4K 专区（移植自 EasyTV 配置） + MediaHub 资源库（webdav.fucku.top）",
    }


def build_tvbox_config(host_header: str, proto: str = "http") -> Dict[str, Any]:
    base = "%s://%s" % (proto, host_header)
    api = base + "/api.php/provide/vod/"
    spider = base + "/spider.jar"
    if _JAR_MD5:
        spider += ";md5;" + _JAR_MD5
    return {
        "spider": spider,
        "sites": [
            {
                "key": "mediahub",
                "name": "MediaHub资源库",
                "type": 1,
                "api": api,
                "searchable": 1,
                "quickSearch": 1,
                "filterable": 0,
            },
        ] + _extra_cms_sites(base),
        "lives": [],
        "parses": [],
        "flags": [],
        "wallpaper": "",
        "warningText": "MediaHub 资源库（webdav.fucku.top）· 本配置由 mediahub_host.py 本地生成",
    }


def build_ysc_config(host_header: str, proto: str = "http") -> Dict[str, Any]:
    """影视仓 / TVBox「线路合集（多仓）」格式：urls 里每条指向一个单仓配置。"""
    base = "%s://%s" % (proto, host_header)
    return {
        "urls": [
            {"name": "MediaHub资源库", "url": base + "/tvbox.json"},
        ],
    }


INDEX_HTML = """<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>MediaHub 资源库 · 本地宿主</title>
<style>body{font:15px/1.7 system-ui,"Microsoft YaHei",sans-serif;max-width:760px;margin:24px auto;padding:0 16px;color:#20353b}
code{background:#eef5f3;padding:2px 6px;border-radius:5px;word-break:break-all}
h1{font-size:21px} li{margin:6px 0} .muted{color:#6b7e86}</style></head>
<body>
<h1>MediaHub 资源库 · 本地宿主</h1>
<p class="muted">把 webdav.fucku.top 的爬虫包成了 TVBox 能直接用的 CMS JSON 接口，无需公网服务器。</p>
<ul>
  <li>TVBox 配置地址：<code>__BASE__/tvbox.json</code></li>
  <li>影视仓「线路合集」地址：<code>__BASE__/ysc.json</code></li>
  <li><b>免扫4K 专区（MediaHub + 20 个免扫4K站点，含 jar）：</b><code>__BASE__/easy4k.json</code></li>
  <li>或直接把 CMS 接口当源：<code>__BASE__/api.php/provide/vod/</code>（type=1）</li>
  <li>试一下列表：<a href="/api.php/provide/vod/?ac=list">/api.php/provide/vod/?ac=list</a></li>
  <li>搜索：<code>/api.php/provide/vod/?ac=videolist&amp;wd=繁花&amp;pg=1</code></li>
</ul>
<p class="muted">同一台手机上的 TVBox 用 127.0.0.1；电视盒子用上面显示的局域网 IP（同一 Wi-Fi）。</p>
</body></html>
"""


# --------------------------------------------------------------------
# HTTP 服务
# --------------------------------------------------------------------

class Handler(BaseHTTPRequestHandler):
    server_version = "MediaHubHost/1.0"
    protocol_version = "HTTP/1.1"
    timeout = 60

    def handle(self) -> None:
        # 客户端（影视仓）超时自己断开后会抛 ConnectionResetError，静默处理不打印堆栈
        try:
            super(Handler, self).handle()
        except (ConnectionResetError, BrokenPipeError, TimeoutError, OSError):
            pass

    def log_message(self, fmt: str, *args: Any) -> None:
        try:
            print("[host] %s - %s" % (self.address_string(), fmt % args))
        except Exception:
            pass

    def _send(self, body: bytes, content_type: str, status: int = 200, max_age: int = 0) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        if max_age > 0:
            self.send_header("Cache-Control", "public, max-age=%d" % int(max_age))
        else:
            self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _send_json(self, data: Any, status: int = 200) -> None:
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self._send(body, "application/json; charset=utf-8", status)

    def _send_html(self, text: str, status: int = 200) -> None:
        self._send(text.encode("utf-8"), "text/html; charset=utf-8", status)

    _MIME_BY_EXT = {
        ".mkv": "video/x-matroska", ".mkv": "video/x-matroska",
        ".mp4": "video/mp4", ".m4v": "video/mp4", ".mov": "video/quicktime",
        ".ts": "video/mp2t", ".m2ts": "video/mp2t", ".mpg": "video/mpeg", ".mpeg": "video/mpeg",
        ".iso": "video/mp4", ".wmv": "video/x-ms-wmv", ".avi": "video/x-msvideo",
        ".flv": "video/x-flv", ".webm": "video/webm", ".3gp": "video/3gpp", ".mpg4": "video/mp4",
    }

    def _mime_for(self, url: str, fallback: str = "video/mp4") -> str:
        path = urllib.parse.unquote(urllib.parse.urlparse(url).path)
        ext = os.path.splitext(path.lower())[1]
        return self._MIME_BY_EXT.get(ext, fallback)

    def _stream_proxy(self, upstream_url: str, play_id: str) -> None:
        """把上游（webdav → 123 CDN）的视频按 Range 流式转发给播放器。
        播放器只跟 127.0.0.1 打交道；重定向 / CDN 鉴权 / MIME 都由宿主代劳。"""
        rng = (self.headers.get("Range") or "").strip()
        # 流式阶段禁用 socket 超时：CDN 首包可能 ~15s，不能让 60s 处理器超时把慢流杀掉
        try:
            self.connection.settimeout(None)
        except Exception:
            pass
        # 播放器没带 Range 时强制从 0 取，保证拿到 206 + Content-Range（总长），让播放器可 seek
        upstream_range = rng if rng else "bytes=0-"
        base_headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
            "Referer": "https://webdav.fucku.top/",
        }
        resp = None
        last_exc = None
        for attempt in (1, 2):
            req = urllib.request.Request(upstream_url, headers=dict(base_headers))
            req.add_header("Range", upstream_range)
            try:
                resp = urllib.request.urlopen(req, timeout=90)
                break
            except urllib.error.HTTPError as ex:
                if ex.code == 416:  # Range 越界（seek 到文件尾）
                    self.send_response(416)
                    self.send_header("Content-Length", "0")
                    self.send_header("Content-Range", "bytes */0")
                    self.end_headers()
                    return
                if ex.code in (500, 502, 503, 504) and attempt == 1:
                    last_exc = ex
                    continue
                print("[host] /play 上游 %s: %s" % (ex.code, play_id[:16]))
                self._send_json({"code": 0, "msg": "upstream %s" % ex.code}, 502)
                return
            except Exception as exc:
                last_exc = exc
                if attempt == 1:
                    import time
                    time.sleep(0.4)
                    continue
                break
        if resp is None:
            print("[host] /play 上游不可用: %s %s" % (last_exc, play_id[:16]))
            self._send_json({"code": 0, "msg": "upstream unavailable"}, 502)
            return
        sent = 0
        try:
            crange = resp.headers.get("Content-Range")
            clen = resp.headers.get("Content-Length")
            ctype = self._mime_for(upstream_url)
            status = 206 if crange else 200
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            if crange:
                self.send_header("Content-Range", crange)
            if clen:
                self.send_header("Content-Length", clen)
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.close_connection = True  # 大流传完即断开，避免 keep-alive 挂住
            while True:
                chunk = resp.read(1024 * 1024)
                if not chunk:
                    break
                self.wfile.write(chunk)
                sent += len(chunk)
            self.wfile.flush()
            print("[host] /play 已输出 %.2f MB [%s] %s" % (sent / 1048576, status, play_id[:16]))
        except (BrokenPipeError, ConnectionResetError):
            print("[host] /play 客户端断开（已传 %.2f MB）%s" % (sent / 1048576, play_id[:16]))
        finally:
            try:
                resp.close()
            except Exception:
                pass

    def do_GET(self) -> None:  # noqa: N802
        self._handle()

    def do_HEAD(self) -> None:  # noqa: N802
        self._handle()

    def do_OPTIONS(self) -> None:  # noqa: N802
        self._send(b"", "text/plain", 204)

    def _handle(self) -> None:
        try:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path.rstrip("/") or "/"
            qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)

            if path == "/api.php/provide/vod":
                host = self.headers.get("Host") or ("127.0.0.1:%d" % PORT)
                proto = self.headers.get("X-Forwarded-Proto") or "http"
                base = "%s://%s" % (proto, host)
                data = handle_vod(qs, "{BASE}")
                data.pop("_search", None)
                body = json.dumps(data, ensure_ascii=False).replace("{BASE}", base).encode("utf-8")
                self._send(body, "application/json; charset=utf-8")
                return
            if path.startswith("/ext/") and path.endswith("/api.php/provide/vod"):
                parts = path.split("/")
                key = parts[2] if len(parts) > 2 else ""
                if key in _EXT_CMS:
                    host = self.headers.get("Host") or ("127.0.0.1:%d" % PORT)
                    proto = self.headers.get("X-Forwarded-Proto") or "http"
                    base = "%s://%s" % (proto, host)
                    data = handle_ext_cms(key, qs, base)
                    self._send_json(data)
                    return
            if path == "/play":
                play_id = _first(qs, "e", "id", default="")
                flag = _first(qs, "f", "flag", default="")
                if not play_id:
                    self._send_json({"code": 0, "msg": "missing e"}, 400)
                    return
                upstream = resolve_play(play_id, flag)
                if not upstream:
                    self._send_json({"code": 0, "msg": "no play url"}, 502)
                    return
                self._stream_proxy(upstream, play_id)
                return
            if path == "/easy4k.json":
                host = self.headers.get("Host") or ("127.0.0.1:%d" % PORT)
                proto = self.headers.get("X-Forwarded-Proto") or "http"
                self._send_json(build_easy4k_config(host, proto))
                return
            if path == "/easyjar":
                jar = get_easy_jar()
                if jar:
                    self._send(jar, "application/java-archive")
                else:
                    self._send_json({"code": 0, "msg": "easyjar unavailable"}, 502)
                return
            if path == "/tvbox.json":
                host = self.headers.get("Host") or ("127.0.0.1:%d" % PORT)
                proto = self.headers.get("X-Forwarded-Proto") or "http"
                self._send_json(build_tvbox_config(host, proto))
                return
            if path in ("/ysc.json", "/duocang.json", "/lines.json"):
                host = self.headers.get("Host") or ("127.0.0.1:%d" % PORT)
                proto = self.headers.get("X-Forwarded-Proto") or "http"
                self._send_json(build_ysc_config(host, proto))
                return
            if path in ("/cover.png", "/cover"):
                title = _first(qs, "t", "text", "title", default="")
                data = _make_cover(title[:40])
                if data:
                    self._send(data, "image/png", max_age=86400 * 7)
                else:
                    self._send_json({"code": 0, "msg": "cover unavailable", "err": _COVER_ERR}, 500)
                return
            if path in ("/img", "/image"):
                img_url = _first(qs, "u", "url", default="")
                k = _first(qs, "k", default="")
                ref = (_EXT_CMS.get(k) or {}).get("referer", "") if k else ""
                data, ctype = _fetch_image(img_url, referer=ref)
                if data:
                    self._send(data, ctype, max_age=86400 * 7)
                else:
                    self._send_json({"code": 0, "msg": "image unavailable"}, 502)
                return
            if path == "/spider.jar":
                jar = get_spider_jar()
                if jar:
                    self._send(jar, "application/java-archive")
                else:
                    self._send_json({"code": 0, "msg": "spider jar unavailable"}, 502)
                return
            if path == "/health":
                hits = sum(1 for v in list(_DOUBAN_CACHE.values()) if v[1])
                self._send_json({
                    "ok": True, "spider": type(SPIDER).__name__,
                    "jar_ready": _JAR_CACHE is not None, "jar_md5": _JAR_MD5,
                    "tmdb_token": bool(_TMDB_TOKEN), "tmdb_err": _TMDB_ERR,
                    "poster_cache": len(_DOUBAN_CACHE), "poster_hits": hits,
                    "douban_throttled": _DOUBAN_THROTTLED,
                })
                return
            if path == "/poster_debug":
                title = _first(qs, "t", "title", default="繁花")
                self._send_json(_poster_debug(title))
                return
            if path == "/":
                host = self.headers.get("Host") or ("127.0.0.1:%d" % PORT)
                self._send_html(INDEX_HTML.replace("__BASE__", "http://" + host))
                return
            self._send_json({"code": 0, "msg": "not found: %s" % path}, 404)
        except BrokenPipeError:
            pass
        except Exception as exc:
            print("[host] 处理异常: %s" % exc)
            try:
                self._send_json({"code": 0, "msg": str(exc)}, 500)
            except Exception:
                pass


PORT = 8765
HOST = "0.0.0.0"


def _lan_ips() -> List[str]:
    ips: List[str] = []
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.connect(("223.5.5.5", 80))
            ips.append(sock.getsockname()[0])
        finally:
            sock.close()
    except Exception:
        pass
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            addr = info[4][0]
            if addr and not addr.startswith("127.") and addr not in ips:
                ips.append(addr)
    except Exception:
        pass
    return [ip for ip in ips if ip and not ip.startswith("127.")]


def _pick_default_spider() -> str:
    """有 requests 用 dr_py 版；没有就用自带 urllib 兜底的遮天法版（无需 pip 装依赖）。"""
    try:
        import requests  # noqa: F401
        return "mediahub_spider"
    except Exception:
        return "mediahub_zhetian"


_WARM_STARTED = False


def _warm_loop() -> None:
    """后台预热：启动后把各分类前 2 页的列表和海报缓存都填好 —— 用户翻页时命中缓存，秒出。"""
    global _WARM_STARTED
    if _WARM_STARTED:
        return
    _WARM_STARTED = True
    time.sleep(4)
    while True:
        try:
            now = time.time()
            try:
                n_classes = len(get_classes())
            except Exception:
                n_classes = 0
            done = 0
            for idx in range(1, n_classes + 1):
                tid = str(idx)
                visited = (now - _HOT_CLASSES.get(tid, 0)) < 1800
                limit = min(24, max(3, _DEEPEST_PAGE.get(tid, 0) + 4)) if visited else 3
                for pg in range(1, limit + 1):
                    try:
                        _warm_one({"ac": ["videolist"], "t": [tid], "pg": [str(pg)]})
                        done += 1
                    except Exception as exc:
                        print("[host] 预热失败 t=%s pg=%s: %s" % (tid, pg, exc))
            try:
                _warm_one({"ac": ["list"]})
            except Exception:
                pass
            print("[host] 预热完成（%d 个分类 / %d 页）" % (n_classes, done))
        except Exception as exc:
            print("[host] 预热循环异常: %s" % exc)
        time.sleep(240)


def main(argv: Optional[List[str]] = None) -> None:
    global PORT, HOST, SPIDER
    parser = argparse.ArgumentParser(description="MediaHub 资源库 · TVBox CMS JSON 本地宿主")
    parser.add_argument("--port", "-p", type=int, default=8765, help="监听端口（默认 8765）")
    parser.add_argument("--host", default="0.0.0.0", help="监听地址（默认 0.0.0.0，局域网可访问）")
    parser.add_argument("--spider", default="", help="爬虫模块名（同目录 .py；默认自动选 mediahub_spider / mediahub_zhetian）")
    args = parser.parse_args(argv)

    PORT = int(args.port)
    HOST = str(args.host)
    spider_name = str(args.spider or "") or _pick_default_spider()
    try:
        SPIDER = _load_spider(spider_name)
    except Exception as exc:
        if spider_name != "mediahub_zhetian":
            print("[host] 加载 %s 失败（%s），改用 mediahub_zhetian" % (spider_name, exc))
            SPIDER = _load_spider("mediahub_zhetian")
        else:
            raise

    # 缩短爬虫网络重试：15s × 3 次（最坏 45 秒）会把翻页拖死，改成 10s × 2 次
    try:
        cfg = getattr(SPIDER, "config", None)
        if cfg is not None and hasattr(cfg, "set"):
            cfg.set("retry", "timeout", value=10)
            cfg.set("retry", "max_retries", value=2)
            cfg.set("pagination", "page_size", value=100)   # 每页 100 条：翻页请求少 4 倍，少踩超时
    except Exception:
        pass

    _load_baked_posters()
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    server.daemon_threads = True

    # 后台预热 spider jar（第一次请求 /spider.jar 时就不用等下载）
    threading.Thread(target=get_spider_jar, daemon=True).start()
    threading.Thread(target=_warm_loop, daemon=True).start()

    print("=" * 62)
    print("MediaHub 资源库 · 本地宿主已启动（爬虫: %s）" % type(SPIDER).__name__)
    print("  TVBox 配置地址 : http://127.0.0.1:%d/tvbox.json" % PORT)
    print("  CMS 接口      : http://127.0.0.1:%d/api.php/provide/vod/" % PORT)
    for ip in _lan_ips():
        print("  局域网(电视用): http://%s:%d/tvbox.json" % (ip, PORT))
    print("  Ctrl+C 退出")
    print("=" * 62)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[host] 已停止")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()

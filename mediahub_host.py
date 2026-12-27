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


def _first_ci(qs: Dict[str, List[str]], *keys: str, default: str = "") -> str:
    """大小写不敏感的参数读取（Emby 客户端有的发 searchTerm，有的发 SearchTerm）。"""
    low = {str(k).lower(): v for k, v in (qs or {}).items()}
    for key in keys:
        values = low.get(key.lower())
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
        with urllib.request.urlopen(req, timeout=6) as r:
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
        _douban_prefetch([(t, y) for (_it, t, y) in pending], budget=0.4, workers=4)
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
_VOD_CACHE_TTL = 3600.0    # 列表缓存 60 分钟（上游在 Render 上一次要 3–6 秒，缓存越长越少等）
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
        _ttl = 21600.0 if (_first(qs, "ids", "id") or "") else _VOD_CACHE_TTL   # 详情缓存 6 小时
        if (now - hit[0]) >= _ttl:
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


# ===================== 夜月TV（网页放映厅）CMS 代理 =====================
_YUE_BASES = [
    "https://2135734210314555392.app.workbuddy.host",   # 新域名（shoturl.cn/D3t6dM）
    "https://ad08329c281ba6d90.app.workbuddy.host",     # 老域名（tinyurl.com/yuetv4k）
]
_YUE_SC = "GF6QWGQL45"
_YUE_HEADERS = {"User-Agent": "okhttp/3.10.0", "Referer": "https://2135734210314555392.app.workbuddy.host/"}
_YUE_CACHE: Dict[str, Tuple[float, Any]] = {}
_YUE_TTL = 180.0


def _yue_get(path: str, params: Dict[str, Any]) -> Any:
    q = dict(params or {})
    q["sharecode"] = _YUE_SC
    last_exc: Any = None
    for base in _YUE_BASES:
        try:
            url = base + path + "?" + urllib.parse.urlencode(q)
            req = urllib.request.Request(url, headers=_YUE_HEADERS)
            with urllib.request.urlopen(req, timeout=10) as r:
                return json.loads(r.read().decode("utf-8", "ignore") or "{}")
        except Exception as exc:
            last_exc = exc
    raise last_exc if last_exc else RuntimeError("yue unavailable")


def _yue_item_to_vod(it: Any) -> Dict[str, Any]:
    it = it if isinstance(it, dict) else {}
    return {
        "vod_id": "%s|%s" % (str(it.get("src") or ""), str(it.get("id") or "")),
        "vod_name": str(it.get("name") or ""),
        "vod_pic": str(it.get("pic") or ""),
        "vod_remarks": str(it.get("remarks") or ""),
        "vod_year": str(it.get("year") or ""),
        "vod_actor": str(it.get("actor") or ""),
        "type_name": str(it.get("type") or ""),
        "vod_play_from": str(it.get("src_name") or "夜月TV"),
        "vod_play_url": "",
    }


def _yue_detail(vod_id: str) -> Optional[Dict[str, Any]]:
    src, _, vid = str(vod_id or "").partition("|")
    if not src or not vid:
        return None
    try:
        d = _yue_get("/api/web/detail", {"src": src, "id": vid})
    except Exception:
        return None
    if not isinstance(d, dict) or not d.get("name"):
        return None
    parts: List[str] = []
    for i, e in enumerate(d.get("episodes") or []):
        if not isinstance(e, dict):
            continue
        nm = str(e.get("name") or ("第%d集" % (i + 1)))
        url = str(e.get("url") or "")
        if url:
            parts.append("%s$%s" % (nm, url))
    vod = _yue_item_to_vod(d)
    vod["vod_play_url"] = "#".join(parts)
    vod["vod_content"] = str(d.get("content") or "")
    vod["vod_area"] = str(d.get("area") or "")
    return vod


def handle_yue_vod(qs: Dict[str, List[str]]) -> Dict[str, Any]:
    """夜月TV 网页放映厅 → TVBox CMS 协议（只有搜索+详情，没有分类列表 API）。"""
    wd = _first(qs, "wd", "keyword", "k", "key")
    ids = _first(qs, "ids", "id")
    ck = "ids=%s|wd=%s" % (ids, wd)
    now = time.time()
    hit = _YUE_CACHE.get(ck)
    if hit and (now - hit[0]) < _YUE_TTL:
        return copy.deepcopy(hit[1])
    data = _handle_yue_core(wd, ids)
    _YUE_CACHE[ck] = (now, copy.deepcopy(data))
    if len(_YUE_CACHE) > 300:
        for k in list(_YUE_CACHE)[:100]:
            _YUE_CACHE.pop(k, None)
    return data


def _handle_yue_core(wd: str, ids: str) -> Dict[str, Any]:
    if ids:
        out: List[Any] = []
        for part in [x for x in re.split(r"[,\s]+", ids) if x]:
            v = _yue_detail(part)
            if v:
                out.append(v)
        return {"code": 1, "msg": "数据列表", "page": 1, "pagecount": 1, "limit": str(len(out)),
                "total": len(out), "list": out}
    if wd:
        try:
            d = _yue_get("/api/web/search", {"wd": wd})
        except Exception:
            d = {}
        items = d.get("items") if isinstance(d, dict) else []
        lst = [_yue_item_to_vod(it) for it in (items or []) if isinstance(it, dict)]
        return {"code": 1, "msg": "数据列表", "page": 1, "pagecount": 1, "limit": str(len(lst)),
                "total": len(lst), "list": lst}
    return {"code": 1, "msg": "数据列表", "page": 1, "pagecount": 1, "limit": "20", "total": 0,
            "list": [], "class": []}


# -*- coding: utf-8 -*-
"""Emby / Jellyfin 兼容层：让 爆米花 / SenPlayer / CapyPlayer 等 Emby 客户端能连 MediaHub"""

# ===================== Emby / Jellyfin 兼容层 =====================
# ---- 免扫4K · 简易 Emby 远程服务器（来自 EasyTV 的 Emby-Easy.js：host/token/uid 写在里面）----
_OKEMBY_HOST = "https://link01.okemby.org:8443"
_OKEMBY_TOKEN = "305755a70cda4c1abc6b10fae4b0810c"
_OKEMBY_UID = "0cf258acffe14ff69c85a3181ce0dc32"
_OKEMBY_VIEWS: Dict[str, Any] = {"ts": 0.0, "items": []}


_OKEMBY_CACHE: Dict[str, Any] = {}
_OKEMBY_CACHE_LOCK = threading.Lock()
_OKEMBY_CACHE_TTL = 180.0


def _okemby_get(path: str, params: Optional[Dict[str, Any]] = None, timeout: int = 15) -> Any:
    """远端 免扫4K Emby 请求（1–4 秒/次）→ 3 分钟内存缓存，翻页/回看秒开。"""
    q = {k: str(v) for k, v in (params or {}).items() if str(k).lower() != "x-emby-token"}
    ck = path + "?" + urllib.parse.urlencode(sorted(q.items()))
    now = time.time()
    with _OKEMBY_CACHE_LOCK:
        hit = _OKEMBY_CACHE.get(ck)
        if hit and (now - hit[0]) < _OKEMBY_CACHE_TTL:
            return copy.deepcopy(hit[1])
    q["X-Emby-Token"] = _OKEMBY_TOKEN
    url = _OKEMBY_HOST + "/emby" + path + "?" + urllib.parse.urlencode(q)
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0",
                                               "Referer": _OKEMBY_HOST + "/"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        data = json.loads(r.read().decode("utf-8", "ignore") or "{}")
    with _OKEMBY_CACHE_LOCK:
        _OKEMBY_CACHE[ck] = (now, copy.deepcopy(data))
        if len(_OKEMBY_CACHE) > 800:
            for k in list(_OKEMBY_CACHE)[:300]:
                _OKEMBY_CACHE.pop(k, None)
    return data


def _okemby_views() -> List[Dict[str, Any]]:
    now = time.time()
    if _OKEMBY_VIEWS.get("items") and (now - float(_OKEMBY_VIEWS.get("ts") or 0)) < 600:
        return list(_OKEMBY_VIEWS["items"])
    out: List[Dict[str, Any]] = []
    try:
        d = _okemby_get("/Users/%s/Views" % _OKEMBY_UID)
        for v in (d.get("Items") or []):
            if not isinstance(v, dict):
                continue
            out.append({
                "Name": "免扫4K·" + str(v.get("Name") or ""),
                "Id": str(v.get("Id")),
                "ServerId": _EMBY_SID,
                "Type": "CollectionFolder",
                "CollectionType": v.get("CollectionType") or "movies",
                "IsFolder": True,
                "MediaType": "Unknown",
            })
    except Exception as exc:
        print("[host] 免扫4K Emby Views 失败: %s" % exc)
    if out:
        _OKEMBY_VIEWS["ts"] = now
        _OKEMBY_VIEWS["items"] = out
    return out


def _okemby_map_item(it: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "Name": str(it.get("Name") or ""),
        "ServerId": _EMBY_SID,
        "Id": str(it.get("Id") or ""),
        "Type": it.get("Type") or "Movie",
        "MediaType": "Video",
        "IsFolder": bool(it.get("IsFolder")),
        "ImageTags": it.get("ImageTags") or {},
        "BackdropImageTags": [],
        "ProductionYear": it.get("ProductionYear") or 0,
        "Overview": str(it.get("Overview") or ""),
        "CommunityRating": it.get("CommunityRating") or 0.0,
        "IndexNumber": it.get("IndexNumber"),
        "ParentIndexNumber": it.get("ParentIndexNumber"),
        "SeriesId": it.get("SeriesId"),
        "SeriesName": it.get("SeriesName"),
        "SeasonId": it.get("SeasonId"),
    }


def _okemby_list(parent: str, start: int, limit: int, wd: str,
                 extra: Optional[Dict[str, str]] = None) -> Tuple[List[Any], int]:
    params: Dict[str, Any] = {"ParentId": parent, "StartIndex": start, "Limit": limit,
                              "Recursive": "true", "Fields": "Overview",
                              "ImageTypeLimit": "1", "EnableImageTypes": "Primary",
                              "SortBy": "SortName", "SortOrder": "Ascending"}
    if wd:
        params["SearchTerm"] = wd
    if extra:
        for k, v in extra.items():
            if v:
                params[k] = v
    try:
        d = _okemby_get("/Users/%s/Items" % _OKEMBY_UID, params)
    except Exception as exc:
        print("[host] 免扫4K Emby list 失败: %s" % exc)
        return [], 0
    items = [_okemby_map_item(x) for x in (d.get("Items") or []) if isinstance(x, dict)]
    return items, int(d.get("TotalRecordCount") or len(items))


def _okemby_detail(item_id: str, base: str) -> Optional[Dict[str, Any]]:
    try:
        d = _okemby_get("/Users/%s/Items/%s" % (_OKEMBY_UID, urllib.parse.quote(str(item_id))))
    except Exception:
        return None
    if not isinstance(d, dict) or not d.get("Name"):
        return None
    out = _okemby_map_item(d)
    for k in ("RunTimeTicks", "Path", "Container", "IndexNumber", "ParentIndexNumber",
              "SeriesId", "SeasonId", "SeriesName", "SeasonName", "EpisodeCount",
              "Seasons", "Genres"):
        if k in d and k not in out:
            out[k] = d[k]
    ms_out: List[Any] = []
    for m in (d.get("MediaSources") or []):
        if not isinstance(m, dict):
            continue
        mm = dict(m)
        mm["SupportsDirectPlay"] = True
        mm["SupportsDirectStream"] = True
        mm["SupportsTranscoding"] = False
        mmid = str(mm.get("Id") or "")
        mm["DirectStreamUrl"] = ("%s/Videos/%s/stream?static=true&MediaSourceId=%s&api_key=%s"
                                 % (base, urllib.parse.quote(str(item_id)),
                                    urllib.parse.quote(mmid), _EMBY_TOKEN))
        ms_out.append(mm)
    if ms_out:
        out["MediaSources"] = ms_out
    return out


_EMBY_SID = "mediahub-emby-0001"
_EMBY_UID = "mediahub-user"
_EMBY_TOKEN = "mediahub-token"
_EMBY_NAME = "MediaHub 资源库"
_EMBY_VERSION = "4.7.0.0"


def _emby_user() -> Dict[str, Any]:
    return {
        "Id": _EMBY_UID,
        "Name": "mediahub",
        "ServerId": _EMBY_SID,
        "HasPassword": False,
        "HasConfiguredPassword": False,
        "HasConfiguredEasyPassword": False,
        "EnableAutoLogin": True,
        "LastLoginDate": "2024-01-01T00:00:00.0000000Z",
        "LastActivityDate": "2024-01-01T00:00:00.0000000Z",
        "Configuration": {"PlayableMediaTypes": ["Video"], "SupportedCommands": [],
                          "EnableThemeSongs": False, "EnableThemeVideos": False},
        "Policy": {"IsAdministrator": True, "IsDisabled": False, "EnableUserPreferenceAccess": True,
                   "EnableRemoteAccess": True, "EnableAllDevices": True, "EnableAllFolders": True,
                   "EnableContentDownloading": True, "IsHidden": False, "BlockedTags": [],
                   "AllowedTags": []},
    }


def _emby_views() -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    try:
        classes = get_classes()
    except Exception:
        classes = []
    for c in classes:
        tid = str(c.get("type_id"))
        out.append({
            "Name": str(c.get("type_name") or tid),
            "Id": "lib:" + tid,
            "ServerId": _EMBY_SID,
            "Type": "CollectionFolder",
            "CollectionType": "movies",
            "IsFolder": True,
            "MediaType": "Unknown",
            "CanDelete": False,
            "CanDownload": False,
        })
    try:
        out.extend(_okemby_views())
    except Exception as exc:
        print("[host] 免扫4K Emby views 异常: %s" % exc)
    return out


def _emby_tag(s: str) -> str:
    return hashlib.md5(s.encode("utf-8", "ignore")).hexdigest()


def _emby_year(vod: Dict[str, Any]) -> int:
    try:
        y = int(str(vod.get("vod_year") or "")[:4])
        if y > 1900:
            return y
    except Exception:
        pass
    m = re.search(r"(?:19|20)\d{2}", str(vod.get("vod_name") or ""))
    return int(m.group(0)) if m else 0


def _emby_vod_detail(vod_id: str) -> Optional[Dict[str, Any]]:
    try:
        # Emby 详情不解析 dav 直链（否则一条剧集要 4–20 秒）；播放时再解析
        setattr(SPIDER, "_emby_no_inline", True)
        try:
            data = handle_vod({"ac": ["detail"], "ids": [vod_id]}, "{BASE}")
        finally:
            setattr(SPIDER, "_emby_no_inline", False)
    except Exception:
        return None
    lst = data.get("list") or []
    if not lst or not isinstance(lst[0], dict):
        return None
    return lst[0]


def _emby_episodes_from_vod(vod: Dict[str, Any]) -> List[Dict[str, Any]]:
    play = str(vod.get("vod_play_url") or "")
    froms = str(vod.get("vod_play_from") or "MediaHub").split("$$$")
    eps: List[Dict[str, Any]] = []
    for si, line in enumerate(play.split("$$$")):
        sname = froms[si] if si < len(froms) and froms[si] else ("第%d季" % (si + 1))
        ei = 0
        for part in [x for x in line.split("#") if x.strip()]:
            name, _, url = part.partition("$")
            if not url:
                continue
            ei += 1
            eps.append({"name": name or ("第%d集" % ei), "url": url.replace("{BASE}", ""),
                        "season": si + 1, "season_name": sname, "index": ei})
    return eps


def _emby_media_source(ep: Dict[str, Any], number: int, item_id: str, base: str) -> Dict[str, Any]:
    url = str(ep.get("url") or "")
    path = urllib.parse.urlparse(url).path
    container = (os.path.splitext(path)[1].lstrip(".") or "mkv").lower()
    msid = hashlib.md5(("%s|%d" % (item_id, number)).encode("utf-8", "ignore")).hexdigest()[:16]
    return {
        "Id": msid,
        "Name": str(ep.get("name") or ("%d" % (number + 1))),
        "Path": url,
        "Protocol": "Http",
        "Container": container,
        "Size": 0,
        "Bitrate": 0,
        "RunTimeTicks": 0,
        "SupportsDirectStream": True,
        "SupportsDirectPlay": True,
        "SupportsTranscoding": False,
        "IsInfiniteStream": False,
        "IsRemote": True,
        "DirectStreamUrl": "%s/Videos/%s/stream?static=true&MediaSourceId=%s&api_key=%s"
                           % (base, urllib.parse.quote(item_id), msid, _EMBY_TOKEN),
        "MediaStreams": [
            {"Index": 0, "Type": "Video", "Codec": "h264", "IsInterlaced": False, "IsDefault": True,
             "IsExternal": False},
            {"Index": 1, "Type": "Audio", "Codec": "aac", "IsDefault": True, "IsExternal": False},
        ],
        "MediaAttachments": [],
        "Formats": [],
        "RequiredHttpHeaders": {},
    }


def _emby_pic_tag(vod: Dict[str, Any]) -> str:
    pic = str(vod.get("vod_pic") or "")
    return _emby_tag(pic or str(vod.get("vod_name") or ""))


_EMBY_WARM_POOL: Any = None
_EMBY_WARM_LOCK = threading.Lock()


def _emby_warm_covers(vods: List[Dict[str, Any]]) -> None:
    """列表返回后，后台先把这一页的封面字节拉进 _IMG_CACHE —— 客户端来取时直接命中（0 秒）。"""
    global _EMBY_WARM_POOL
    urls: List[str] = []
    for v in vods:
        pic = str(v.get("vod_pic") or "")
        if not pic:
            continue
        u = pic
        if "/img?u=" in pic:
            try:
                u = urllib.parse.parse_qs(urllib.parse.urlparse(pic).query).get("u", [pic])[0]
            except Exception:
                u = pic
        if u.startswith("http"):
            urls.append(u)
    if not urls:
        return
    try:
        with _EMBY_WARM_LOCK:
            if _EMBY_WARM_POOL is None:
                from concurrent.futures import ThreadPoolExecutor
                _EMBY_WARM_POOL = ThreadPoolExecutor(max_workers=2)
            pool = _EMBY_WARM_POOL
        for u in urls[:12]:
            pool.submit(_fetch_image, u)
    except Exception:
        pass


_EMBY_PIC: Dict[str, str] = {}
_EMBY_PIC_LOCK = threading.Lock()


def _emby_remember_pic(vod: Dict[str, Any]) -> str:
    vid = str(vod.get("vod_id") or "")
    pic = str(vod.get("vod_pic") or "")
    if vid and pic:
        with _EMBY_PIC_LOCK:
            _EMBY_PIC[vid] = pic
            if len(_EMBY_PIC) > 4000:
                for k in list(_EMBY_PIC)[:1500]:
                    _EMBY_PIC.pop(k, None)
    return pic


def _emby_item(vod: Dict[str, Any], series: bool) -> Dict[str, Any]:
    name = str(vod.get("vod_name") or "")
    pic = _emby_remember_pic(vod)
    return {
        "Name": name,
        "ServerId": _EMBY_SID,
        "Id": str(vod.get("vod_id") or ""),
        "Type": "Series" if series else "Movie",
        "MediaType": "Video",
        "IsFolder": bool(series),
        "ImageTags": ({"Primary": _emby_pic_tag(vod)} if pic else {}),
        "BackdropImageTags": [],
        "Overview": str(vod.get("vod_remarks") or ""),
        "ProductionYear": _emby_year(vod),
        "CommunityRating": 0.0,
    }


def _emby_looks_series(vod: Dict[str, Any]) -> bool:
    s = "%s %s" % (str(vod.get("vod_name") or ""), str(vod.get("vod_remarks") or ""))
    return bool(re.search(r"(第.{1,4}季|全\s*\d+\s*集|更新至|第\d+集|集全)", s))


def _emby_episodes(vod_id: str) -> List[Dict[str, Any]]:
    vod = _emby_vod_detail(vod_id)
    if not vod:
        return []
    return _emby_episodes_from_vod(vod)


def _emby_item_id_parts(item_id: str) -> Tuple[str, str, int]:
    item_id = str(item_id or "")
    if item_id.startswith("ep:"):
        p = item_id.split(":")
        if len(p) >= 3:
            try:
                return "ep", p[1], int(p[2])
            except Exception:
                return "ep", p[1], 0
    if item_id.startswith("se:"):
        p = item_id.split(":")
        if len(p) >= 3:
            try:
                return "se", p[1], int(p[2])
            except Exception:
                return "se", p[1], 1
    return "vod", item_id, 0


def _emby_episode_item(ep: Dict[str, Any], vod: Dict[str, Any], idx: int) -> Dict[str, Any]:
    vid = str(vod.get("vod_id") or "")
    name = str(vod.get("vod_name") or "")
    pic = str(vod.get("vod_pic") or "")
    return {
        "Name": str(ep.get("name") or ""),
        "ServerId": _EMBY_SID,
        "Id": "ep:%s:%d" % (vid, idx),
        "Type": "Episode",
        "MediaType": "Video",
        "IndexNumber": int(ep.get("index") or 1),
        "ParentIndexNumber": int(ep.get("season") or 1),
        "SeriesId": vid,
        "SeriesName": name,
        "SeasonId": "se:%s:%d" % (vid, int(ep.get("season") or 1)),
        "SeasonName": str(ep.get("season_name") or ""),
        "IsFolder": False,
        "ImageTags": ({"Primary": _emby_pic_tag(vod)} if pic else {}),
        "BackdropImageTags": [],
    }


def _emby_season_item(season: int, sname: str, vod: Dict[str, Any], count: int) -> Dict[str, Any]:
    vid = str(vod.get("vod_id") or "")
    return {
        "Name": sname or ("第%d季" % season),
        "ServerId": _EMBY_SID,
        "Id": "se:%s:%d" % (vid, season),
        "Type": "Season",
        "MediaType": "Video",
        "IndexNumber": season,
        "SeriesId": vid,
        "SeriesName": str(vod.get("vod_name") or ""),
        "IsFolder": True,
        "ChildCount": count,
        "ImageTags": {},
        "BackdropImageTags": [],
    }


def _emby_item_detail(item_id: str, base: str) -> Optional[Dict[str, Any]]:
    kind, vid, num = _emby_item_id_parts(item_id)
    vod = _emby_vod_detail(vid)
    if not vod:
        return _okemby_detail(item_id, base)
    eps = _emby_episodes_from_vod(vod)
    if kind == "ep":
        if num < 0 or num >= len(eps):
            return None
        ep = _emby_episode_item(eps[num], vod, num)
        ep["MediaSources"] = [_emby_media_source(eps[num], num, item_id, base)]
        ep["Path"] = str(eps[num].get("url") or "")
        ep["Overview"] = str(vod.get("vod_remarks") or "")
        return ep
    series = len(eps) > 1
    item = _emby_item(vod, series)
    item["Overview"] = str(vod.get("vod_remarks") or "")
    if series:
        seasons: Dict[int, Tuple[str, int]] = {}
        for i, e in enumerate(eps):
            s = int(e.get("season") or 1)
            cnt = seasons.get(s, (e.get("season_name") or "", 0))[1] + 1
            seasons[s] = (e.get("season_name") or "", cnt)
        item["Seasons"] = [{"Id": "se:%s:%d" % (vid, s)} for s in sorted(seasons)]
        item["EpisodeCount"] = len(eps)
        item["RecursiveItemCount"] = len(eps)
    else:
        item["MediaSources"] = [_emby_media_source(eps[0], 0, vid, base)] if eps else []
        item["Path"] = str(eps[0].get("url") or "") if eps else ""
    return item


def _emby_playback_info(item_id: str, base: str) -> Dict[str, Any]:
    kind, vid, num = _emby_item_id_parts(item_id)
    vod = _emby_vod_detail(vid)
    if not vod:
        d = _okemby_detail(item_id, base)
        ms = (d or {}).get("MediaSources") or []
        return {"MediaSources": ms, "PlaySessionId": "ps-ok",
                "ErrorCode": "Success" if ms else "NoMediaError"}
    eps = _emby_episodes_from_vod(vod)
    if kind == "ep":
        if 0 <= num < len(eps):
            return {"MediaSources": [_emby_media_source(eps[num], num, item_id, base)],
                    "PlaySessionId": "ps-%s" % hashlib.md5(item_id.encode()).hexdigest()[:12],
                    "ErrorCode": "Success"}
        return {"MediaSources": [], "PlaySessionId": "ps", "ErrorCode": "NoMediaError"}
    if len(eps) > 1:
        return {"MediaSources": [], "PlaySessionId": "ps", "ErrorCode": "NoMediaError"}
    srcs = [_emby_media_source(e, i, vid, base) for i, e in enumerate(eps)]
    return {"MediaSources": srcs,
            "PlaySessionId": "ps-%s" % hashlib.md5(vid.encode()).hexdigest()[:12],
            "ErrorCode": "Success" if srcs else "NoMediaError"}


def _emby_list_items(parent_id: str, start: int, limit: int, wd: str, base: str,
                     extra: Optional[Dict[str, str]] = None) -> Tuple[List[Any], int]:
    """返回 (items, total)"""
    if parent_id.startswith("se:"):
        kind, vid, season = _emby_item_id_parts(parent_id)
        vod = _emby_vod_detail(vid)
        if not vod:
            return [], 0
        eps = _emby_episodes_from_vod(vod)
        all_ep = [(i, e) for i, e in enumerate(eps) if int(e.get("season") or 1) == season]
        total = len(all_ep)
        out = [_emby_episode_item(e, vod, i) for i, e in all_ep[start:start + limit]]
        return out, total

    if parent_id.startswith("lib:"):
        tid = parent_id[4:]
        qs = {"ac": ["videolist"], "t": [tid], "pg": [str(start // 100 + 1)]}
    elif parent_id:
        # 免扫4K（远程 Emby）的库 / 季
        return _okemby_list(parent_id, start, limit, wd, extra)
    elif wd:
        qs = {"ac": ["videolist"], "wd": [wd], "pg": [str(start // 100 + 1)]}
    else:
        return [], 0
    try:
        data = handle_vod(qs, base)
    except Exception:
        return [], 0
    lst = data.get("list") or []
    total = int(data.get("total") or len(lst))
    off = start % 100
    chunk = lst[off:off + limit]
    out = []
    for vod in chunk:
        if not isinstance(vod, dict):
            continue
        out.append(_emby_item(vod, _emby_looks_series(vod)))
    _emby_warm_covers(chunk)   # chunk 是原始 vod 字典（含 vod_pic）
    if wd and not parent_id and len(out) < 8:
        # 只有 MediaHub 结果太少时才去查免扫4K 远端（它一次要 1–4 秒，搜索会被拖慢）
        r_items, r_total = _okemby_list("", 0, limit, wd)
        out.extend(r_items)
        total += r_total
    return out, total


def _emby_auth_response(base: str) -> Dict[str, Any]:
    return {
        "User": _emby_user(),
        "SessionInfo": {
            "Id": "emby-session-1",
            "UserId": _EMBY_UID,
            "UserName": "mediahub",
            "DeviceId": "mediahub-client",
            "Client": "Mediabrowser",
            "PlayableMediaTypes": ["Video"],
            "SupportedCommands": [],
            "IsAdmin": True,
        },
        "AccessToken": _EMBY_TOKEN,
        "ServerId": _EMBY_SID,
    }


def _emby_route_prefix(path: str) -> bool:
    for p in ("/System", "/Users", "/Items", "/Videos", "/Shows", "/Sessions",
              "/DisplayPreferences", "/Devices", "/emby", "/PlaybackInfo", "/UserViews",
              "/Library", "/Branding", "/Notifications", "/SyncPlay", "/Genres", "/Persons",
              "/Studios", "/Artists", "/Trailers", "/Localization", "/LiveTv", "/Playlists",
              "/Search"):
        if path == p or path.startswith(p + "/") or path.startswith(p + "."):
            return True
    return False


def emby_dispatch(method: str, path: str, qs: Dict[str, List[str]], body: bytes, base: str) -> Tuple[str, Any, int]:
    """返回 (kind, payload, status)：kind = json / redirect / status"""
    method = (method or "GET").upper()
    p = path
    if p.startswith("/emby"):
        p = p[5:] or "/"
    parts = [x for x in p.split("/") if x]

    # ---- 系统信息 ----
    if p == "/System/Info/Public" or p == "/System/Info":
        return ("json", {"Id": _EMBY_SID, "ServerName": _EMBY_NAME, "Version": _EMBY_VERSION,
                         "ProductName": "Emby Server", "OperatingSystem": "Linux",
                         "StartupWizardCompleted": True}, 200)
    if p == "/System/Configuration/Public":
        return ("json", {}, 200)
    if p.startswith("/System/") or p.startswith("/Branding/") or p.startswith("/Notifications"):
        return ("json", {}, 200)

    # ---- 登录 ----
    if p == "/Users/AuthenticateByName" and method == "POST":
        return ("json", _emby_auth_response(base), 200)
    if p.startswith("/Users/AuthenticateByName"):
        return ("json", _emby_auth_response(base), 200)
    if p == "/Users/Public":
        return ("json", [{"Id": _EMBY_UID, "Name": "mediahub", "HasPassword": False,
                          "HasConfiguredPassword": False, "PrimaryImageTag": None}], 200)

    # ---- 用户 ----
    if len(parts) >= 2 and parts[0] == "Users":
        uid = parts[1]
        if len(parts) == 2 and method == "GET":
            return ("json", _emby_user(), 200)
        if len(parts) == 3 and parts[2] == "Views":
            vs = _emby_views()
            return ("json", {"Items": vs, "TotalRecordCount": len(vs)}, 200)
        if len(parts) == 3 and parts[2] == "Items":
            parent = _first(qs, "ParentId", "parentId", default="")
            start = _to_int(_first(qs, "StartIndex", default="0"), 0)
            limit = _to_int(_first(qs, "Limit", default="50"), 50)
            if limit <= 0:
                limit = 50
            wd = _first_ci(qs, "SearchTerm", "searchTerm", "Query", default="")
            extra: Dict[str, str] = {}
            for k in ("IncludeItemTypes", "ExcludeItemTypes", "SortBy", "SortOrder", "Genres",
                      "IsMovie", "IsSeries", "Filters", "CollapseBoxSetItems", "IsPlayed"):
                v = _first(qs, k)
                if v:
                    extra[k] = v
            items, total = _emby_list_items(parent, start, limit, wd, base, extra)
            return ("json", {"Items": items, "TotalRecordCount": total, "StartIndex": start}, 200)
        if len(parts) >= 4 and parts[2] == "Items":
            rest = "/".join(parts[3:])
            if rest == "Latest":
                items, total = _emby_list_items("lib:1", 0, 24, "", base)
                return ("json", items, 200)
            if rest in ("Resume", "NextUp"):
                return ("json", {"Items": [], "TotalRecordCount": 0}, 200)
            # /Users/{uid}/Items/{itemId}[/...]
            if "/Images/" in rest:
                iid = rest.split("/Images/")[0]
                return _emby_image(iid, qs, base)
            if rest.endswith("/PlaybackInfo"):
                iid = rest[:-len("/PlaybackInfo")]
                return ("json", _emby_playback_info(iid, base), 200)
            iid = rest
            d = _emby_item_detail(iid, base)
            if d is None:
                return ("json", {"error": "not found"}, 404)
            return ("json", d, 200)
        if len(parts) >= 4 and parts[2] == "PlayedItems":
            return ("json", {"Played": True}, 200)

    # ---- 批量 items ----
    # ---- 搜索提示（Jellyfin 风格：/Search/Hints、/Users/{uid}/SearchHints）----
    if p == "/Search/Hints" or (parts and parts[-1] == "SearchHints"):
        wd = _first_ci(qs, "SearchTerm", "searchTerm", "Query", default="")
        limit = _to_int(_first_ci(qs, "Limit", "limit", default="20"), 20)
        if limit <= 0:
            limit = 20
        items, total = (_emby_list_items("", 0, limit, wd, base, None) if wd else ([], 0))
        hints = [{
            "ItemId": it.get("Id"), "Name": it.get("Name"), "Type": it.get("Type"),
            "MediaType": "Video", "ProductionYear": it.get("ProductionYear"),
            "ImageTag": (it.get("ImageTags") or {}).get("Primary"),
            "ServerId": _EMBY_SID, "MatchedTerm": wd,
        } for it in items]
        return ("json", {"SearchHints": hints, "TotalRecordCount": total, "StartIndex": 0}, 200)

    if parts and parts[0] == "Items":
        if len(parts) == 1:
            parent = _first_ci(qs, "ParentId", "parentId", default="")
            start = _to_int(_first_ci(qs, "StartIndex", "startIndex", default="0"), 0)
            limit = _to_int(_first_ci(qs, "Limit", "limit", default="50"), 50)
            if limit <= 0:
                limit = 50
            wd = _first_ci(qs, "SearchTerm", "searchTerm", "Query", default="")
            extra: Dict[str, str] = {}
            for k in ("IncludeItemTypes", "ExcludeItemTypes", "SortBy", "SortOrder", "Genres",
                      "IsMovie", "IsSeries", "Filters", "CollapseBoxSetItems", "IsPlayed"):
                v = _first_ci(qs, k)
                if v:
                    extra[k] = v
            if not parent and not wd:
                return ("json", {"Items": [], "TotalRecordCount": 0}, 200)
            items, total = _emby_list_items(parent, start, limit, wd, base, extra)
            return ("json", {"Items": items, "TotalRecordCount": total, "StartIndex": start}, 200)
        iid = parts[1]
        rest = "/".join(parts[2:])
        if rest == "PlaybackInfo":
            return ("json", _emby_playback_info(iid, base), 200)
        if rest.startswith("Images/"):
            return _emby_image(iid, qs, base)
        if rest == "":
            d = _emby_item_detail(iid, base)
            if d is None:
                return ("json", {"error": "not found"}, 404)
            return ("json", d, 200)
        return ("json", {}, 200)

    # ---- 播放流 ----
    if parts and parts[0] == "Videos":
        iid = parts[1] if len(parts) > 1 else ""
        if "stream" in "/".join(parts[2:]) or (len(parts) >= 3 and "stream" in parts[2]):
            url = _emby_stream_url(iid, base)
            if not url:
                return ("json", {"error": "no url"}, 404)
            return ("redirect", url, 302)
        return ("json", {}, 200)

    # ---- 剧集 ----
    if parts and parts[0] == "Shows":
        sid = parts[1] if len(parts) > 1 else ""
        rest = "/".join(parts[2:])
        vod = _emby_vod_detail(sid)
        if not vod:
            # 免扫4K 远程 Emby 的剧集
            try:
                if rest == "Seasons":
                    return ("json", _okemby_get("/Shows/%s/Seasons" % sid,
                                                {"UserId": _OKEMBY_UID}), 200)
                if rest == "Episodes":
                    pr = {"UserId": _OKEMBY_UID}
                    _sid = _first(qs, "SeasonId", default="")
                    if _sid:
                        pr["SeasonId"] = _sid
                    return ("json", _okemby_get("/Shows/%s/Episodes" % sid, pr), 200)
                if rest == "":
                    d = _okemby_detail(sid, base)
                    if d:
                        return ("json", d, 200)
            except Exception as exc:
                print("[host] 免扫4K Emby shows 失败: %s" % exc)
            return ("json", {"Items": [], "TotalRecordCount": 0}, 200)
        eps = _emby_episodes_from_vod(vod)
        if rest == "":
            item = _emby_item(vod, True)
            return ("json", item, 200)
        if rest == "Seasons":
            seasons: Dict[int, Tuple[str, int]] = {}
            for e in eps:
                s = int(e.get("season") or 1)
                cnt = seasons.get(s, (e.get("season_name") or "", 0))[1] + 1
                seasons[s] = (e.get("season_name") or "", cnt)
            items = [_emby_season_item(s, seasons[s][0], vod, seasons[s][1]) for s in sorted(seasons)]
            return ("json", {"Items": items, "TotalRecordCount": len(items)}, 200)
        if rest == "Episodes":
            season_id = _first(qs, "SeasonId", default="")
            if season_id:
                _, _, season = _emby_item_id_parts(season_id)
            else:
                season = 0
            items = []
            for i, e in enumerate(eps):
                if season and int(e.get("season") or 1) != season:
                    continue
                items.append(_emby_episode_item(e, vod, i))
            return ("json", {"Items": items, "TotalRecordCount": len(items)}, 200)
        return ("json", {"Items": [], "TotalRecordCount": 0}, 200)

    # ---- 会话/进度 ----
    if p.startswith("/Sessions"):
        return ("status", None, 204)
    if p.startswith("/DisplayPreferences") or p.startswith("/Users"):
        return ("json", {}, 200)

    # 兜底
    if method == "GET":
        return ("json", {"Items": [], "TotalRecordCount": 0}, 200)
    return ("status", None, 204)


_EMBY_IMG_CACHE: Dict[str, Any] = {}   # (ts, bytes, ctype)
_EMBY_IMG_LOCK = threading.Lock()
_EMBY_IMG_TTL = 6 * 3600


def _embyimg_fetch(item_id: str, width: str = "300") -> Tuple[bytes, str]:
    """从免扫4K 的 Emby 服务器拉封面，带 6 小时内存缓存（远端一次要 1.5–2 秒）。"""
    key = "%s|%s" % (item_id, width)
    now = time.time()
    with _EMBY_IMG_LOCK:
        hit = _EMBY_IMG_CACHE.get(key)
        if hit and (now - hit[0]) < _EMBY_IMG_TTL:
            return hit[1], hit[2]
    url = ("%s/emby/Items/%s/Images/Primary?maxWidth=%s&api_key=%s" % (
        _OKEMBY_HOST, urllib.parse.quote(str(item_id)), urllib.parse.quote(str(width or "300")), _OKEMBY_TOKEN))
    data, ctype = b"", "image/jpeg"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0", "Referer": _OKEMBY_HOST + "/"})
        with urllib.request.urlopen(req, timeout=20) as r:
            ctype = r.headers.get("Content-Type") or "image/jpeg"
            data = r.read()
    except Exception as exc:
        print("[host] 拉 Emby 封面失败 %s: %s" % (item_id, exc))
    if data:
        with _EMBY_IMG_LOCK:
            _EMBY_IMG_CACHE[key] = (now, data, ctype)
            if len(_EMBY_IMG_CACHE) > 1500:
                for k in list(_EMBY_IMG_CACHE)[:500]:
                    _EMBY_IMG_CACHE.pop(k, None)
    return data, ctype


def _emby_image(item_id: str, qs: Dict[str, List[str]], base: str) -> Tuple[str, Any, int]:
    """图片：优先用列表时记下的封面（0 缓存查表），没有再去取详情。"""
    kind, vid, num = _emby_item_id_parts(item_id)
    _pic = ""
    with _EMBY_PIC_LOCK:
        _pic = _EMBY_PIC.get(vid, "")
    if _pic:
        return _emby_image_from_pic(_pic, item_id, base, qs)
    vod = _emby_vod_detail(vid)
    if vod:
        _emby_remember_pic(vod)
    if not vod:
        maxw = _first(qs, "maxWidth", "w", default="300")
        return ("redirect", "%s/embyimg/%s?w=%s" % (base, urllib.parse.quote(str(item_id)), maxw), 302)
    return _emby_image_from_pic(str(vod.get("vod_pic") or ""), item_id, base, qs)


def _emby_image_from_pic(pic: str, item_id: str, base: str,
                         qs: Optional[Dict[str, List[str]]] = None) -> Tuple[str, Any, int]:
    if not pic:
        return ("status", None, 404)
    if pic.startswith("{BASE}"):
        pic = pic.replace("{BASE}", base)
    # 直接吐图片字节（省掉客户端再跑一次 /img 的往返；_fetch_image 里有 6 小时缓存）
    u = pic
    if "/img?u=" in pic:
        try:
            u = urllib.parse.parse_qs(urllib.parse.urlparse(pic).query).get("u", [pic])[0]
        except Exception:
            u = pic
    if qs and "image.tmdb.org/t/p/w342/" in u:
        try:
            mw = int(_first(qs, "maxWidth", "w", default="300") or 300)
        except Exception:
            mw = 300
        if mw <= 240:
            u = u.replace("/t/p/w342/", "/t/p/w185/")   # 小尺寸：字节少 60%（185px 够列表用）
    data, ctype = _fetch_image(u)
    if data:
        return ("bytes", (data, ctype), 200)
    return ("redirect", pic, 302)


def _emby_stream_url(item_id: str, base: str) -> str:
    kind, vid, num = _emby_item_id_parts(item_id)
    vod = _emby_vod_detail(vid)
    if not vod:
        return "%s/emby/Videos/%s/stream?static=true&api_key=%s" % (
            _OKEMBY_HOST, urllib.parse.quote(str(item_id)), _OKEMBY_TOKEN)
    eps = _emby_episodes_from_vod(vod)
    raw = ""
    if kind == "ep":
        if 0 <= num < len(eps):
            raw = str(eps[num].get("url") or "")
    elif eps:
        raw = str(eps[0].get("url") or "")
    if not raw:
        return ""
    if "/play?e=" in raw or raw.startswith("/play?"):
        # 详情没内联直链时给的是宿主 /play 链接 → 直接取出 e 去解析 dav 直链
        # （不能 302 到 /play，那样视频字节会走 Render 代理，太慢）
        try:
            _q = urllib.parse.parse_qs(urllib.parse.urlparse(raw).query)
            _e = (_q.get("e") or [""])[0]
            if _e:
                _r = SPIDER.playerContent("MediaHub", _e)
                if isinstance(_r, dict) and str(_r.get("url") or "").startswith("http"):
                    return str(_r.get("url"))
        except Exception as exc:
            print("[host] Emby 播放地址解析失败: %s" % exc)
    if re.match(r"^https?://", raw):
        return raw
    # 剧集 id 形如 "资源id|base64" → 现解析成 dav 直链（带缓存）
    try:
        url = resolve_play(raw)
        if url and url.startswith("http"):
            return url
    except Exception:
        pass
    return raw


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
    }, {
        "key": "yue",
        "name": "夜月TV·网页放映厅",
        "type": 1,
        "api": base + "/yue/api.php/provide/vod/",
        "searchable": 1,
        "quickSearch": 1,
        "filterable": 0,
    }] + list(bundle.get("sites") or [])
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
            {
                "key": "yue",
                "name": "夜月TV·网页放映厅",
                "type": 1,
                "api": base + "/yue/api.php/provide/vod/",
                "searchable": 1,
                "quickSearch": 1,
                "filterable": 0,
            },
        ],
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
  <li><b>Emby 客户端（爆米花 / SenPlayer / CapyPlayer）：</b>服务器地址 <code>__BASE__</code>，用户名密码随便填（里面含 9 个 MediaHub 库 + 12 个「免扫4K」库）</li>
  <li><b>第三方入口 · 影猫の仓库（NoxTV，TV/手机 App；扫码登录 + VIP，封闭客户端，非 TVBox 源）：</b>官网下载 <a href="https://www.ymck.pro/">ymck.pro</a> · TV 版 <a href="https://www.ymck.pro/rebozj_tv-v1.0.2.apk">rebozj_tv-v1.0.2.apk</a> · 内容站 <a href="https://www.rebozj.cc">rebozj.cc</a></li>
  <li><b>第三方入口 · 4K 网盘资源站（115/夸克/百度网盘 · BT 下载索引，非在线播放、非 TVBox 源）：</b>4KTOP <a href="https://4ktop.com/">4ktop.com</a>（115网盘/夸克）· iMAX4K <a href="https://www.imax4k.com/">imax4k.com</a>（百度/迅雷/夸克）</li>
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
        try:
            self.send_header("X-Host-Ms", str(int((time.time() - getattr(self, "_t0", time.time())) * 1000)))
        except Exception:
            pass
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

    def do_POST(self) -> None:  # noqa: N802
        self._handle()

    def do_PUT(self) -> None:  # noqa: N802
        self._handle()

    def do_DELETE(self) -> None:  # noqa: N802
        self._handle()

    def _read_body(self) -> bytes:
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except Exception:
            n = 0
        if n <= 0:
            return b""
        try:
            return self.rfile.read(min(n, 1 << 20))
        except Exception:
            return b""

    def _handle(self) -> None:
        try:
            global _LAST_REQ_TS
            self._t0 = time.time()
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path.rstrip("/") or "/"
            qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
            if path not in ("/health", "/ping"):
                _LAST_REQ_TS = self._t0

            if _emby_route_prefix(path):
                _host = self.headers.get("Host") or ("127.0.0.1:%d" % PORT)
                _proto = self.headers.get("X-Forwarded-Proto") or "http"
                _base = "%s://%s" % (_proto, _host)
                _body = self._read_body()
                _epath = urllib.parse.unquote(parsed.path)
                _kind, _payload, _status = emby_dispatch(self.command, _epath, qs, _body, _base)
                if _kind == "json":
                    self._send_json(_payload, _status)
                elif _kind == "bytes":
                    _b, _ct = _payload
                    self._send(_b, _ct, max_age=86400 * 7)
                elif _kind == "redirect":
                    self.send_response(302)
                    self.send_header("Location", str(_payload))
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                else:
                    self.send_response(_status or 204)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                return

            if path == "/api.php/provide/vod":
                host = self.headers.get("Host") or ("127.0.0.1:%d" % PORT)
                proto = self.headers.get("X-Forwarded-Proto") or "http"
                base = "%s://%s" % (proto, host)
                data = handle_vod(qs, "{BASE}")
                data.pop("_search", None)
                body = json.dumps(data, ensure_ascii=False).replace("{BASE}", base).encode("utf-8")
                self._send(body, "application/json; charset=utf-8")
                return
            if path == "/yue/api.php/provide/vod":
                self._send_json(handle_yue_vod(qs))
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
            if path.startswith("/embyimg/"):
                iid = urllib.parse.unquote(path[len("/embyimg/"):]).strip("/")
                w = _first(qs, "w", "maxWidth", default="300")
                data, ctype = _embyimg_fetch(iid, w)
                if data:
                    self._send(data, ctype, max_age=86400 * 7)
                else:
                    self._send_json({"code": 0, "msg": "image unavailable"}, 502)
                return
            if path in ("/img", "/image"):
                img_url = _first(qs, "u", "url", default="")
                data, ctype = _fetch_image(img_url)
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
                _img_n = len(_IMG_CACHE)
                hits = sum(1 for v in list(_DOUBAN_CACHE.values()) if v[1])
                self._send_json({
                    "ok": True, "spider": type(SPIDER).__name__,
                    "jar_ready": _JAR_CACHE is not None, "jar_md5": _JAR_MD5,
                    "tmdb_token": bool(_TMDB_TOKEN), "tmdb_err": _TMDB_ERR,
                    "poster_cache": len(_DOUBAN_CACHE), "poster_hits": hits,
                    "douban_throttled": _DOUBAN_THROTTLED,
                    "img_cache": _img_n,
                    "vod_cache": len(_VOD_CACHE),
                    "keepwarm": int(_KEEPWARM_LAST),
                })
                try:
                    threading.Thread(target=_keep_warm_bg, daemon=True).start()
                except Exception:
                    pass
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


_KEEPWARM_LAST = 0.0
_KEEPWARM_LOCK = threading.Lock()


def _keep_warm_bg() -> None:
    """UptimeRobot 每 5 分钟 ping /health → 顺手把快过期的分类列表在后台续上（只在没人访问时做）。
    这样用户来的每一刻缓存都是热的。"""
    global _KEEPWARM_LAST
    now = time.time()
    if (now - _KEEPWARM_LAST) < 120:
        return
    if (now - _LAST_REQ_TS) < 30:        # 刚有人在用 → 别抢 CPU
        return
    with _KEEPWARM_LOCK:
        if (time.time() - _KEEPWARM_LAST) < 120:
            return
        _KEEPWARM_LAST = time.time()
    try:
        try:
            n_cls = len(get_classes())
        except Exception:
            n_cls = 9
        # 每次 ping 只续 2 个最旧/最缺的分类（0.1 核一次续 9 个会把机器拖死）
        cand: List[Tuple[float, str]] = []
        for i in range(1, n_cls + 1):
            tid = str(i)
            qs = {"ac": ["videolist"], "t": [tid], "pg": ["1"]}
            hit = _VOD_CACHE.get(_vod_cache_key(qs))
            age = (now - hit[0]) if hit else 1e9
            if age < (_VOD_CACHE_TTL - 600):
                continue                  # 还新鲜
            cand.append((age, tid))
        cand.sort(reverse=True)
        for _age, tid in cand[:2]:
            qs = {"ac": ["videolist"], "t": [tid], "pg": ["1"]}
            _warm_one(qs)
            time.sleep(1.5)
    except Exception as exc:
        print("[host] keep-warm 失败: %s" % exc)


_LAST_REQ_TS = 0.0     # 最近一次真实请求时间（预热只在闲时跑）


def _warm_loop() -> None:
    """后台预热：启动后把各分类前 2 页的列表和海报缓存都填好 —— 用户翻页时命中缓存，秒出。
    空闲才跑：最近 5 分钟有人访问就不预热，免得在 0.1 核 CPU 上跟用户请求抢资源。"""
    global _WARM_STARTED
    if _WARM_STARTED:
        return
    _WARM_STARTED = True
    time.sleep(4)
    while True:
        try:
            if (time.time() - _LAST_REQ_TS) < 300:
                time.sleep(60)
                continue
            now = time.time()
            try:
                n_classes = len(get_classes())
            except Exception:
                n_classes = 0
            done = 0
            for idx in range(1, min(n_classes, 3) + 1):   # 只默认预热前 3 个分类（其余按需，0.1 核撑不住）
                tid = str(idx)
                visited = (now - _HOT_CLASSES.get(tid, 0)) < 1800
                limit = min(24, max(2, _DEEPEST_PAGE.get(tid, 0) + 4)) if visited else 1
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
        time.sleep(900)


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
            cfg.set("detail", "dav_inline", value=False)      # 详情不预解析直链（60 集要 60 次 webdav，Render 上要 40 秒）；播放走 /play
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

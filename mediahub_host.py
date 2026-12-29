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

_EMBY_TRACE: List[str] = []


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


# 默认分类表（与 mediahub_zhetian 的 9 个库一一对应）：上游超时/断网时兜底，保证 Emby 库列表不空
_DEFAULT_CLASSES: List[Dict[str, str]] = [
    {"type_id": "1", "type_name": "最新资源", "_tid": "latest"},
    {"type_id": "2", "type_name": "1080p·手机可播", "_tid": "kw:1080p"},
    {"type_id": "3", "type_name": "4K专区", "_tid": "kw:4K"},
    {"type_id": "4", "type_name": "蓝光原盘", "_tid": "kw:蓝光"},
    {"type_id": "5", "type_name": "合集", "_tid": "kw:合集"},
    {"type_id": "6", "type_name": "2026年", "_tid": "year:2026"},
    {"type_id": "7", "type_name": "2025年", "_tid": "year:2025"},
    {"type_id": "8", "type_name": "2024年", "_tid": "year:2024"},
    {"type_id": "9", "type_name": "2023年", "_tid": "year:2023"},
]
MH_CLASSES_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".mh_classes.json")
_CLS_REFRESHING = {"on": False}

def _classes_fetch_bg() -> None:
    """后台向上游拉真实分类，成功后更新 CLASSES 并落盘。"""
    if _CLS_REFRESHING["on"]:
        return
    _CLS_REFRESHING["on"] = True
    def _run():
        global CLASSES
        try:
            home = SPIDER.homeContent(False) or {}
            got: List[Dict[str, str]] = []
            for index, item in enumerate(home.get("class", []) or [], 1):
                if isinstance(item, dict):
                    got.append({"type_id": str(index),
                                "type_name": str(item.get("type_name", "")),
                                "_tid": str(item.get("type_id", ""))})
            if got:
                with CLASS_LOCK:
                    CLASSES = got
                try:
                    with open(MH_CLASSES_FILE, "w", encoding="utf-8") as fh:
                        json.dump(got, fh, ensure_ascii=False)
                except Exception:
                    pass
        except Exception as exc:
            print("[host] 分类后台刷新失败: %s" % exc)
        finally:
            _CLS_REFRESHING["on"] = False
    threading.Thread(target=_run, daemon=True).start()

def get_classes() -> List[Dict[str, str]]:
    """分类表：class_name/class_url → 磁盘缓存 → 内置默认表（绝不等网络），后台再刷新。"""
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
                if os.path.isfile(MH_CLASSES_FILE):
                    d = json.load(open(MH_CLASSES_FILE, "r", encoding="utf-8"))
                    if isinstance(d, list) and d and isinstance(d[0], dict) and d[0].get("_tid"):
                        result = d
            except Exception:
                pass
        if not result:
            result = [dict(x) for x in _DEFAULT_CLASSES]
            _classes_fetch_bg()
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


_OKEMBY_VIEWS_LOCK = threading.Lock()
_OKEMBY_VIEWS_BUSY = {"on": False}

def _okemby_views_refresh() -> List[Dict[str, Any]]:
    now = time.time()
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

def _okemby_views() -> List[Dict[str, Any]]:
    """永不阻塞：有旧值就先回旧值并后台刷新；没缓存最多等 2.5s。"""
    now = time.time()
    items = _OKEMBY_VIEWS.get("items")
    ts = float(_OKEMBY_VIEWS.get("ts") or 0)
    if items and (now - ts) < 600:
        return list(items)
    if items:
        if not _OKEMBY_VIEWS_BUSY["on"]:
            _OKEMBY_VIEWS_BUSY["on"] = True
            def _bg():
                try:
                    _okemby_views_refresh()
                finally:
                    _OKEMBY_VIEWS_BUSY["on"] = False
            threading.Thread(target=_bg, daemon=True).start()
        return list(items)
    # 冷启动没缓存：最多等 2.5 秒，超时也让请求先回去（线程继续跑完）
    done = threading.Event()
    box: Dict[str, Any] = {}
    def _bg2():
        try:
            box["items"] = _okemby_views_refresh()
        finally:
            done.set()
    threading.Thread(target=_bg2, daemon=True).start()
    done.wait(2.5)
    return list(box.get("items") or [])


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
    out.extend(_py_views_all())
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
    # 1) 先看本地详情缓存（成功 1h；失败 30s；上游挂时宁可回最后已知值也不判没数据）
    now = time.time()
    with _EMBY_DET_LOCK:
        hit = _EMBY_DET_CACHE.get(vod_id)
    if hit:
        ts, val = hit
        ok_ttl = 3600.0 if val else 30.0
        if val and (now - ts) < ok_ttl:
            return val                       # 近期成功 → 秒回，不打上游
        if not val and (now - ts) < 30:
            return None                       # 近期失败 → 别立刻再打上游
    # 2) 快速查上游（单试、超时 8s；失败不阻塞太久）
    vod = None
    try:
        cfg = getattr(SPIDER, "config", None)
        if cfg is not None and hasattr(cfg, "set"):
            cfg.set("retry", "timeout", value=8); cfg.set("retry", "max_retries", value=1)
        setattr(SPIDER, "_emby_no_inline", True)
        try:
            data = handle_vod({"ac": ["detail"], "ids": [vod_id]}, "{BASE}")
        finally:
            setattr(SPIDER, "_emby_no_inline", False)
        lst = data.get("list") or []
        if lst and isinstance(lst[0], dict):
            vod = lst[0]
    except Exception:
        vod = None
    # 3) 写缓存：成功存(1h)；失败存 30s。上游失败但有过成功值 → 保留旧值兜底
    need_save = False
    with _EMBY_DET_LOCK:
        if vod:
            _EMBY_DET_CACHE[vod_id] = (now, vod)
            need_save = True
        else:
            prev = _EMBY_DET_CACHE.get(vod_id)
            if prev and prev[1]:
                # 上游此刻挂了，但缓存里有最后成功的详情 → 直接兜底返回（爆米花仍能出数据）
                _EMBY_DET_CACHE[vod_id] = prev
                with _EMBY_DET_LOCK:
                    return _EMBY_DET_CACHE[vod_id][1]
            # 没有可用旧值才记"失败"(30s 内不再打上游)
            _EMBY_DET_CACHE[vod_id] = (now, None)
            need_save = True
            if len(_EMBY_DET_CACHE) > 1000:
                for k in list(_EMBY_DET_CACHE)[:300]:
                    _EMBY_DET_CACHE.pop(k, None)
    if need_save:
        _emby_det_save()
    return vod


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
    if item_id.startswith(("pyi:", "pye:")):
        return _py_item_detail(item_id, base)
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
    if item_id.startswith(("pyi:", "pye:")):
        return _py_playback_info(item_id, base)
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
    if parent_id.startswith("pyv:") or (parent_id.startswith("se:") and parent_id.split(":")[1] in _PYV):
        return _py_list_items(parent_id, start, limit, wd)
    if parent_id in ("0", "root"):
        # 根目录 = 全部媒体库（部分客户端首页直接拉 ParentId=0）
        vs = _emby_views()
        items = [{"Name": v["Name"], "ServerId": _EMBY_SID, "Id": v["Id"],
                  "Type": "CollectionFolder", "CollectionType": v.get("CollectionType", "movies"),
                  "IsFolder": True, "MediaType": "Unknown"} for v in vs]
        return items, len(items)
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

    # ---- 计数（部分客户端首页会拉）----
    if len(parts) >= 1 and parts[0] == "Items" and len(parts) >= 2 and parts[1] == "Counts":
        return ("json", {"MovieCount": 0, "SeriesCount": 0, "EpisodeCount": 0,
                         "ArtistCount": 0, "ProgramCount": 0, "TrailerCount": 0,
                         "SongCount": 0, "AlbumCount": 0, "MusicVideoCount": 0,
                         "BoxSetCount": 0, "BookCount": 0, "ItemCount": 0}, 200)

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
        if sid.startswith("pyi:"):
            # py 源剧集：/Shows/{pyi}/Seasons、/Shows/{pyi}/Episodes、/Shows/{pyi}
            ip = sid.split(":")
            if len(ip) >= 3:
                nm, vnum = ip[1], ip[2]
                pvod = _py_detail(nm, vnum)
                if not pvod:
                    return ("json", {"Items": [], "TotalRecordCount": 0}, 200)
                peps = _emby_episodes_from_vod(pvod)
                if rest == "Seasons":
                    seas: Dict[int, List[Any]] = {}
                    for e in peps:
                        s = int(e.get("season") or 1)
                        if s not in seas:
                            seas[s] = [e.get("season_name") or "", 0]
                        seas[s][1] += 1
                    items = [{
                        "Name": seas[s][0] or ("第%d季" % s),
                        "ServerId": _EMBY_SID,
                        "Id": "se:%s:%s:%d" % (nm, vnum, s),
                        "Type": "Season", "MediaType": "Video",
                        "IndexNumber": s, "SeriesId": sid,
                        "SeriesName": str(pvod.get("vod_name") or ""),
                        "IsFolder": True, "ChildCount": seas[s][1],
                        "ImageTags": {}, "BackdropImageTags": [],
                    } for s in sorted(seas)]
                    return ("json", {"Items": items, "TotalRecordCount": len(items)}, 200)
                if rest == "Episodes":
                    season_id = _first(qs, "SeasonId", default="")
                    season = 0
                    if season_id:
                        sse = season_id.split(":")
                        if len(sse) >= 4 and sse[0] == "se":
                            try:
                                season = int(sse[3])
                            except Exception:
                                season = 0
                    items = []
                    for i, e in enumerate(peps):
                        if season and int(e.get("season") or 1) != season:
                            continue
                        it = _emby_episode_item(e, pvod, i)
                        it["Id"] = "pye:%s:%s:%d" % (nm, vnum, i)
                        it["SeriesId"] = sid
                        it["SeasonId"] = "se:%s:%s:%d" % (nm, vnum, int(e.get("season") or 1))
                        items.append(it)
                    return ("json", {"Items": items, "TotalRecordCount": len(items)}, 200)
                if rest == "":
                    d = _py_item_detail(sid, base)
                    if d:
                        return ("json", d, 200)
                    return ("json", {"error": "not found"}, 404)
                return ("json", {}, 200)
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

    # ---- 媒体库列表（爆米花首页走这里）----
    if p.startswith("/Library/MediaFolders") or p.startswith("/Library/VirtualFolders"):
        vs = _emby_views()
        mfs = [{
            "Id": v["Id"], "Name": v["Name"], "Type": "CollectionFolder",
            "CollectionType": v.get("CollectionType", "Movies"),
            "ServerId": _EMBY_SID, "ParentId": "0", "SortName": v["Name"],
            "ImageTags": v.get("ImageTags", {}), "CanDelete": False, "CanDownload": False,
            "Paths": [],
        } for v in vs]
        return ("json", {"Items": mfs, "TotalRecordCount": len(mfs)}, 200)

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
    if item_id.startswith(("pyi:", "pye:")):
        return _py_image(item_id, base, qs)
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
    if item_id.startswith(("pyi:", "pye:")):
        return _py_stream_url(item_id, base)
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


# ===================== 影视仓 py 加载器 · 内嵌 Python 爬虫 =====================
# 两个 py 爬虫以 base64 内嵌，伺服在 /py/<name>.py；配置里作为 type:3 站点（api 指向 .py URL）。
# yezi4k   = 椰子4K（纯标准库，影视仓 py 加载器可直接跑）
# muqixinghe = 幕启星河（需客户端 py 环境含 requests + pycryptodome）
_PY_SOURCES_B64 = {
    "yezi4k": "IyAtKi0gY29kaW5nOiB1dGYtOCAtKi0KIyDmpLDlrZA0SyBUVkJveCBQeXRob24g5rqQ77yIZ1JQQytwcm90b2J1Zu+8jOe6r+agh+WHhuW6k++8muaJi+WGmSBIVFRQLzLjgIFFZDI1NTE544CBWDI1NTE544CBQUVT77yJCiMgNEvni6zlrrbnur/nva7liY3vvJvml6DmiavnoIHnvZHnm5jot6/nur/jgIIKaW1wb3J0IHNvY2tldCwgc3NsLCBvcyBhcyBfb3MsIGJhc2U2NCBhcyBfYjY0LCBzdHJ1Y3QsIHRpbWUsIGhhc2hsaWIsIGhtYWMsIGJhc2U2NCwganNvbiwgb3MsIHVybGxpYi5yZXF1ZXN0LCB1cmxsaWIucGFyc2UsIGd6aXAsIGlvLCBzZWNyZXRzLCBzdHJpbmcsIHRocmVhZGluZwoKUEtHPSJjb20uYXNqZGhqaGQubWdkLnA0IjsgVkVSPSIxLjAuMyI7IFNBRkU9IkFLZ0NNNEM2RUNHQTRzazBHemVyU3ZxaDJvRjlwX2ZwIgpCT09UPVsiaHR0cDovL29zcy54bi0tdmhxNTA0YTFveHBzaWpreS5jb20veWV6aS50eHQiLCJodHRwczovLzE4NDg0NjMwOTIuY2RuLjEyM2Nsb3VkZGlzay5jb20vMTg0ODQ2MzA5Mi9jY3QveWV6aS50eHQiLCJodHRwczovLzE4NDQyODMyODYuY2RuLjEyM2Nsb3VkZGlzay5jb20vMTg0NDI4MzI4Ni95eWJmeXluYi95ZXppLnR4dCJdCgojIEFFUyBlbmNyeXB0IHB1cmUKZGVmIF9nZl9tdWwoYSxiKToKICAgIHI9MAogICAgd2hpbGUgYjoKICAgICAgICBpZiBiJjE6IHJePWEKICAgICAgICBhPSgoYTw8MSleMHgxYikmMHhmZiBpZiBhJjB4ODAgZWxzZSAoYTw8MSkmMHhmZjsgYj4+PTEKICAgIHJldHVybiByCmRlZiBfZ2ZfaW52KGEpOgogICAgaWYgYT09MDogcmV0dXJuIDAKICAgIHI9MQogICAgZm9yIF8gaW4gcmFuZ2UoMjU0KTogcj1fZ2ZfbXVsKHIsYSkKICAgIHJldHVybiByClNCT1g9W10KZm9yIGkgaW4gcmFuZ2UoMjU2KToKICAgIHg9X2dmX2ludihpKTsgcz14CiAgICBmb3IgXyBpbiByYW5nZSg0KToKICAgICAgICB4PSgoeDw8MSl8KHg+PjcpKSYweGZmOyBzXj14CiAgICBTQk9YLmFwcGVuZCgoc14weDYzKSYweGZmKQphc3NlcnQgU0JPWFswXT09MHg2MyBhbmQgU0JPWFsxXT09MHg3YyBhbmQgU0JPWFsweDUzXT09MHhlZApSQ09OPVsxLDIsNCw4LDE2LDMyLDY0LDEyOCwyNyw1NCwxMDgsMjE2LDE3MSw3N10KZGVmIGFlc19rZXlfZXhwYW5kKGtleSk6CiAgICBOaz1sZW4oa2V5KS8vNDsgTnI9TmsrNjsgdz1bbGlzdChrZXlbaSo0OmkqNCs0XSkgZm9yIGkgaW4gcmFuZ2UoTmspXQogICAgZm9yIGkgaW4gcmFuZ2UoTmssNCooTnIrMSkpOgogICAgICAgIHQ9bGlzdCh3W2ktMV0pCiAgICAgICAgaWYgaSVOaz09MDoKICAgICAgICAgICAgdD1bU0JPWFt0WzFdXV5SQ09OW2kvL05rLTFdLFNCT1hbdFsyXV0sU0JPWFt0WzNdXSxTQk9YW3RbMF1dXQogICAgICAgIGVsaWYgTms+NiBhbmQgaSVOaz09NDoKICAgICAgICAgICAgdD1bU0JPWFtjXSBmb3IgYyBpbiB0XQogICAgICAgIHcuYXBwZW5kKFt3W2ktTmtdW2pdXnRbal0gZm9yIGogaW4gcmFuZ2UoNCldKQogICAgcmV0dXJuIHcsTnIKZGVmIGFlc19lbmNyeXB0X2Jsb2NrKGtleSxibG9jayk6CiAgICB3LE5yPWFlc19rZXlfZXhwYW5kKGtleSkKICAgIHM9W1tibG9ja1tyKzQqY10gZm9yIGMgaW4gcmFuZ2UoNCldIGZvciByIGluIHJhbmdlKDQpXQogICAgZGVmIGFkZChybmQpOgogICAgICAgIGZvciBjIGluIHJhbmdlKDQpOgogICAgICAgICAgICBmb3IgciBpbiByYW5nZSg0KTogc1tyXVtjXV49d1tybmQqNCtjXVtyXQogICAgZGVmIHN1YigpOgogICAgICAgIGZvciByIGluIHJhbmdlKDQpOgogICAgICAgICAgICBmb3IgYyBpbiByYW5nZSg0KTogc1tyXVtjXT1TQk9YW3Nbcl1bY11dCiAgICBkZWYgc2hpZnQoKToKICAgICAgICBmb3IgciBpbiByYW5nZSgxLDQpOiBzW3JdPXNbcl1bcjpdK3Nbcl1bOnJdCiAgICBkZWYgeHRpbWUoYSk6IHJldHVybiAoKGE8PDEpXjB4MWIpJjB4ZmYgaWYgYSYweDgwIGVsc2UgKGE8PDEpJjB4ZmYKICAgIGRlZiBtaXgoKToKICAgICAgICBmb3IgYyBpbiByYW5nZSg0KToKICAgICAgICAgICAgYT1bc1tyXVtjXSBmb3IgciBpbiByYW5nZSg0KV0KICAgICAgICAgICAgc1swXVtjXT14dGltZShhWzBdKV54dGltZShhWzFdKV5hWzFdXmFbMl1eYVszXQogICAgICAgICAgICBzWzFdW2NdPWFbMF1eeHRpbWUoYVsxXSleeHRpbWUoYVsyXSleYVsyXV5hWzNdCiAgICAgICAgICAgIHNbMl1bY109YVswXV5hWzFdXnh0aW1lKGFbMl0pXnh0aW1lKGFbM10pXmFbM10KICAgICAgICAgICAgc1szXVtjXT14dGltZShhWzBdKV5hWzBdXmFbMV1eYVsyXV54dGltZShhWzNdKQogICAgYWRkKDApCiAgICBmb3Igcm5kIGluIHJhbmdlKDEsTnIpOgogICAgICAgIHN1YigpO3NoaWZ0KCk7bWl4KCk7YWRkKHJuZCkKICAgIHN1YigpO3NoaWZ0KCk7YWRkKE5yKQogICAgcmV0dXJuIGJ5dGVzKHNbcl1bY10gZm9yIGMgaW4gcmFuZ2UoNCkgZm9yIHIgaW4gcmFuZ2UoNCkpCmRlZiBhZXNfZWNiX2I2NChrZXlfc3RyLHBsYWluKToKICAgIGtleT1rZXlfc3RyLmVuY29kZSgpOyBkYXRhPXBsYWluLmVuY29kZSgpCiAgICBwYWQ9MTYtbGVuKGRhdGEpJTE2OyBkYXRhKz1ieXRlcyhbcGFkXSkqcGFkCiAgICByZXR1cm4gYmFzZTY0LmI2NGVuY29kZShiJycuam9pbihhZXNfZW5jcnlwdF9ibG9jayhrZXksZGF0YVtpOmkrMTZdKSBmb3IgaSBpbiByYW5nZSgwLGxlbihkYXRhKSwxNikpKS5kZWNvZGUoKQoKIyBFZDI1NTE5IHB1cmUKX2I9MjU2OyBfcT0yKioyNTUtMTk7IF9sPTIqKjI1MisyNzc0MjMxNzc3NzM3MjM1MzUzNTg1MTkzNzc5MDg4MzY0ODQ5MwpfZD0tMTIxNjY1KnBvdygxMjE2NjYsX3EtMixfcSklX3E7IF9JPXBvdygyLChfcS0xKS8vNCxfcSkKX0J5PTQqcG93KDUsX3EtMixfcSklX3E7IF9CeD1wb3coKF9CeSpfQnktMSkqcG93KF9kKl9CeSpfQnkrMSxfcS0yLF9xKSVfcSwoX3ErMykvLzgsX3EpCmlmIChfQngqX0J4LSgoX0J5Kl9CeS0xKSpwb3coX2QqX0J5Kl9CeSsxLF9xLTIsX3EpKSklX3EhPTA6IF9CeD1fQngqX0klX3EKaWYgX0J4JjE6IF9CeD1fcS1fQngKX0I9W19CeCVfcSxfQnklX3FdCmRlZiBfZWRfYWRkKFAsUSk6CiAgICB4MSx5MT1QO3gyLHkyPVE7IHQ9X2QqeDEqeDIqeTEqeTIlX3EKICAgIHJldHVybiBbKHgxKnkyK3gyKnkxKSpwb3coMSt0LF9xLTIsX3EpJV9xLCh5MSp5Mit4MSp4MikqcG93KDEtdCxfcS0yLF9xKSVfcV0KZGVmIF9lZF9tdWwoUCxlKToKICAgIFE9WzAsMV0KICAgIHdoaWxlIGU+MDoKICAgICAgICBpZiBlJjE6IFE9X2VkX2FkZChRLFApCiAgICAgICAgUD1fZWRfYWRkKFAsUCk7IGU+Pj0xCiAgICByZXR1cm4gUQpkZWYgX2VkX2VuY29kZShQKToKICAgIHgseT1QOyBiaXRzPVsoeT4+aSkmMSBmb3IgaSBpbiByYW5nZSgyNTUpXStbeCYxXQogICAgcmV0dXJuIGJ5dGVzKHN1bShiaXRzW2kqOCtqXTw8aiBmb3IgaiBpbiByYW5nZSg4KSkgZm9yIGkgaW4gcmFuZ2UoMzIpKQpkZWYgX2VkX3NjYWxhcihzZWVkKToKICAgIGg9aGFzaGxpYi5zaGE1MTIoc2VlZCkuZGlnZXN0KCk7IGE9aW50LmZyb21fYnl0ZXMoaFs6MzJdLCdsaXR0bGUnKQogICAgYSY9ICgxPDwyNTQpLTg7IGF8PSgxPDwyNTQpOyByZXR1cm4gYSxoCmRlZiBlZF9wdWJsaWMoc2VlZCk6CiAgICBhLF89X2VkX3NjYWxhcihzZWVkKTsgcmV0dXJuIF9lZF9lbmNvZGUoX2VkX211bChfQixhKSkKZGVmIGVkX3NpZ24oc2VlZCxtc2cpOgogICAgYSxoPV9lZF9zY2FsYXIoc2VlZCk7IHBrPV9lZF9lbmNvZGUoX2VkX211bChfQixhKSkKICAgIHI9aW50LmZyb21fYnl0ZXMoaGFzaGxpYi5zaGE1MTIoaFszMjpdK21zZykuZGlnZXN0KCksJ2xpdHRsZScpJV9sCiAgICBSPV9lZF9lbmNvZGUoX2VkX211bChfQixyKSkKICAgIGs9aW50LmZyb21fYnl0ZXMoaGFzaGxpYi5zaGE1MTIoUitwayttc2cpLmRpZ2VzdCgpLCdsaXR0bGUnKSVfbAogICAgUz0ocitrKmEpJV9sCiAgICByZXR1cm4gUitTLnRvX2J5dGVzKDMyLCdsaXR0bGUnKQoKZGVmIHgyNTUxOShzY2FsYXIsdV9ieXRlcyk6CiAgICBwPTIqKjI1NS0xOTsgYTI0PTEyMTY2NQogICAgaz1ieXRlYXJyYXkoc2NhbGFyKTsga1swXSY9MjQ4OyBrWzMxXSY9MTI3OyBrWzMxXXw9NjQKICAgIG49aW50LmZyb21fYnl0ZXMoaywnbGl0dGxlJyk7IHU9aW50LmZyb21fYnl0ZXModV9ieXRlcywnbGl0dGxlJykmKCgxPDwyNTUpLTEpCiAgICB4MT11OyB4Mj0xOyB6Mj0wOyB4Mz11OyB6Mz0xOyBzd2FwPTAKICAgIGZvciB0IGluIHJhbmdlKDI1NCwtMSwtMSk6CiAgICAgICAgYml0PShuPj50KSYxOyBzd2FwXj1iaXQKICAgICAgICBpZiBzd2FwOiB4Mix4Mz14Myx4MjsgejIsejM9ejMsejIKICAgICAgICBzd2FwPWJpdAogICAgICAgIEE9KHgyK3oyKSVwOyBBQT1BKkElcDsgQj0oeDItejIpJXA7IEJCPUIqQiVwOyBFPShBQS1CQiklcAogICAgICAgIEM9KHgzK3ozKSVwOyBEPSh4My16MyklcDsgREE9RCpBJXA7IENCPUMqQiVwCiAgICAgICAgeDM9KERBK0NCKSoqMiVwOyB6Mz14MSooREEtQ0IpKioyJXA7IHgyPUFBKkJCJXA7IHoyPUUqKEFBK2EyNCpFKSVwCiAgICBpZiBzd2FwOiB4Mix4Mz14Myx4MjsgejIsejM9ejMsejIKICAgIHJldHVybiAoeDIqcG93KHoyLHAtMixwKSVwKS50b19ieXRlcygzMiwnbGl0dGxlJykKZGVmIHgyNTUxOV9wdWJsaWMoc2NhbGFyKTogcmV0dXJuIHgyNTUxOShzY2FsYXIsKDkpLnRvX2J5dGVzKDMyLCdsaXR0bGUnKSkKCmRlZiBoa2RmKGlrbSxpbmZvLG49MzIpOgogICAgcHJrPWhtYWMubmV3KGJ5dGVzKDMyKSxpa20saGFzaGxpYi5zaGEyNTYpLmRpZ2VzdCgpOyBvdXQ9YicnOyB0PWInJzsgaT0xCiAgICB3aGlsZSBsZW4ob3V0KTxuOgogICAgICAgIHQ9aG1hYy5uZXcocHJrLHQraW5mbytieXRlcyhbaV0pLGhhc2hsaWIuc2hhMjU2KS5kaWdlc3QoKTsgb3V0Kz10OyBpKz0xCiAgICByZXR1cm4gb3V0WzpuXQpkZWYgbm9uY2UoKToKICAgIGFscGhhPSIxMjM0NTY3ODkwQUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVphYmNkZWZnaGlqa2xtbm9wcXJzdHV2d3h5eiIKICAgIHJldHVybiAnJy5qb2luKHNlY3JldHMuY2hvaWNlKGFscGhhKSBmb3IgXyBpbiByYW5nZSgxNikpCgojIHByb3RvYnVmCmRlZiBwYl92YXJpbnQodik6CiAgICB2Jj0gKDE8PDY0KS0xOyBvdXQ9Ynl0ZWFycmF5KCkKICAgIHdoaWxlIFRydWU6CiAgICAgICAgYj12JjB4N2Y7IHY+Pj03CiAgICAgICAgaWYgdjogb3V0LmFwcGVuZChifDB4ODApCiAgICAgICAgZWxzZTogb3V0LmFwcGVuZChiKTsgYnJlYWsKICAgIHJldHVybiBieXRlcyhvdXQpCmNsYXNzIFBiOgogICAgZGVmIF9faW5pdF9fKHNlbGYpOiBzZWxmLmI9Ynl0ZWFycmF5KCkKICAgIGRlZiB2KHNlbGYsZix2YWwpOgogICAgICAgIHNlbGYuYis9cGJfdmFyaW50KGY8PDMpOyBzZWxmLmIrPXBiX3ZhcmludCh2YWwpOyByZXR1cm4gc2VsZgogICAgZGVmIHMoc2VsZixmLHZhbCk6CiAgICAgICAgaWYgdmFsIGlzIE5vbmUgb3IgdmFsPT0nJzogcmV0dXJuIHNlbGYKICAgICAgICBkPXZhbC5lbmNvZGUoKSBpZiBpc2luc3RhbmNlKHZhbCxzdHIpIGVsc2UgdmFsCiAgICAgICAgc2VsZi5iKz1wYl92YXJpbnQoKGY8PDMpfDIpOyBzZWxmLmIrPXBiX3ZhcmludChsZW4oZCkpOyBzZWxmLmIrPWQ7IHJldHVybiBzZWxmCiAgICBkZWYgZG9uZShzZWxmKTogcmV0dXJuIGJ5dGVzKHNlbGYuYikKZGVmIHBiX3JhdyhkYXRhKToKICAgIGZpZWxkcz17fTsgaT0wCiAgICBkZWYgcmVhZF92YXJpbnQoaSk6CiAgICAgICAgc2hpZnQ9MDsgcmVzdWx0PTAKICAgICAgICB3aGlsZSBUcnVlOgogICAgICAgICAgICBiPWRhdGFbaV07IGkrPTE7IHJlc3VsdHw9KGImMHg3Zik8PHNoaWZ0CiAgICAgICAgICAgIGlmIG5vdCBiJjB4ODA6IGJyZWFrCiAgICAgICAgICAgIHNoaWZ0Kz03CiAgICAgICAgcmV0dXJuIHJlc3VsdCxpCiAgICB3aGlsZSBpPGxlbihkYXRhKToKICAgICAgICB0YWcsaT1yZWFkX3ZhcmludChpKTsgZj10YWc+PjM7IHd0PXRhZyY3CiAgICAgICAgaWYgd3Q9PTA6IHZhbCxpPXJlYWRfdmFyaW50KGkpOyBmaWVsZHMuc2V0ZGVmYXVsdChmLFtdKS5hcHBlbmQoKHd0LHZhbCkpCiAgICAgICAgZWxpZiB3dD09MjoKICAgICAgICAgICAgbG4saT1yZWFkX3ZhcmludChpKTsgdmFsPWRhdGFbaTppK2xuXTsgaSs9bG47IGZpZWxkcy5zZXRkZWZhdWx0KGYsW10pLmFwcGVuZCgod3QsdmFsKSkKICAgICAgICBlbGlmIHd0PT0xOiB2YWw9ZGF0YVtpOmkrOF07IGkrPTg7IGZpZWxkcy5zZXRkZWZhdWx0KGYsW10pLmFwcGVuZCgod3QsdmFsKSkKICAgICAgICBlbGlmIHd0PT01OiB2YWw9ZGF0YVtpOmkrNF07IGkrPTQ7IGZpZWxkcy5zZXRkZWZhdWx0KGYsW10pLmFwcGVuZCgod3QsdmFsKSkKICAgICAgICBlbHNlOiBicmVhawogICAgcmV0dXJuIGZpZWxkcwpkZWYgZGVjb2RlX21zZyhkYXRhLHNjaGVtYSk6CiAgICBvdXQ9e30KICAgIGZvciBmLHZhbHMgaW4gcGJfcmF3KGRhdGEpLml0ZW1zKCk6CiAgICAgICAgc2NoPXNjaGVtYS5nZXQoZikKICAgICAgICBpZiBub3Qgc2NoOiBjb250aW51ZQogICAgICAgIG5hbWUsdHlwPXNjaFswXSxzY2hbMV07IHN1Yj1zY2hbMl0gaWYgbGVuKHNjaCk+MiBlbHNlIE5vbmUKICAgICAgICBkZWYgY29udih3dCx2YWwpOgogICAgICAgICAgICBpZiB0eXA9PSdzJzogcmV0dXJuIHZhbC5kZWNvZGUoJ3V0Zi04JywncmVwbGFjZScpIGlmIGlzaW5zdGFuY2UodmFsLGJ5dGVzKSBlbHNlIHN0cih2YWwpCiAgICAgICAgICAgIGlmIHR5cD09J2knOiByZXR1cm4gdmFsIGlmIGlzaW5zdGFuY2UodmFsLGludCkgZWxzZSBpbnQuZnJvbV9ieXRlcyh2YWwsJ2xpdHRsZScpCiAgICAgICAgICAgIGlmIHR5cD09J2InOiByZXR1cm4gYm9vbCh2YWwpCiAgICAgICAgICAgIGlmIHR5cD09J2QnOgogICAgICAgICAgICAgICAgaW1wb3J0IHN0cnVjdCBhcyBzdAogICAgICAgICAgICAgICAgaWYgd3Q9PTE6IHJldHVybiBzdC51bnBhY2soJzxkJyx2YWwpWzBdCiAgICAgICAgICAgICAgICBpZiB3dD09NTogcmV0dXJuIHN0LnVucGFjaygnPGYnLHZhbClbMF0KICAgICAgICAgICAgICAgIHJldHVybiBmbG9hdCh2YWwpCiAgICAgICAgICAgIGlmIHR5cCBpbiAoJ20nLCdybScpOiByZXR1cm4gZGVjb2RlX21zZyh2YWwsc3ViIG9yIHt9KQogICAgICAgICAgICBpZiB0eXA9PSdycyc6IHJldHVybiB2YWwuZGVjb2RlKCd1dGYtOCcsJ3JlcGxhY2UnKQogICAgICAgICAgICBpZiB0eXA9PSdtYXAnOgogICAgICAgICAgICAgICAgIyBtYXA8c3RyaW5nLHN0cmluZz4gZW50cnk6IDE9a2V5IDI9dmFsdWUKICAgICAgICAgICAgICAgIGU9cGJfcmF3KHZhbCk7IGs9ZS5nZXQoMSxbKDIsYicnKV0pWzBdWzFdLmRlY29kZSgndXRmLTgnLCdyZXBsYWNlJyk7IHY9ZS5nZXQoMixbKDIsYicnKV0pWzBdWzFdCiAgICAgICAgICAgICAgICByZXR1cm4gKGssIHYuZGVjb2RlKCd1dGYtOCcsJ3JlcGxhY2UnKSBpZiBpc2luc3RhbmNlKHYsYnl0ZXMpIGVsc2Ugc3RyKHYpKQogICAgICAgICAgICByZXR1cm4gdmFsCiAgICAgICAgaWYgdHlwPT0ncm0nOgogICAgICAgICAgICBvdXQuc2V0ZGVmYXVsdChuYW1lLFtdKS5hcHBlbmQoY29udigqdmFsc1swXSkgaWYgRmFsc2UgZWxzZSBkZWNvZGVfbXNnKHZhbHNbMF1bMV0sc3ViIG9yIHt9KSkgaWYgRmFsc2UgZWxzZSBOb25lCiAgICAgICAgICAgIG91dFtuYW1lXT1bZGVjb2RlX21zZyh2WzFdLHN1YiBvciB7fSkgZm9yIHYgaW4gdmFsc10KICAgICAgICBlbGlmIHR5cD09J3JzJzoKICAgICAgICAgICAgb3V0W25hbWVdPVt2WzFdLmRlY29kZSgndXRmLTgnLCdyZXBsYWNlJykgZm9yIHYgaW4gdmFsc10KICAgICAgICBlbGlmIHR5cD09J21hcCc6CiAgICAgICAgICAgIGQ9e30KICAgICAgICAgICAgZm9yIHd0LHZhbCBpbiB2YWxzOgogICAgICAgICAgICAgICAgayx2PWNvbnYod3QsdmFsKTsgZFtrXT12CiAgICAgICAgICAgIG91dFtuYW1lXT1kCiAgICAgICAgZWxzZToKICAgICAgICAgICAgb3V0W25hbWVdPWNvbnYoKnZhbHNbLTFdKQogICAgcmV0dXJuIG91dAoKIyBIVFRQMiBtaW5pbWFsClNUQVRJQz17JzphdXRob3JpdHknOjEsJzptZXRob2QnOjIsJzpwYXRoJzo0LCc6c2NoZW1lJzo2LCdhY2NlcHQtY2hhcnNldCc6MTUsJ2FjY2VwdC1lbmNvZGluZyc6MTYsJ2FjY2VwdC1sYW5ndWFnZSc6MTcsJ2FjY2VwdC1yYW5nZXMnOjE4LCdhY2NlcHQnOjE5LCdhY2Nlc3MtY29udHJvbC1hbGxvdy1vcmlnaW4nOjIwLCdhZ2UnOjIxLCdhbGxvdyc6MjIsJ2F1dGhvcml6YXRpb24nOjIzLCdjYWNoZS1jb250cm9sJzoyNCwnY29udGVudC1kaXNwb3NpdGlvbic6MjUsJ2NvbnRlbnQtZW5jb2RpbmcnOjI2LCdjb250ZW50LWxhbmd1YWdlJzoyNywnY29udGVudC1sZW5ndGgnOjI4LCdjb250ZW50LWxvY2F0aW9uJzoyOSwnY29udGVudC1yYW5nZSc6MzAsJ2NvbnRlbnQtdHlwZSc6MzEsJ2Nvb2tpZSc6MzIsJ2RhdGUnOjMzLCdldGFnJzozNCwnZXhwZWN0JzozNSwnZXhwaXJlcyc6MzYsJ2Zyb20nOjM3LCdob3N0JzozOCwnaWYtbWF0Y2gnOjM5LCdpZi1tb2RpZmllZC1zaW5jZSc6NDAsJ2lmLW5vbmUtbWF0Y2gnOjQxLCdpZi1yYW5nZSc6NDIsJ2lmLXVubW9kaWZpZWQtc2luY2UnOjQzLCdsYXN0LW1vZGlmaWVkJzo0NCwnbGluayc6NDUsJ2xvY2F0aW9uJzo0NiwnbWF4LWZvcndhcmRzJzo0NywncHJveHktYXV0aGVudGljYXRlJzo0OCwncHJveHktYXV0aG9yaXphdGlvbic6NDksJ3JhbmdlJzo1MCwncmVmZXJlcic6NTEsJ3JlZnJlc2gnOjUyLCdyZXRyeS1hZnRlcic6NTMsJ3NlcnZlcic6NTQsJ3NldC1jb29raWUnOjU1LCdzdHJpY3QtdHJhbnNwb3J0LXNlY3VyaXR5Jzo1NiwndHJhbnNmZXItZW5jb2RpbmcnOjU3LCd1c2VyLWFnZW50Jzo1OCwndmFyeSc6NTksJ3ZpYSc6NjAsJ3d3dy1hdXRoZW50aWNhdGUnOjYxfQpkZWYgaHBhY2tfaW50KHZhbCxwcmVmaXgsZmlyc3QpOgogICAgbWF4dj0oMTw8cHJlZml4KS0xCiAgICBpZiB2YWw8bWF4djogcmV0dXJuIGJ5dGVzKFtmaXJzdHx2YWxdKQogICAgb3V0PWJ5dGVhcnJheShbZmlyc3R8bWF4dl0pOyB2YWwtPW1heHYKICAgIHdoaWxlIHZhbD49MTI4OgogICAgICAgIG91dC5hcHBlbmQoKHZhbCYweDdmKXwweDgwKTsgdmFsPj49NwogICAgb3V0LmFwcGVuZCh2YWwpOyByZXR1cm4gYnl0ZXMob3V0KQpkZWYgaHBhY2tfc3RyKHMpOgogICAgZD1zLmVuY29kZSgpOyByZXR1cm4gaHBhY2tfaW50KGxlbihkKSw3LDApK2QKZGVmIGVuY29kZV9oZWFkZXJzKGhlYWRlcnMpOgogICAgb3V0PWJ5dGVhcnJheSgpCiAgICBmb3IgbmFtZSx2YWwgaW4gaGVhZGVyczoKICAgICAgICBpZHg9U1RBVElDLmdldChuYW1lLDApCiAgICAgICAgaWYgaWR4OgogICAgICAgICAgICBvdXQrPWhwYWNrX2ludChpZHgsNCwweDAwKQogICAgICAgIGVsc2U6CiAgICAgICAgICAgIG91dCs9aHBhY2tfaW50KDAsNCwweDAwKTsgb3V0Kz1ocGFja19zdHIobmFtZSkKICAgICAgICBvdXQrPWhwYWNrX3N0cih2YWwpCiAgICByZXR1cm4gYnl0ZXMob3V0KQpkZWYgaDJfZnJhbWUodHlwLGZsYWdzLHNpZCxwYXlsb2FkKToKICAgIHJldHVybiBsZW4ocGF5bG9hZCkudG9fYnl0ZXMoMywnYmlnJykrYnl0ZXMoW3R5cCxmbGFnc10pK3NpZC50b19ieXRlcyg0LCdiaWcnKStwYXlsb2FkCmNsYXNzIEgyOgogICAgZGVmIF9faW5pdF9fKHNlbGYsaG9zdCxwb3J0PTQ0Myx0aW1lb3V0PTE1KToKICAgICAgICBjdHg9c3NsLmNyZWF0ZV9kZWZhdWx0X2NvbnRleHQoKTsgY3R4LnNldF9hbHBuX3Byb3RvY29scyhbJ2gyJ10pCiAgICAgICAgcHJveHk9X29zLmVudmlyb24uZ2V0KCdodHRwc19wcm94eScpIG9yIF9vcy5lbnZpcm9uLmdldCgnSFRUUFNfUFJPWFknKSBvciAnJwogICAgICAgIGlmIHByb3h5OgogICAgICAgICAgICBwdT11cmxsaWIucGFyc2UudXJscGFyc2UocHJveHkpCiAgICAgICAgICAgIHJhdz1zb2NrZXQuY3JlYXRlX2Nvbm5lY3Rpb24oKHB1Lmhvc3RuYW1lLHB1LnBvcnQgb3IgMzEyOCksdGltZW91dD10aW1lb3V0KQogICAgICAgICAgICBhdXRoPScnCiAgICAgICAgICAgIGlmIHB1LnVzZXJuYW1lOgogICAgICAgICAgICAgICAgYXV0aD0nUHJveHktQXV0aG9yaXphdGlvbjogQmFzaWMgJytfYjY0LmI2NGVuY29kZShmInt1cmxsaWIucGFyc2UudW5xdW90ZShwdS51c2VybmFtZSl9Ont1cmxsaWIucGFyc2UudW5xdW90ZShwdS5wYXNzd29yZCBvciAnJyl9Ii5lbmNvZGUoKSkuZGVjb2RlKCkrJ1xyXG4nCiAgICAgICAgICAgIHJhdy5zZW5kYWxsKGYiQ09OTkVDVCB7aG9zdH06e3BvcnR9IEhUVFAvMS4xXHJcbkhvc3Q6IHtob3N0fTp7cG9ydH1cclxue2F1dGh9UHJveHktQ29ubmVjdGlvbjogS2VlcC1BbGl2ZVxyXG5cclxuIi5lbmNvZGUoKSkKICAgICAgICAgICAgcmVzcD1iJycKICAgICAgICAgICAgd2hpbGUgYidcclxuXHJcbicgbm90IGluIHJlc3A6CiAgICAgICAgICAgICAgICBjaHVuaz1yYXcucmVjdig0MDk2KQogICAgICAgICAgICAgICAgaWYgbm90IGNodW5rOiByYWlzZSBJT0Vycm9yKCdwcm94eSBjbG9zZWQnKQogICAgICAgICAgICAgICAgcmVzcCs9Y2h1bmsKICAgICAgICAgICAgaWYgYicgMjAwICcgbm90IGluIHJlc3Auc3BsaXQoYidcclxuJylbMF06IHJhaXNlIElPRXJyb3IoJ3Byb3h5ICcrcmVzcFs6MTAwXS5kZWNvZGUoJ3V0Zi04JywncmVwbGFjZScpKQogICAgICAgIGVsc2U6CiAgICAgICAgICAgIHJhdz1zb2NrZXQuY3JlYXRlX2Nvbm5lY3Rpb24oKGhvc3QscG9ydCksdGltZW91dD10aW1lb3V0KQogICAgICAgIHNlbGYuc29jaz1jdHgud3JhcF9zb2NrZXQocmF3LHNlcnZlcl9ob3N0bmFtZT1ob3N0KQogICAgICAgIHRyeToKICAgICAgICAgICAgX2FscG49c2VsZi5zb2NrLnNlbGVjdGVkX2FscG5fcHJvdG9jb2woKQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIF9hbHBuPU5vbmUKICAgICAgICBpZiBfYWxwbiBhbmQgX2FscG4hPSdoMic6CiAgICAgICAgICAgIHRyeTogc2VsZi5zb2NrLmNsb3NlKCkKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjogcGFzcwogICAgICAgICAgICByYWlzZSBJT0Vycm9yKCdBTFBOIOS4jeaYryBoMu+8iOacjeWKoeerr+WbnuiQvSBodHRwLzEuMe+8ie+8miVzJyAlIF9hbHBuKQogICAgICAgIHNlbGYuc29jay5zZXR0aW1lb3V0KHRpbWVvdXQpOyBzZWxmLmJ1Zj1iJycKICAgICAgICBzZWxmLnNvY2suc2VuZGFsbChiJ1BSSSAqIEhUVFAvMi4wXHJcblxyXG5TTVxyXG5cclxuJykKICAgICAgICBzZXR0aW5ncz1iJycuam9pbihzdHJ1Y3QucGFjaygnPkhJJyxrLHYpIGZvciBrLHYgaW4gWygxLDQwOTYpLCgyLDApLCgzLDApLCg0LDE2Nzc3MjE2KSwoNSwxNjM4NCksKDYsMTYzODQpXSkKICAgICAgICAjIGphdmEgc2VuZHMgd2VpcmQgc2V0dGluZ3M7IHVzZSBzdGFuZGFyZAogICAgICAgIHNlbGYuc29jay5zZW5kYWxsKGgyX2ZyYW1lKDQsMCwwLHNldHRpbmdzKSkKICAgIGRlZiByZWFkbihzZWxmLG4pOgogICAgICAgIHdoaWxlIGxlbihzZWxmLmJ1Zik8bjoKICAgICAgICAgICAgY2h1bms9c2VsZi5zb2NrLnJlY3YoNjU1MzYpCiAgICAgICAgICAgIGlmIG5vdCBjaHVuazogcmFpc2UgSU9FcnJvcignY2xvc2VkJykKICAgICAgICAgICAgc2VsZi5idWYrPWNodW5rCiAgICAgICAgb3V0LHNlbGYuYnVmPXNlbGYuYnVmWzpuXSxzZWxmLmJ1ZltuOl07IHJldHVybiBvdXQKICAgIGRlZiByZWFkX2ZyYW1lKHNlbGYpOgogICAgICAgIGg9c2VsZi5yZWFkbig5KTsgbG49aW50LmZyb21fYnl0ZXMoaFs6M10sJ2JpZycpOyB0eXA9aFszXTsgZmxhZ3M9aFs0XTsgc2lkPWludC5mcm9tX2J5dGVzKGhbNTpdLCdiaWcnKSYweDdmZmZmZmZmCiAgICAgICAgcGF5bG9hZD1zZWxmLnJlYWRuKGxuKSBpZiBsbiBlbHNlIGInJwogICAgICAgIHJldHVybiB0eXAsZmxhZ3Msc2lkLHBheWxvYWQKICAgIGRlZiBwb3N0KHNlbGYscGF0aCxob3N0LGhlYWRlcnMsYm9keSk6CiAgICAgICAgaGRycz1bKCc6bWV0aG9kJywnUE9TVCcpLCgnOnNjaGVtZScsJ2h0dHBzJyksKCc6YXV0aG9yaXR5Jyxob3N0KSwoJzpwYXRoJyxwYXRoKV0raGVhZGVycwogICAgICAgIHNlbGYuc29jay5zZW5kYWxsKGgyX2ZyYW1lKDEsMHg0LDEsZW5jb2RlX2hlYWRlcnMoaGRycykpKQogICAgICAgIGk9MAogICAgICAgIHdoaWxlIGk8bGVuKGJvZHkpOgogICAgICAgICAgICBjaHVuaz1ib2R5W2k6aSsxNjM4NF07IGkrPWxlbihjaHVuaykKICAgICAgICAgICAgc2VsZi5zb2NrLnNlbmRhbGwoaDJfZnJhbWUoMCwxIGlmIGk+PWxlbihib2R5KSBlbHNlIDAsMSxjaHVuaykpCiAgICAgICAgaWYgbm90IGJvZHk6IHNlbGYuc29jay5zZW5kYWxsKGgyX2ZyYW1lKDAsMSwxLGInJykpCiAgICAgICAgc2VsZi5zb2NrLnNlbmRhbGwoaDJfZnJhbWUoOCwwLDAsc3RydWN0LnBhY2soJz5JJyw4Mzg4NjA4KSkpCiAgICAgICAgc2VsZi5zb2NrLnNlbmRhbGwoaDJfZnJhbWUoOCwwLDEsc3RydWN0LnBhY2soJz5JJyw4Mzg4NjA4KSkpCiAgICAgICAgZGF0YT1ieXRlYXJyYXkoKTsgZG9uZT1GYWxzZTsgbGVuZ3RoPTAKICAgICAgICB3aGlsZSBub3QgZG9uZToKICAgICAgICAgICAgdHJ5OiB0eXAsZmxhZ3Msc2lkLHBheWxvYWQ9c2VsZi5yZWFkX2ZyYW1lKCkKICAgICAgICAgICAgZXhjZXB0IHNvY2tldC50aW1lb3V0OiBicmVhawogICAgICAgICAgICBpZiBzaWQgbm90IGluICgwLDEpOiBjb250aW51ZQogICAgICAgICAgICBpZiB0eXA9PTA6CiAgICAgICAgICAgICAgICBkYXRhKz1wYXlsb2FkOyBsZW5ndGgrPWxlbihwYXlsb2FkKQogICAgICAgICAgICAgICAgaWYgbGVuZ3RoPj0zMjc2ODoKICAgICAgICAgICAgICAgICAgICBzZWxmLnNvY2suc2VuZGFsbChoMl9mcmFtZSg4LDAsMSxzdHJ1Y3QucGFjaygnPkknLGxlbmd0aCkpKTsgbGVuZ3RoPTAKICAgICAgICAgICAgICAgIGlmIGZsYWdzJjE6IGRvbmU9VHJ1ZQogICAgICAgICAgICBlbGlmIHR5cD09MToKICAgICAgICAgICAgICAgIGlmIGZsYWdzJjE6IGRvbmU9VHJ1ZQogICAgICAgICAgICBlbGlmIHR5cD09MzoKICAgICAgICAgICAgICAgIHJhaXNlIElPRXJyb3IoJ1JTVF9TVFJFQU0gJytwYXlsb2FkLmhleCgpKQogICAgICAgICAgICBlbGlmIHR5cD09NCBhbmQgbm90IGZsYWdzJjE6CiAgICAgICAgICAgICAgICBzZWxmLnNvY2suc2VuZGFsbChoMl9mcmFtZSg0LDEsMCxiJycpKQogICAgICAgICAgICBlbGlmIHR5cD09NzoKICAgICAgICAgICAgICAgIGJyZWFrCiAgICAgICAgICAgIGVsaWYgdHlwPT02IGFuZCBub3QgZmxhZ3MmMToKICAgICAgICAgICAgICAgIHNlbGYuc29jay5zZW5kYWxsKGgyX2ZyYW1lKDYsMSwwLHBheWxvYWQpKQogICAgICAgIHJldHVybiBieXRlcyhkYXRhKQogICAgZGVmIGNsb3NlKHNlbGYpOgogICAgICAgIHRyeTogc2VsZi5zb2NrLmNsb3NlKCkKICAgICAgICBleGNlcHQ6IHBhc3MKCmNsYXNzIENsaWVudDoKICAgIGRlZiBfX2luaXRfXyhzZWxmKToKICAgICAgICBzZWxmLmRvbWFpbj0nJzsgc2VsZi5zZWFyY2hfZG9tYWluPScnOyBzZWxmLndhdGNoX2RvbWFpbj0nJwogICAgICAgIHNlbGYuZXBvY2g9MDsgc2VsZi5zZXNzaW9uX2tleT1Ob25lOyBzZWxmLnNlc3Npb25fZXhwaXJlPTAKICAgICAgICB1aWQ9c3RyKF9faW1wb3J0X18oJ3V1aWQnKS51dWlkNCgpKQogICAgICAgIHNlbGYuZGV2aWNlX2lkPWhhc2hsaWIuc2hhMjU2KGYianV6aS1kZXZpY2UtdjF8e3VpZH0iLmVuY29kZSgpKS5oZXhkaWdlc3QoKQogICAgICAgIHNlbGYuc2VlZD1vcy51cmFuZG9tKDMyKTsgc2VsZi5yZWFkeT1GYWxzZQogICAgICAgIHNlbGYuX2xvY2s9dGhyZWFkaW5nLlJMb2NrKCkKICAgIGRlZiBlbnN1cmVfZG9tYWluKHNlbGYpOgogICAgICAgIGlmIHNlbGYuZG9tYWluOiByZXR1cm4gc2VsZi5kb21haW4KICAgICAgICBmb3IgdSBpbiBCT09UOgogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICB0eHQ9dXJsbGliLnJlcXVlc3QudXJsb3Blbih1LHRpbWVvdXQ9NSkucmVhZCgpLmRlY29kZSgpCiAgICAgICAgICAgICAgICBjZmc9anNvbi5sb2Fkcyh0eHQpCiAgICAgICAgICAgICAgICBpZiBjZmcuZ2V0KCdkb21haW4nKToKICAgICAgICAgICAgICAgICAgICBzZWxmLmRvbWFpbj1jZmdbJ2RvbWFpbiddLnJzdHJpcCgnLycpOyBzZWxmLnNlYXJjaF9kb21haW49KGNmZy5nZXQoJ3NlYXJjaF9kb21haW4nKSBvciBzZWxmLmRvbWFpbikucnN0cmlwKCcvJyk7IHNlbGYud2F0Y2hfZG9tYWluPShjZmcuZ2V0KCd3YXRjaF9kb21haW4nKSBvciBzZWxmLmRvbWFpbikucnN0cmlwKCcvJykKICAgICAgICAgICAgICAgICAgICByZXR1cm4gc2VsZi5kb21haW4KICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjogcGFzcwogICAgICAgIHJhaXNlIElPRXJyb3IoJ2Jvb3RzdHJhcCBmYWlsJykKICAgIGRlZiBhcHBfYXV0aChzZWxmKToKICAgICAgICB0cz1pbnQodGltZS50aW1lKCkqMTAwMCkKICAgICAgICBwbGFpbj1mInBrZz17dXJsbGliLnBhcnNlLnF1b3RlX3BsdXMoUEtHKX0mdmVyPXt1cmxsaWIucGFyc2UucXVvdGVfcGx1cyhWRVIpfSZ0cz17dHN9IgogICAgICAgIHJldHVybiBbKCd4LXBrZycsUEtHKSwoJ3gtdmVyJyxWRVIpLCgneC1hcHAtYXV0aCcsYWVzX2VjYl9iNjQoU0FGRSxwbGFpbikpXQogICAgZGVmIGRldmljZV9zaWduKHNlbGYscGF0aCxleHRyYSk6CiAgICAgICAgaWYgbm90IHNlbGYuc2Vzc2lvbl9rZXk6IHNlbGYuaGFuZHNoYWtlKCkKICAgICAgICB0cz1pbnQodGltZS50aW1lKCkqMTAwMCk7IG5jPW5vbmNlKCkKICAgICAgICBtc2c9ZiJ7c2VsZi5kZXZpY2VfaWR9XG57c2VsZi5lcG9jaH1cbntwYXRofVxue3RzfVxue25jfVxue2V4dHJhIG9yICcnfSIKICAgICAgICBzaWduPWhtYWMubmV3KHNlbGYuc2Vzc2lvbl9rZXksbXNnLmVuY29kZSgpLGhhc2hsaWIuc2hhMjU2KS5oZXhkaWdlc3QoKQogICAgICAgIHJldHVybiBbKCd4LWRldmljZS1pZCcsc2VsZi5kZXZpY2VfaWQpLCgneC1kZXZpY2UtZXBvY2gnLHN0cihzZWxmLmVwb2NoKSksKCd4LXNpZ24tdHMnLHN0cih0cykpLCgneC1zaWduLW5vbmNlJyxuYyksKCd4LXNpZ24nLHNpZ24pXQogICAgZGVmIGdycGMoc2VsZixwYXRoLGJvZHksc2lnbmVkPUZhbHNlLGV4dHJhPScnKToKICAgICAgICBzZWxmLmVuc3VyZV9kb21haW4oKQogICAgICAgIGJhc2U9c2VsZi5zZWFyY2hfZG9tYWluIGlmIHBhdGguc3RhcnRzd2l0aCgnL2FwaS52MS5TZWFyY2hTZXJ2aWNlLycpIGFuZCBzZWxmLnNlYXJjaF9kb21haW4gZWxzZSBzZWxmLmRvbWFpbgogICAgICAgIGhvc3Q9dXJsbGliLnBhcnNlLnVybHBhcnNlKGJhc2UpLmhvc3RuYW1lOyBwb3J0PXVybGxpYi5wYXJzZS51cmxwYXJzZShiYXNlKS5wb3J0IG9yIDQ0MwogICAgICAgIGhlYWRlcnM9WygndGUnLCd0cmFpbGVycycpLCgnY29udGVudC10eXBlJywnYXBwbGljYXRpb24vZ3JwYycpLCgndXNlci1hZ2VudCcsJ2dycGMtZGFydC81LjIuMCAoZGFydC8zLjExLjUpJyksKCdncnBjLXRpbWVvdXQnLCc4MDAwbScpLCgnZ3JwYy1hY2NlcHQtZW5jb2RpbmcnLCdpZGVudGl0eSxnemlwJyksKCdhY2NlcHQtZW5jb2RpbmcnLCdpZGVudGl0eScpXQogICAgICAgIGhlYWRlcnMrPXNlbGYuYXBwX2F1dGgoKQogICAgICAgIGlmIHNpZ25lZDogaGVhZGVycys9c2VsZi5kZXZpY2Vfc2lnbihwYXRoLGV4dHJhKQogICAgICAgIGZyYW1lZD1iJ1x4MDAnK2xlbihib2R5KS50b19ieXRlcyg0LCdiaWcnKStib2R5CiAgICAgICAgbGFzdD1Ob25lCiAgICAgICAgZm9yIF8gaW4gcmFuZ2UoMik6CiAgICAgICAgICAgIGgyPU5vbmUKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgaDI9SDIoaG9zdCxwb3J0LDEwKQogICAgICAgICAgICAgICAgcmVzcD1oMi5wb3N0KHBhdGgsaG9zdCxoZWFkZXJzLGZyYW1lZCk7IGgyLmNsb3NlKCkKICAgICAgICAgICAgICAgIGlmIHJlc3A6IHJldHVybiBzZWxmLnVuZnJhbWUocmVzcCkKICAgICAgICAgICAgICAgIHJhaXNlIElPRXJyb3IoJ2VtcHR5IHJlc3AnKQogICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uIGFzIGU6CiAgICAgICAgICAgICAgICBsYXN0PWUKICAgICAgICAgICAgICAgIGlmIGgyOiBoMi5jbG9zZSgpCiAgICAgICAgcmFpc2UgbGFzdAogICAgZGVmIHVuZnJhbWUoc2VsZixkYXRhKToKICAgICAgICBvdXQ9Ynl0ZWFycmF5KCk7IGk9MAogICAgICAgIHdoaWxlIGkrNTw9bGVuKGRhdGEpOgogICAgICAgICAgICBmbGFnPWRhdGFbaV07IGxuPWludC5mcm9tX2J5dGVzKGRhdGFbaSsxOmkrNV0sJ2JpZycpOyBpKz01CiAgICAgICAgICAgIGNodW5rPWRhdGFbaTppK2xuXTsgaSs9bG4KICAgICAgICAgICAgaWYgZmxhZyYxOiBjaHVuaz1nemlwLmRlY29tcHJlc3MoY2h1bmspCiAgICAgICAgICAgIG91dCs9Y2h1bmsKICAgICAgICByZXR1cm4gYnl0ZXMob3V0KQogICAgZGVmIGFwaShzZWxmLHBhdGgscGIsc2NoZW1hLHNpZ25lZD1GYWxzZSxleHRyYT0nJyk6CiAgICAgICAgcmVzcD1kZWNvZGVfbXNnKHNlbGYuZ3JwYyhwYXRoLHBiLmRvbmUoKSxzaWduZWQsZXh0cmEpLHNjaGVtYSkKICAgICAgICBpZiByZXNwLmdldCgnY29kZScsMCkgbm90IGluICgwLDIwMCk6IHJhaXNlIElPRXJyb3IoZiJ7cGF0aH0gY29kZT17cmVzcC5nZXQoJ2NvZGUnKX0gbXNnPXtyZXNwLmdldCgnbXNnJyl9IikKICAgICAgICByZXR1cm4gcmVzcAogICAgZGVmIGVucm9sbChzZWxmKToKICAgICAgICB0cz1pbnQodGltZS50aW1lKCkqMTAwMCk7IHB1Yj1lZF9wdWJsaWMoc2VsZi5zZWVkKS5oZXgoKQogICAgICAgIG1zZz1mImp1emktZW5yb2xsLXYxXG57c2VsZi5kZXZpY2VfaWR9XG57cHVifVxue3RzfSIKICAgICAgICBzaWc9YmFzZTY0LmI2NGVuY29kZShlZF9zaWduKHNlbGYuc2VlZCxtc2cuZW5jb2RlKCkpKS5kZWNvZGUoKQogICAgICAgIHBiPVBiKCkucygxLHNlbGYuZGV2aWNlX2lkKS5zKDIscHViKS5zKDMsZiJhbmRyb2lkL3tWRVJ9Iikucyg0LFZFUikudig1LHRzKS5zKDYsbm9uY2UoKSkucyg3LHNpZykKICAgICAgICBzY2hlbWE9ezE6KCdjb2RlJywnaScpLDI6KCdtc2cnLCdzJyksMzooJ2RldmljZUVwb2NoJywnaScpLDQ6KCdzZXNzaW9uVHRsU2VjJywnaScpfQogICAgICAgIHJlc3A9ZGVjb2RlX21zZyhzZWxmLmdycGMoJy9hcGkudjEuQXBwQ29uZmlnU2VydmljZS9EZXZpY2VFbnJvbGwnLHBiLmRvbmUoKSksc2NoZW1hKQogICAgICAgIGlmIHJlc3AuZ2V0KCdjb2RlJywwKSBub3QgaW4gKDAsMjAwKTogcmFpc2UgSU9FcnJvcihmImVucm9sbCB7cmVzcH0iKQogICAgICAgIHNlbGYuZXBvY2g9cmVzcC5nZXQoJ2RldmljZUVwb2NoJywwKTsgcmV0dXJuIHNlbGYuZXBvY2gKICAgIGRlZiBzZXNzaW9uX2hhbmRzaGFrZShzZWxmKToKICAgICAgICBwcml2PW9zLnVyYW5kb20oMzIpOyBwdWI9eDI1NTE5X3B1YmxpYyhwcml2KS5oZXgoKTsgdHM9aW50KHRpbWUudGltZSgpKjEwMDApOyBuYz1ub25jZSgpCiAgICAgICAgbXNnPWYianV6aS1zZXNzaW9uLXYxXG57c2VsZi5kZXZpY2VfaWR9XG57c2VsZi5lcG9jaH1cbntwdWJ9XG57bmN9XG57dHN9IgogICAgICAgIHNpZz1iYXNlNjQuYjY0ZW5jb2RlKGVkX3NpZ24oc2VsZi5zZWVkLG1zZy5lbmNvZGUoKSkpLmRlY29kZSgpCiAgICAgICAgcGI9UGIoKS5zKDEsc2VsZi5kZXZpY2VfaWQpLnYoMixzZWxmLmVwb2NoKS5zKDMscHViKS5zKDQsbmMpLnYoNSx0cykucyg2LHNpZykKICAgICAgICBzY2hlbWE9ezE6KCdjb2RlJywnaScpLDI6KCdtc2cnLCdzJyksMzooJ3NydlNlc3Npb25QdWJLZXknLCdzJyksNDooJ3R0bFNlYycsJ2knKX0KICAgICAgICByZXNwPWRlY29kZV9tc2coc2VsZi5ncnBjKCcvYXBpLnYxLkFwcENvbmZpZ1NlcnZpY2UvU2Vzc2lvbkhhbmRzaGFrZScscGIuZG9uZSgpKSxzY2hlbWEpCiAgICAgICAgaWYgcmVzcC5nZXQoJ2NvZGUnLDApIG5vdCBpbiAoMCwyMDApOiByYWlzZSBJT0Vycm9yKGYic2Vzc2lvbiB7cmVzcH0iKQogICAgICAgIHNydj1ieXRlcy5mcm9taGV4KHJlc3BbJ3NydlNlc3Npb25QdWJLZXknXSkKICAgICAgICBzaGFyZWQ9eDI1NTE5KHByaXYsc3J2KQogICAgICAgIHNlbGYuc2Vzc2lvbl9rZXk9aGtkZihzaGFyZWQsYidqdXppLXNlc3Npb24tdjEnLDMyKQogICAgICAgIHR0bD1yZXNwLmdldCgndHRsU2VjJykgb3IgMTgwMAogICAgICAgIHNlbGYuc2Vzc2lvbl9leHBpcmU9aW50KHRpbWUudGltZSgpKjEwMDApK3R0bCoxMDAwCiAgICAgICAgcmV0dXJuIFRydWUKICAgIGRlZiBoYW5kc2hha2Uoc2VsZik6CiAgICAgICAgc2VsZi5lbnN1cmVfZG9tYWluKCkKICAgICAgICBpZiBub3Qgc2VsZi5lcG9jaDogc2VsZi5lbnJvbGwoKQogICAgICAgIHJldHVybiBzZWxmLnNlc3Npb25faGFuZHNoYWtlKCkKICAgIGRlZiBlbnN1cmVfcmVhZHkoc2VsZik6CiAgICAgICAgIiIi4piFIOS4ieS4quS/ruato++8mgogICAgICAgICAg4pGgIOS8muivnSBUVEwg6L+H5pyf6KaB6YeN5o+h5omLIOKAlOKAlCDljp/mnaUgc2Vzc2lvbl9leHBpcmUg5a2Y5LqG5Y205LuO5LiN55So77yMMzAg5YiG6ZKf5ZCO562+5ZCN5YWo5bqfCiAgICAgICAgICDikaEg5Yqg6ZSBIOKAlOKAlCDlvbHop4bku5PkvJrlubblj5HosIMgaG9tZUNvbnRlbnQvY2F0ZWdvcnlDb250ZW50L+aQnOe0ou+8jOWOn+adpeS8mumHjeWkjSBlbnJvbGwKICAgICAgICAgIOKRoiDku7vkvZXkuIDmraXlpLHotKXpg73mioogcmVhZHkg5aSN5L2N77yM5LiL5qyh6LCD55So6IO96YeN6K+VIiIiCiAgICAgICAgd2l0aCBzZWxmLl9sb2NrOgogICAgICAgICAgICBpZiBzZWxmLnJlYWR5OgogICAgICAgICAgICAgICAgZXhwID0gc2VsZi5zZXNzaW9uX2V4cGlyZSBvciAwCiAgICAgICAgICAgICAgICBpZiBleHAgYW5kIGludCh0aW1lLnRpbWUoKSoxMDAwKSA8IGV4cCAtIDYwMDAwOgogICAgICAgICAgICAgICAgICAgIHJldHVybiBUcnVlCiAgICAgICAgICAgICAgICBzZWxmLnJlYWR5ID0gRmFsc2UKICAgICAgICAgICAgc2VsZi5oYW5kc2hha2UoKQogICAgICAgICAgICBzZWxmLnJlYWR5ID0gVHJ1ZQogICAgICAgICAgICByZXR1cm4gVHJ1ZQoKICAgIGRlZiBjbG9zZShzZWxmKToKICAgICAgICB0cnk6CiAgICAgICAgICAgIHNlbGYucmVhZHkgPSBGYWxzZQogICAgICAgICAgICBzZWxmLnNlc3Npb25fa2V5ID0gTm9uZQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHBhc3MKCgojIC0tLS0tLS0tLS0tLS0tLS0gVFZCb3ggc3BpZGVyIC0tLS0tLS0tLS0tLS0tLS0KdHJ5OgogICAgZnJvbSBiYXNlLnNwaWRlciBpbXBvcnQgU3BpZGVyIGFzIF9CYXNlU3BpZGVyCmV4Y2VwdCBFeGNlcHRpb246CiAgICBjbGFzcyBfQmFzZVNwaWRlcihvYmplY3QpOgogICAgICAgIHBhc3MKCkxJTkVfU0NPUkUgPSB7IjRL54us5a62LTQiOjEwMCwiNEvni6zlrrYtMiI6OTUsIjRL54us5a62LTUiOjkwLCLni6zlrrYtMSI6ODAsIueLrOWuti04Ijo3MCwi54us5a62LTExIjo3MCwiTUciOjcwLCLni6zlrrYtNyI6NTAsIueLrOWuti05Ijo1MCwi54us5a62LTEyIjo1MCwiUVEiOjUwLCLlpIfnlKgiOjB9ClNDSF9JVEVNPXsxOigndm9kSWQnLCdpJyksMjooJ3ZvZE5hbWUnLCdzJyksMzooJ3ZvZFBpYycsJ3MnKSw0Oigndm9kUmVtYXJrcycsJ3MnKSw1Oigndm9kU2NvcmUnLCdkJyksNjooJ3ZvZFllYXInLCdzJyksNzooJ3ZvZEFyZWEnLCdzJyksODooJ3ZvZENsYXNzJywncycpLDk6KCd2b2RMZXZlbCcsJ2knKSwxMDooJ3R5cGVJZCcsJ2knKSwxMTooJ3ZvZEJsdXJiJywncycpLDEzOigndm9kQWN0b3InLCdzJyl9ClNDSF9IT01FX1ZJREVPPXsxOigndm9kSWQnLCdpJyksMjooJ3ZvZE5hbWUnLCdzJyksMzooJ3ZvZFBpYycsJ3MnKSw0Oigndm9kUmVtYXJrcycsJ3MnKSw1Oigndm9kU2NvcmUnLCdkJyksNjooJ3ZvZFllYXInLCdzJyksNzooJ3ZvZEFyZWEnLCdzJyksMTA6KCd0eXBlSWQnLCdpJyksMTE6KCd0eXBlTmFtZScsJ3MnKX0KU0NIX1RBQj17MTooJ3RhYklkJywnaScpLDI6KCd0YWJOYW1lJywncycpLDM6KCd0YWJUeXBlJywncycpLDQ6KCdtb2RlJywnaScpLAogICAgICAgICA1OignYmFubmVycycsJ3JtJyx7MjooJ25hbWUnLCdzJyksMzooJ2ltYWdlJywncycpLDY6KCd0YXJnZXRJZCcsJ2knKSw3OigndGl0bGUnLCdzJyl9KSwKICAgICAgICAgNjooJ2Jsb2NrcycsJ3JtJyx7MTooJ2Jsb2NrSWQnLCdpJyksMzooJ25hbWUnLCdzJyksNDooJ3ZpZGVvcycsJ3JtJyxTQ0hfSE9NRV9WSURFTyl9KSwKICAgICAgICAgNzooJ3R5cGVJZCcsJ2knKX0KU0NIX0hPTUU9ezE6KCdjb2RlJywnaScpLDI6KCdtc2cnLCdzJyksMzooJ2RhdGEnLCdybScsU0NIX1RBQiksNDooJ3JldmlzaW9uJywnaScpLDU6KCdub3RNb2RpZmllZCcsJ2InKX0KU0NIX0xJU1Q9ezE6KCdjb2RlJywnaScpLDI6KCdtc2cnLCdzJyksMzooJ2RhdGEnLCdybScsU0NIX0hPTUVfVklERU8pLDQ6KCd0b3RhbCcsJ2knKSw1OignaGFzTW9yZScsJ2InKSw2OigncmVkaXJlY3QnLCdiJyl9ClNDSF9TRUFSQ0g9ezE6KCdjb2RlJywnaScpLDI6KCdtc2cnLCdzJyksMzooJ2RhdGEnLCdybScsU0NIX0lURU0pLDQ6KCd0b3RhbCcsJ2knKSw1OignaGFzTmV4dCcsJ2InKX0KU0NIX0VQPXsxOignZXBpc29kZScsJ2knKSwyOigndGl0bGUnLCdzJyksMzooJ3BhdGgnLCdzJyl9ClNDSF9TUkM9ezE6KCdzb3VyY2UnLCdzJyksMjooJ3NvdXJjZUNuJywncycpLDM6KCdlcGlzb2RlcycsJ3JtJyxTQ0hfRVApLDQ6KCdlcGlzb2RlQ291bnQnLCdpJyksNTooJ3BhcnNlRW5hYmxlZCcsJ2InKX0KU0NIX0RFVEFJTD17MTooJ2NvZGUnLCdpJyksMjooJ21zZycsJ3MnKSwzOignZGF0YScsJ20nLHsKICAgIDE6KCd2b2RJZCcsJ2knKSwyOigndm9kTmFtZScsJ3MnKSwzOigndm9kUGljJywncycpLDQ6KCd2b2RSZW1hcmtzJywncycpLDU6KCd2b2RMZXZlbCcsJ2knKSwKICAgIDY6KCd2b2RTY29yZScsJ2QnKSw3Oigndm9kSGl0cycsJ2knKSw4Oigndm9kWWVhcicsJ3MnKSw5Oigndm9kQXJlYScsJ3MnKSwxMDooJ3ZvZExhbmcnLCdzJyksCiAgICAxMTooJ3ZvZENsYXNzJywncycpLDEyOigndm9kRGlyZWN0b3InLCdzJyksMTM6KCd2b2RBY3RvcicsJ3MnKSwxNDooJ3ZvZENvbnRlbnQnLCdzJyksCiAgICAxNTooJ3ZvZFBsYXlGcm9tJywncycpLDE2Oigndm9kUGxheVVybCcsJ3MnKSwxNzooJ3R5cGVJZCcsJ2knKSwxODooJ3R5cGVOYW1lJywncycpLAogICAgMTk6KCdwbGF5U291cmNlcycsJ3JtJyxTQ0hfU1JDKX0pLDQ6KCdub3RNb2RpZmllZCcsJ2InKX0KU0NIX1BBUlNFPXsxOignY29kZScsJ2knKSwyOignbXNnJywncycpLDM6KCdkYXRhJywnbScsezE6KCd1cmwnLCdzJyksMzooJ3BhcnNlZEJ5JywncycpLDQ6KCdmcm9tQ2FjaGUnLCdiJyksMTU6KCdoZWFkZXJzJywnbWFwJyl9KX0KCmRlZiBfcGljKHUpOgogICAgdT0odSBvciAnJykuc3RyaXAoKQogICAgaWYgbm90IHU6IHJldHVybiAnJwogICAgaWYgdS5sb3dlcigpLnN0YXJ0c3dpdGgoJ2h0dHA6Ly8nKTogdT0naHR0cHM6Ly8nK3VbNzpdCiAgICByZXR1cm4gdQoKZGVmIF92b2QoaXQpOgogICAgcmV0dXJuIHsKICAgICAgICAndm9kX2lkJzogc3RyKGl0LmdldCgndm9kSWQnKSBvciAnJyksCiAgICAgICAgJ3ZvZF9uYW1lJzogaXQuZ2V0KCd2b2ROYW1lJykgb3IgJycsCiAgICAgICAgJ3ZvZF9waWMnOiBfcGljKGl0LmdldCgndm9kUGljJykpLAogICAgICAgICd2b2RfcmVtYXJrcyc6IGl0LmdldCgndm9kUmVtYXJrcycpIG9yICgoJyUuMWYnICUgaXRbJ3ZvZFNjb3JlJ10pIGlmIGl0LmdldCgndm9kU2NvcmUnKSBlbHNlICcnKSwKICAgICAgICAndm9kX3llYXInOiBpdC5nZXQoJ3ZvZFllYXInKSBvciAnJywKICAgICAgICAndm9kX2FyZWEnOiBpdC5nZXQoJ3ZvZEFyZWEnKSBvciAnJywKICAgICAgICAndHlwZV9uYW1lJzogaXQuZ2V0KCd0eXBlTmFtZScpIG9yICcnLAogICAgfQoKY2xhc3MgU3BpZGVyKF9CYXNlU3BpZGVyKToKICAgIF9jbGllbnQgPSBOb25lCiAgICBfdGFicyA9IE5vbmUKICAgIF9sb2NrID0gTm9uZQoKICAgIGRlZiBnZXROYW1lKHNlbGYpOgogICAgICAgIHJldHVybiAn5qSw5a2QNEsnCgogICAgZGVmIGdldERlcGVuZGVuY2Uoc2VsZik6CiAgICAgICAgIiIi4piFIOW9seinhuS7ky9UdkJveCDnmoQgcHkg5Yqg6L295Zmo5Lya5Y+N5bCE6LCD55So6L+Z5Liq5pa55rOV77yb44CQ57y65aSxID0g5pW05Liq5rqQ5Yqg6L295LiN5Ye65p2l44CR44CCCiAgICAgICAg5pys5rqQ57qv5qCH5YeG5bqT5a6e546w77yM5LiN5L6d6LWW5Lu75L2V56ys5LiJ5pa55YyFIOKHkiDov5Tlm57nqbrliJfooajljbPlj6/jgIIiIiIKICAgICAgICByZXR1cm4gW10KCiAgICBkZWYgZGVzdHJveShzZWxmKToKICAgICAgICB0cnk6CiAgICAgICAgICAgIGlmIFNwaWRlci5fY2xpZW50IGlzIG5vdCBOb25lOgogICAgICAgICAgICAgICAgU3BpZGVyLl9jbGllbnQuY2xvc2UoKQogICAgICAgICAgICBTcGlkZXIuX2NsaWVudCA9IE5vbmUKICAgICAgICAgICAgU3BpZGVyLl90YWJzID0gTm9uZQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHBhc3MKCiAgICBkZWYgaXNWaWRlb0Zvcm1hdChzZWxmLCB1cmwpOgogICAgICAgIHJldHVybiBUcnVlCgogICAgZGVmIG1hbnVhbFZpZGVvQ2hlY2soc2VsZik6CiAgICAgICAgcmV0dXJuIEZhbHNlCgogICAgZGVmIGluaXQoc2VsZiwgZXh0ZW5kPScnKToKICAgICAgICBpbXBvcnQgdGhyZWFkaW5nCiAgICAgICAgaWYgU3BpZGVyLl9sb2NrIGlzIE5vbmU6CiAgICAgICAgICAgIFNwaWRlci5fbG9jayA9IHRocmVhZGluZy5STG9jaygpCiAgICAgICAgdHJ5OgogICAgICAgICAgICBleHQgPSBqc29uLmxvYWRzKGV4dGVuZCkgaWYgaXNpbnN0YW5jZShleHRlbmQsIHN0cikgYW5kIGV4dGVuZCBlbHNlIChleHRlbmQgb3Ige30pCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgZXh0ID0ge30KICAgICAgICBzZWxmLmV4dCA9IGV4dCBvciB7fQogICAgICAgIHJldHVybiBOb25lCgogICAgZGVmIF9jKHNlbGYpOgogICAgICAgIGlmIFNwaWRlci5fY2xpZW50IGlzIE5vbmU6CiAgICAgICAgICAgIFNwaWRlci5fY2xpZW50ID0gQ2xpZW50KCkKICAgICAgICBjID0gU3BpZGVyLl9jbGllbnQKICAgICAgICBjLmVuc3VyZV9yZWFkeSgpCiAgICAgICAgcmV0dXJuIGMKCiAgICBkZWYgX2hvbWVfdGFicyhzZWxmKToKICAgICAgICBpZiBTcGlkZXIuX3RhYnMgaXMgTm9uZToKICAgICAgICAgICAgciA9IHNlbGYuX2MoKS5hcGkoJy9hcGkudjEuSG9tZVNlcnZpY2UvR2V0SG9tZVRhYnMnLCBQYigpLCBTQ0hfSE9NRSkKICAgICAgICAgICAgU3BpZGVyLl90YWJzID0gci5nZXQoJ2RhdGEnKSBvciBbXQogICAgICAgIHJldHVybiBTcGlkZXIuX3RhYnMKCiAgICBkZWYgaG9tZUNvbnRlbnQoc2VsZiwgZmlsdGVyPUZhbHNlKToKICAgICAgICBjbGFzc2VzID0gW10KICAgICAgICB0cnk6CiAgICAgICAgICAgIGZvciB0IGluIHNlbGYuX2hvbWVfdGFicygpOgogICAgICAgICAgICAgICAgbmFtZSA9IHQuZ2V0KCd0YWJOYW1lJykgb3IgJycKICAgICAgICAgICAgICAgIGlmIG5hbWUgaW4gKCfpppbpobUnLCAnTmV0ZmxpeCcpIG9yIG5vdCB0LmdldCgndHlwZUlkJyk6CiAgICAgICAgICAgICAgICAgICAgY29udGludWUKICAgICAgICAgICAgICAgIGNsYXNzZXMuYXBwZW5kKHsndHlwZV9pZCc6ICclc18lcycgJSAodC5nZXQoJ3RhYklkJyksIHQuZ2V0KCd0eXBlSWQnKSksICd0eXBlX25hbWUnOiBuYW1lfSkKICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICBwYXNzCiAgICAgICAgcmV0dXJuIHsnY2xhc3MnOiBjbGFzc2VzLCAnbGlzdCc6IHNlbGYuaG9tZVZpZGVvQ29udGVudCgpLmdldCgnbGlzdCcsIFtdKX0KCiAgICBkZWYgaG9tZVZpZGVvQ29udGVudChzZWxmKToKICAgICAgICB2aWRlb3MgPSBbXQogICAgICAgIHRyeToKICAgICAgICAgICAgdGFicyA9IHNlbGYuX2hvbWVfdGFicygpCiAgICAgICAgICAgIHNlZW4gPSBzZXQoKQogICAgICAgICAgICBmb3IgdCBpbiB0YWJzOgogICAgICAgICAgICAgICAgZm9yIGIgaW4gdC5nZXQoJ2Jsb2NrcycpIG9yIFtdOgogICAgICAgICAgICAgICAgICAgIGZvciB2IGluIGIuZ2V0KCd2aWRlb3MnKSBvciBbXToKICAgICAgICAgICAgICAgICAgICAgICAgdmlkID0gdi5nZXQoJ3ZvZElkJykKICAgICAgICAgICAgICAgICAgICAgICAgaWYgdmlkIGFuZCB2aWQgbm90IGluIHNlZW46CiAgICAgICAgICAgICAgICAgICAgICAgICAgICBzZWVuLmFkZCh2aWQpOyB2aWRlb3MuYXBwZW5kKF92b2QodikpCiAgICAgICAgICAgICAgICBpZiB2aWRlb3M6CiAgICAgICAgICAgICAgICAgICAgYnJlYWsKICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICBwYXNzCiAgICAgICAgcmV0dXJuIHsnbGlzdCc6IHZpZGVvc1s6NjBdfQoKICAgIGRlZiBjYXRlZ29yeUNvbnRlbnQoc2VsZiwgdGlkLCBwZywgZmlsdGVyPUZhbHNlLCBleHRlbmQ9Tm9uZSk6CiAgICAgICAgcGFnZSA9IGludChwZyBvciAxKQogICAgICAgIHRyeToKICAgICAgICAgICAgdGFiLCBfLCB0eXBlaWQgPSBzdHIodGlkKS5wYXJ0aXRpb24oJ18nKQogICAgICAgICAgICBwYiA9IFBiKCkudigxLCBpbnQodGFiIG9yIDApKS52KDIsIHBhZ2UpLnYoMywgMzApCiAgICAgICAgICAgIGlmIHR5cGVpZDoKICAgICAgICAgICAgICAgIHBiLnYoOSwgaW50KHR5cGVpZCkpCiAgICAgICAgICAgIHIgPSBzZWxmLl9jKCkuYXBpKCcvYXBpLnYxLkhvbWVTZXJ2aWNlL0dldENhdGVnb3J5VmlkZW9zJywgcGIsIFNDSF9MSVNUKQogICAgICAgICAgICBsc3QgPSBbX3ZvZCh4KSBmb3IgeCBpbiByLmdldCgnZGF0YScpIG9yIFtdXQogICAgICAgICAgICB0b3RhbCA9IHIuZ2V0KCd0b3RhbCcpIG9yIGxlbihsc3QpCiAgICAgICAgICAgIHJldHVybiB7J3BhZ2UnOiBwYWdlLCAncGFnZWNvdW50JzogbWF4KHBhZ2UsICh0b3RhbCArIDI5KSAvLyAzMCksICdsaW1pdCc6IDMwLCAndG90YWwnOiB0b3RhbCwgJ2xpc3QnOiBsc3R9CiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgcmV0dXJuIHsncGFnZSc6IHBhZ2UsICdwYWdlY291bnQnOiBwYWdlLCAnbGltaXQnOiAzMCwgJ3RvdGFsJzogMCwgJ2xpc3QnOiBbXX0KCiAgICBkZWYgZGV0YWlsQ29udGVudChzZWxmLCBpZHMpOgogICAgICAgIG91dCA9IFtdCiAgICAgICAgZm9yIHZpZCBpbiBpZHMgb3IgW106CiAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgIHIgPSBzZWxmLl9jKCkuYXBpKCcvYXBpLnYxLlZpZGVvU2VydmljZS9HZXRWaWRlb0RldGFpbCcsIFBiKCkudigxLCBpbnQodmlkKSksIFNDSF9ERVRBSUwpCiAgICAgICAgICAgICAgICBkID0gci5nZXQoJ2RhdGEnKSBvciB7fQogICAgICAgICAgICAgICAgc291cmNlcyA9IGQuZ2V0KCdwbGF5U291cmNlcycpIG9yIFtdCiAgICAgICAgICAgICAgICBkZWYgc2NvcmUocyk6CiAgICAgICAgICAgICAgICAgICAgbmFtZSA9IHMuZ2V0KCdzb3VyY2VDbicpIG9yICcnCiAgICAgICAgICAgICAgICAgICAgaWYgbmFtZSBpbiBMSU5FX1NDT1JFOgogICAgICAgICAgICAgICAgICAgICAgICByZXR1cm4gTElORV9TQ09SRVtuYW1lXQogICAgICAgICAgICAgICAgICAgIGlmICc0SycgaW4gbmFtZS51cHBlcigpOgogICAgICAgICAgICAgICAgICAgICAgICByZXR1cm4gODUKICAgICAgICAgICAgICAgICAgICByZXR1cm4gNjAKICAgICAgICAgICAgICAgIHNvdXJjZXMgPSBzb3J0ZWQoc291cmNlcywga2V5PXNjb3JlLCByZXZlcnNlPVRydWUpCiAgICAgICAgICAgICAgICBmcm9tcywgdXJscyA9IFtdLCBbXQogICAgICAgICAgICAgICAgZm9yIHMgaW4gc291cmNlczoKICAgICAgICAgICAgICAgICAgICBlcHMgPSBzLmdldCgnZXBpc29kZXMnKSBvciBbXQogICAgICAgICAgICAgICAgICAgIGlmIG5vdCBlcHM6CiAgICAgICAgICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgICAgICAgICAgICAgZnJvbXMuYXBwZW5kKHMuZ2V0KCdzb3VyY2VDbicpIG9yIHMuZ2V0KCdzb3VyY2UnKSBvciAn57q/6LevJykKICAgICAgICAgICAgICAgICAgICBwYXJ0cyA9IFtdCiAgICAgICAgICAgICAgICAgICAgZm9yIGUgaW4gZXBzOgogICAgICAgICAgICAgICAgICAgICAgICB0b2tlbiA9IGJhc2U2NC51cmxzYWZlX2I2NGVuY29kZSgoJyVzfCVzfCVzfCVzJyAlICgKICAgICAgICAgICAgICAgICAgICAgICAgICAgIHMuZ2V0KCdzb3VyY2UnKSBvciAnJywgZS5nZXQoJ3BhdGgnKSBvciAnJywgdmlkLCBlLmdldCgnZXBpc29kZScpIG9yIDEpKS5lbmNvZGUoKSkuZGVjb2RlKCkKICAgICAgICAgICAgICAgICAgICAgICAgdGl0bGUgPSAoZS5nZXQoJ3RpdGxlJykgb3IgKCfnrKwlc+mbhicgJSBlLmdldCgnZXBpc29kZScpKSkucmVwbGFjZSgnJCcsICcnKS5yZXBsYWNlKCcjJywgJycpCiAgICAgICAgICAgICAgICAgICAgICAgIHBhcnRzLmFwcGVuZCgnJXMkeWV6aTovLyVzJyAlICh0aXRsZSwgdG9rZW4pKQogICAgICAgICAgICAgICAgICAgIHVybHMuYXBwZW5kKCcjJy5qb2luKHBhcnRzKSkKICAgICAgICAgICAgICAgIG91dC5hcHBlbmQoewogICAgICAgICAgICAgICAgICAgICd2b2RfaWQnOiBzdHIoZC5nZXQoJ3ZvZElkJykgb3IgdmlkKSwKICAgICAgICAgICAgICAgICAgICAndm9kX25hbWUnOiBkLmdldCgndm9kTmFtZScpIG9yICcnLAogICAgICAgICAgICAgICAgICAgICd2b2RfcGljJzogX3BpYyhkLmdldCgndm9kUGljJykpLAogICAgICAgICAgICAgICAgICAgICd2b2RfcmVtYXJrcyc6IGQuZ2V0KCd2b2RSZW1hcmtzJykgb3IgJycsCiAgICAgICAgICAgICAgICAgICAgJ3ZvZF95ZWFyJzogZC5nZXQoJ3ZvZFllYXInKSBvciAnJywKICAgICAgICAgICAgICAgICAgICAndm9kX2FyZWEnOiBkLmdldCgndm9kQXJlYScpIG9yICcnLAogICAgICAgICAgICAgICAgICAgICd2b2RfbGFuZyc6IGQuZ2V0KCd2b2RMYW5nJykgb3IgJycsCiAgICAgICAgICAgICAgICAgICAgJ3ZvZF9hY3Rvcic6IGQuZ2V0KCd2b2RBY3RvcicpIG9yICcnLAogICAgICAgICAgICAgICAgICAgICd2b2RfZGlyZWN0b3InOiBkLmdldCgndm9kRGlyZWN0b3InKSBvciAnJywKICAgICAgICAgICAgICAgICAgICAndm9kX2NvbnRlbnQnOiBkLmdldCgndm9kQ29udGVudCcpIG9yICcnLAogICAgICAgICAgICAgICAgICAgICd0eXBlX25hbWUnOiBkLmdldCgndHlwZU5hbWUnKSBvciAnJywKICAgICAgICAgICAgICAgICAgICAndm9kX3BsYXlfZnJvbSc6ICckJCQnLmpvaW4oZnJvbXMpLAogICAgICAgICAgICAgICAgICAgICd2b2RfcGxheV91cmwnOiAnJCQkJy5qb2luKHVybHMpLAogICAgICAgICAgICAgICAgfSkKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgcmV0dXJuIHsnbGlzdCc6IG91dH0KCiAgICBkZWYgc2VhcmNoQ29udGVudChzZWxmLCBrZXksIHF1aWNrPUZhbHNlLCBwZz0nMScpOgogICAgICAgIHBhZ2UgPSBpbnQocGcgb3IgMSkKICAgICAgICB0cnk6CiAgICAgICAgICAgIHIgPSBzZWxmLl9jKCkuYXBpKCcvYXBpLnYxLlNlYXJjaFNlcnZpY2UvU2VhcmNoVm9kJywKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgUGIoKS5zKDEsIGtleSkudigyLCBwYWdlKS52KDMsIDMwKSwgU0NIX1NFQVJDSCkKICAgICAgICAgICAgbHN0ID0gW192b2QoeCkgZm9yIHggaW4gci5nZXQoJ2RhdGEnKSBvciBbXV0KICAgICAgICAgICAgcmV0dXJuIHsncGFnZSc6IHBhZ2UsICdwYWdlY291bnQnOiBwYWdlICsgKDEgaWYgci5nZXQoJ2hhc05leHQnKSBlbHNlIDApLAogICAgICAgICAgICAgICAgICAgICdsaW1pdCc6IDMwLCAndG90YWwnOiByLmdldCgndG90YWwnKSBvciBsZW4obHN0KSwgJ2xpc3QnOiBsc3R9CiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgcmV0dXJuIHsncGFnZSc6IHBhZ2UsICdwYWdlY291bnQnOiBwYWdlLCAnbGltaXQnOiAzMCwgJ3RvdGFsJzogMCwgJ2xpc3QnOiBbXX0KCiAgICBkZWYgcGxheWVyQ29udGVudChzZWxmLCBmbGFnLCBpZCwgdmlwRmxhZ3M9Tm9uZSk6CiAgICAgICAgdHJ5OgogICAgICAgICAgICB0b2tlbiA9IGlkWzc6XSBpZiBzdHIoaWQpLnN0YXJ0c3dpdGgoJ3llemk6Ly8nKSBlbHNlIGlkCiAgICAgICAgICAgIHJhdyA9IGJhc2U2NC51cmxzYWZlX2I2NGRlY29kZSh0b2tlbiArICc9JyAqICgtbGVuKHRva2VuKSAlIDQpKS5kZWNvZGUoKQogICAgICAgICAgICBzb3VyY2UsIHBhdGgsIHZpZCwgZXBpc29kZSA9IHJhdy5zcGxpdCgnfCcsIDMpCiAgICAgICAgICAgIGlmIHBhdGguc3RhcnRzd2l0aCgnaHR0cCcpOgogICAgICAgICAgICAgICAgcmV0dXJuIHsncGFyc2UnOiAxIGlmICgneW91a3UuY29tJyBpbiBwYXRoIG9yICdxcS5jb20nIGluIHBhdGggb3IgJ2lxaXlpJyBpbiBwYXRoIG9yICdtZ3R2JyBpbiBwYXRoKSBlbHNlIDAsCiAgICAgICAgICAgICAgICAgICAgICAgICdwbGF5VXJsJzogJycsICd1cmwnOiBwYXRoLCAnaGVhZGVyJzogeydVc2VyLUFnZW50JzogJ01vemlsbGEvNS4wJ319CiAgICAgICAgICAgIGV4dHJhID0gJyVzXG4lc1xuJXNcbiVzJyAlIChzb3VyY2UsIHBhdGgsIHZpZCwgZXBpc29kZSkKICAgICAgICAgICAgcGIgPSBQYigpLnMoMSwgc291cmNlKS5zKDIsIHBhdGgpLnYoMywgaW50KHZpZCkpLnYoNCwgaW50KGVwaXNvZGUpKQogICAgICAgICAgICByID0gc2VsZi5fYygpLmFwaSgnL2FwaS52MS5QYXJzZVNlcnZpY2UvUGFyc2VQbGF5VXJsJywgcGIsIFNDSF9QQVJTRSwgc2lnbmVkPVRydWUsIGV4dHJhPWV4dHJhKQogICAgICAgICAgICBkYXRhID0gci5nZXQoJ2RhdGEnKSBvciB7fQogICAgICAgICAgICB1cmwgPSBkYXRhLmdldCgndXJsJykgb3IgJycKICAgICAgICAgICAgaWYgdXJsLnN0YXJ0c3dpdGgoJ2h0dHAnKToKICAgICAgICAgICAgICAgIGhlYWRlciA9IHsnVXNlci1BZ2VudCc6ICdNb3ppbGxhLzUuMCd9CiAgICAgICAgICAgICAgICBpZiBpc2luc3RhbmNlKGRhdGEuZ2V0KCdoZWFkZXJzJyksIGRpY3QpOgogICAgICAgICAgICAgICAgICAgIGhlYWRlci51cGRhdGUoZGF0YVsnaGVhZGVycyddKQogICAgICAgICAgICAgICAgcmV0dXJuIHsncGFyc2UnOiAwLCAncGxheVVybCc6ICcnLCAndXJsJzogdXJsLCAnaGVhZGVyJzogaGVhZGVyfQogICAgICAgICAgICByZXR1cm4geydwYXJzZSc6IDEsICdwbGF5VXJsJzogJycsICd1cmwnOiBwYXRoLCAnaGVhZGVyJzogeydVc2VyLUFnZW50JzogJ01vemlsbGEvNS4wJ319CiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbiBhcyBlOgogICAgICAgICAgICAjIOKYhSDljp/mnaXmioogaWTvvIjlvaLlpoIgeWV6aTovL2Jhc2U2NO+8ieW9k+aSreaUvuWcsOWdgOi/lOWbniDih5Ig5pKt5pS+5Zmo5b+F54S26buR5bGP44CCCiAgICAgICAgICAgICMgICDov5nph4zmlLnmiJDvvJrog73ov5jljp/lh7rljp/lp4vnvZHpobXlnLDlnYDlsLHkuqTnu5nll4XmjqLvvIhwYXJzZT0x77yJ77yM5ZCm5YiZ5piO56Gu5oql5aSx6LSl44CCCiAgICAgICAgICAgIF91cmwgPSAnJwogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICBfdCA9IHN0cihpZCkKICAgICAgICAgICAgICAgIGlmIF90LnN0YXJ0c3dpdGgoJ3llemk6Ly8nKToKICAgICAgICAgICAgICAgICAgICBfdCA9IF90Wzc6XQogICAgICAgICAgICAgICAgX3JhdyA9IGJhc2U2NC51cmxzYWZlX2I2NGRlY29kZShfdCArICc9JyAqICgtbGVuKF90KSAlIDQpKS5kZWNvZGUoKQogICAgICAgICAgICAgICAgX3AgPSBfcmF3LnNwbGl0KCd8JywgMylbMV0KICAgICAgICAgICAgICAgIGlmIF9wLnN0YXJ0c3dpdGgoJ2h0dHAnKToKICAgICAgICAgICAgICAgICAgICBfdXJsID0gX3AKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIF91cmwgPSAnJwogICAgICAgICAgICBpZiBfdXJsOgogICAgICAgICAgICAgICAgcmV0dXJuIHsncGFyc2UnOiAxLCAncGxheVVybCc6ICcnLCAndXJsJzogX3VybCwgJ2hlYWRlcic6IHsnVXNlci1BZ2VudCc6ICdNb3ppbGxhLzUuMCd9fQogICAgICAgICAgICByZXR1cm4geydwYXJzZSc6IDEsICdwbGF5VXJsJzogJycsICd1cmwnOiAnJywKICAgICAgICAgICAgICAgICAgICAnaGVhZGVyJzogeydVc2VyLUFnZW50JzogJ01vemlsbGEvNS4wJ30sCiAgICAgICAgICAgICAgICAgICAgJ21zZyc6ICfop6PmnpDlpLHotKXvvJolcycgJSBzdHIoZSlbOjgwXX0K",
    "muqixinghe": "IyAtKi0gY29kaW5nOiB1dGYtOCAtKi0KIiIiCuW5leWQr+aYn+aysyAoenlhcHApIFRWQm94IOeIrOiZqwo9PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT0K5Y2P6K6u5p2l5rqQ77yI5YWo6YOo57uP5oqT5YyFICsg5Luj56CB6YCG5ZCRICsg56a757q/6aqM562+5Lqk5Y+J5a6a5byP77yM5pyq5a6e5rWL6aG55bey5qCH5rOo77yJ77yaCiAgwrcg5byV5a+877ya5Lik6ZWc5YOPIG1xeGgudHh0IOWPliBhcGlfYmFzZe+8iOe6r+aWh+acrOS4gOihjO+8jOWFvOWuuSBKU09OIOW9ouaAge+8iQogIMK3IOacrOaWh+S7tueUseWHneW5leW9seinhuaIkOWTgeenu+akje+8mnp5YXBwIOW5s+WPsOWNj+iuruWxgumAkOWtl+ayv+eUqO+8jAogICAg5LuF5pu/5o2i5pys56ef5oi35bi46YeP77yIYXBwX2tleSAvIOetvuWQjSAvIOeJiOacrCAvIOW8leWvvOWcsOWdgCAvIOeKtuaAgeaWh+S7tu+8iQogIMK3IOiuvuWkh+S8muivne+8muacrOWcsOeUn+aIkCBQLTI1NiDlr4bpkqXlr7kgKyB1dWlkIOiuvuWkh+WPt++8jOaMgeS5heWMluS6jueKtuaAgeaWh+S7tu+8mwogICAgR0VUIC9hcGkvdjEvc2VjdXJpdHkvYXR0ZXN077yIc29mdCDmqKHlvI/kuI3opoHmsYLnoazku7bor4HmmI7vvInlkI4KICAgIFBPU1QgL2FwaS92MS9zZWN1cml0eS9kZXZpY2Ug5a6M5oiQ5rOo5YaML+e7reacn++8jOWTjeW6lOe7jyBFQ0RIICsgSEtERgogICAg5byAIFpEVjEg5L+h5bCB5b6X5YiwIDMyQiDkvJror53moLnlr4bpkqXvvIjnuqYgNSDliIbpkp/kuIDova7mjaLvvIzliLDmnJ/oh6rliqjnu63mnJ/vvIkKICDCtyDkuJrliqHvvJrlhajpg6jotbAgUE9TVCAvYXBpL3YxL3p5IOWKoOWvhumap+mBkwogICAg6K+35rGC5L2TID0gWksxIOW4p++8iEhNQUMg6ZSu5rWB5o6p56CBICsg5Z2X572u5o2iICsgQUVTLTEyOC1DQkMgKyBITUFDIOagh+etvu+8jAogICAg6Ieq5a6a5LmJ572u5o2iIGJhc2U2NCDlrZfmr43ooajvvInvvJvlk43lupTkuLogWllCMSDkuozov5vliLbluKfmiJYgWksxIOW4pwogICAg6K+35rGC5aS05bimIHYzIEVDRFNBIOetvuWQje+8iOa2iOaBr+aooeadv+e7jyA3NCDkuKrnnJ/lrp7moLfmnKzpqoznrb7lrprlvI/vvInkuI4KICAgIFgtWnktQXBwIOaRmOimgeWktO+8iOiHqueglCBWTSDlk4jluIznu4/mqKHmi5/lmaggb3JhY2xlIDI1LzI1IOmAkOWtl+iKguWkjeWIu++8iQogIMK3IOaOpeWPo+mdou+8mnR5cGVzIC8gaG9tZSAvIHZvZC9maWx0ZXJzIC8gdm9kL2xpc3QgLyB2b2QvZGV0YWlsLzxpZD4gLwogICAgc2VhcmNoIC8gdm9kL3BsYXkvPHZpZD4vPOe7hD4vPOmbhj7vvIjmkq3mlL7kuLogQ0ROIOebtOmTvu+8iQotLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0KW+mFjee9ruWMul0g5LiA6Iis5peg6ZyA5pS55YqoCiAgQVBQX0tFWSAvIEFQUF9TSUdOQVRVUkUgLyBBUFBfVkVSU0lPTu+8mkFwcCAwLjAuNSDlhoXnva7lj4LmlbAKICDvvIgwLjAuNSDotbcgYXBwX2tleSDlj5jmm7TjgIFkZXZpY2VfaWQg5pS55Li65YWs6ZKl5oyH57q55rS+55Sf44CB6K6+5aSH562+5ZCN5bimIGRldmljZV9lbnbvvIkKICDvvIjlj5boh6rmnKwgQXBwIOeahCBhc3NldHMvenlfcnVudGltZS5qc29u77yM5a6e5rWL77yJCiAgQk9PVFNUUkFQX1VSTFPvvJrlvJXlr7zphY3nva7kuKTplZzlg48KICBleHRlbmQg5Y+v5LygIHsidG9rZW4iOiAiPOeUqOaIt+eZu+W9lSB0b2tlbj4iLCAic3RhdGVfcGF0aCI6ICI854q25oCB5paH5Lu26Lev5b6EPiJ9CiAgICB0b2tlbiDkuLrnqbogPSDmuLjlrqLmqKHlvI/vvIjlj6/mtY/op4gv5pKt5pS+5YWs5byA57q/6Lev77yJ77ybc3RhdGVfcGF0aCDnlZnnqbrnlKjpu5jorqQKICAgIO+8iEFwcCDnp4HmnInnm67lvZUvbXVxaXhpbmdoZS9tdXFpeGluZ2hlLXN0YXRlLXYxLmpzb27vvIkKLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tClvpgJ/luqZdIFJ1bGUgMTjvvJpob21lQ29udGVudC9ob21lVmlkZW9Db250ZW50IOi1sOejgeebmOe8k+WtmCArIOWQjuWPsOWIt+aWsO+8jAogIOeDreW8gCAwIOivt+axgu+8m+WIhuexu+iQveebmCBUVEwgNmjvvJvkvJror53mh5LliqDovb3jgIHluKbov4fmnJ/mo4Dmn6XlpI3nlKjjgIIKIiIiCgppbXBvcnQgYmFzZTY0CmltcG9ydCBoYXNobGliCmltcG9ydCBobWFjCmltcG9ydCBodG1sCmltcG9ydCBqc29uCmltcG9ydCBvcwppbXBvcnQgcmUKaW1wb3J0IHNlY3JldHMKaW1wb3J0IHN0cnVjdAppbXBvcnQgc3lzCmltcG9ydCB0ZW1wZmlsZQppbXBvcnQgdGhyZWFkaW5nCmltcG9ydCB0aW1lCmltcG9ydCB1dWlkCmZyb20gdXJsbGliLnBhcnNlIGltcG9ydCBxdW90ZSwgdXJsam9pbiwgdXJsc3BsaXQKCiMgPT09PT09PT09PT09PT09PT09PT0g6YWN572u5Yy6ID09PT09PT09PT09PT09PT09PT09Cl9TSVRFX05BTUUgPSAn5bmV5ZCv5pif5rKzJwpBUFBfS0VZID0gJ3p5LWU3NTIzMzcyNGUzNScKQVBQX1NJR05BVFVSRSA9ICgnQjA3RjFGMjBCRTUzNkUzRTJCODAzMTFGNkQxOEZEQjE1RTAzRTk4MEY5QTZFQjQ1JwogICAgICAgICAgICAgICAgICc1ODMxRjg3MUM2MENENjVBJykKIyBb5Y2H57qnIDIwMjYtMTItMjBdIOacjeWKoeerr+iHqiAwLjAuNiDotbfmiY3kvpvmlbDvvJowLjAuNSDor7fmsYLov5Tlm54gNDAxMeOAjOW9k+WJjeeJiOacrOi/h+aXp+OAje+8jAojIOWunua1iyAwLjAuNiDlj4rku6XkuIrlj6/pgJrov4fmnIDkvY7niYjmnKzmoKHpqozvvIznrb7lkI0v5Yqg5a+G5Y2P6K6u5bGC5L+d5oyB5LiN5Y+Y44CCCkFQUF9WRVJTSU9OID0gJzAuMC42JwpBUFBfQlVJTEQgPSA2CiMgMC4wLjUgYXNzZXRzL3p5X3J1bnRpbWUuanNvbiDnmoQgZXhwZWN0ZWRfc2lnX3Byb29m77yI6L+Q6KGM5pe25a6M5pW05oCn6K+B5piO77yJCkFQUF9SVU5USU1FX1BST09GID0gKCc1NWRlNmY2ZDlhZGYxOWIyODI2NWE2ZjhmMjkwYjRhODIyYzk3MTEzNDJmNmQzMTViOScKICAgICAgICAgICAgICAgICAgICAgICdkYzU0YzU0ODZhN2IxY2ZiNzk2Mzc4NGI0YzJiOWRjNmEyZjdiM2E0YmE5OTQxMzFhMicKICAgICAgICAgICAgICAgICAgICAgICc0ODdlMGY4OWM5JykKX0RFVklDRV9NT0RFTCA9ICdYaWFvbWkgMjQxMjJSS0M3QycKX0RFVklDRV9FTlYgPSAnbicKIyAwLjAuNSDotbfkuJrliqHpmqfpgZPliY3nvIDnlLEgL2FwaS92MS96eSDmlLnkuLogL2FwaS92Me+8iOaKk+WMheWunua1i++8iQpUVU5ORUxfUFJFRklYID0gJy9hcGkvdjEnCkJPT1RTVFJBUF9VUkxTID0gWwogICAgJ2h0dHA6Ly80My4yMjYuNTkuOTI6MTI1Ny9tcXhoLnR4dCcsCiAgICAnaHR0cDovLzExMC40Mi42Ny4xMzA6NzQxMC9tcXhoLnR4dCcsCl0KREVGQVVMVF9CQVNFID0gJ2h0dHA6Ly80My4yMjYuNTkuOTI6MTk5OScgICMgW+WNh+e6p10g5Lik6ZWc5YOPIG1xeGgudHh0IOW9k+WJjeWunua1i+i/lOWbnuWAvO+8jOW8leWvvOWFqOeBreaXtuWFnOW6le+8iOWOnyA5ODMxIOerr+WPo+W3suWkseaViO+8iQpfUExBVEZPUk0gPSAnYW5kcm9pZCcKX1VBID0gJ0RhcnQvMy4xMyAoZGFydDppbyknCgpfVElNRU9VVCA9ICgxMCwgMjUpICAgICAgICAjIOW4uOinhOi3r+W+hCAoY29ubmVjdCwgcmVhZCkKX1RJTUVPVVRfRkFTVCA9ICg0LCA4KSAgICAgIyDpppbpobXlhbPplK7ot6/lvoTlv6vpgJ/mqKHlvI/vvJrljZXmrKHlsJ3or5XjgIHmgLvotoXml7YgPD04cwpfVFlQRVNfVFRMID0gMjE2MDAgICAgICAgICAjIOWIhuexuy/nrZvpgInno4Hnm5jnvJPlrZggNmgKX0hPTUVfVFRMID0gNjAgICAgICAgICAgICAgIyDpppbpobXmjqjojZDmlrDpspzmnJ/vvIjov4fmnJ/otbAgc3RhbGUtd2hpbGUtcmV2YWxpZGF0Ze+8iQpfREVUQUlMX1RUTCA9IDMwICAgICAgICAgICAjIOivpuaDheWGheWtmOe8k+WtmAoKdHJ5OgogICAgZnJvbSBiYXNlLnNwaWRlciBpbXBvcnQgU3BpZGVyIGFzIF9CYXNlU3BpZGVyCmV4Y2VwdCBFeGNlcHRpb246ICAjIOeLrOeri+a1i+ivlSAvIOaXoOWuv+S4u+eOr+Wig+WFnOW6lQogICAgY2xhc3MgX0Jhc2VTcGlkZXIob2JqZWN0KToKICAgICAgICBwYXNzCgp0cnk6CiAgICBpbXBvcnQgcmVxdWVzdHMKZXhjZXB0IEV4Y2VwdGlvbjoKICAgIHJlcXVlc3RzID0gTm9uZQoKdHJ5OgogICAgZnJvbSBDcnlwdG8uQ2lwaGVyIGltcG9ydCBBRVMgYXMgX0FFUwogICAgZnJvbSBDcnlwdG8uSGFzaCBpbXBvcnQgU0hBMjU2IGFzIF9TSEEyNTYKICAgIGZyb20gQ3J5cHRvLlB1YmxpY0tleSBpbXBvcnQgRUNDIGFzIF9FQ0MKICAgIGZyb20gQ3J5cHRvLlNpZ25hdHVyZSBpbXBvcnQgRFNTIGFzIF9EU1MKZXhjZXB0IEV4Y2VwdGlvbjoKICAgIF9BRVMgPSBfU0hBMjU2ID0gX0VDQyA9IF9EU1MgPSBOb25lCgoKZGVmIF9sb2cobXNnKToKICAgIHRyeToKICAgICAgICBwcmludCgnW211cWl4aW5naGVdICVzJyAlIChtc2csKSwgZmlsZT1zeXMuc3RkZXJyKQogICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICBwYXNzCgoKY2xhc3MgX1Byb3RvRXJyb3IoRXhjZXB0aW9uKToKICAgICIiIuWNj+iuruWxgumUmeivr++8m2NvZGUg5Li65pyN5Yqh56uv5Lia5Yqh56CB77yIMCDooajnpLrmnKzlnLDplJnor6/vvInjgIIiIiIKCiAgICBkZWYgX19pbml0X18oc2VsZiwgbWVzc2FnZSwgY29kZT0wKToKICAgICAgICBFeGNlcHRpb24uX19pbml0X18oc2VsZiwgc3RyKG1lc3NhZ2UpKQogICAgICAgIHNlbGYuY29kZSA9IGNvZGUgaWYgdHlwZShjb2RlKSBpcyBpbnQgZWxzZSAwCgoKIyA9PT09PT09PT09PT09PT09PT09PSDln7rnoYDlt6XlhbcgPT09PT09PT09PT09PT09PT09PT0KCmRlZiBfanNvbl9ieXRlcyh2YWx1ZSk6CiAgICByZXR1cm4ganNvbi5kdW1wcyh2YWx1ZSwgZW5zdXJlX2FzY2lpPUZhbHNlLCBzZXBhcmF0b3JzPSgnLCcsICc6JyksCiAgICAgICAgICAgICAgICAgICAgICBhbGxvd19uYW49RmFsc2UpLmVuY29kZSgndXRmLTgnKQoKCmRlZiBfbm9uY2VfaGV4KCk6CiAgICByZXR1cm4gc2VjcmV0cy50b2tlbl9oZXgoOCkKCgpkZWYgX3RleHQodmFsdWUpOgogICAgcmV0dXJuICcnIGlmIHZhbHVlIGlzIE5vbmUgZWxzZSBzdHIodmFsdWUpCgoKZGVmIF9udW1iZXIodmFsdWUsIGRlZmF1bHQ9MCk6CiAgICB0cnk6CiAgICAgICAgcmV0dXJuIGludCh2YWx1ZSkKICAgIGV4Y2VwdCAoVmFsdWVFcnJvciwgVHlwZUVycm9yLCBPdmVyZmxvd0Vycm9yKToKICAgICAgICByZXR1cm4gZGVmYXVsdAoKCmRlZiBfYjY0X3N0ZF9kZWNvZGUodmFsdWUpOgogICAgcmV0dXJuIGJhc2U2NC5iNjRkZWNvZGUodmFsdWUsIHZhbGlkYXRlPVRydWUpCgoKZGVmIF9wa2NzN19wYWQoZGF0YSk6CiAgICBjb3VudCA9IDE2IC0gbGVuKGRhdGEpICUgMTYKICAgIHJldHVybiBkYXRhICsgYnl0ZXMoW2NvdW50XSkgKiBjb3VudAoKCmRlZiBfcGtjczdfdW5wYWQoZGF0YSk6CiAgICBpZiBub3QgZGF0YSBvciBsZW4oZGF0YSkgJSAxNjoKICAgICAgICByYWlzZSBWYWx1ZUVycm9yKCdiYWQgcGFkZGVkIGxlbmd0aCcpCiAgICBjb3VudCA9IGRhdGFbLTFdCiAgICBpZiBub3QgMSA8PSBjb3VudCA8PSAxNiBvciBkYXRhWy1jb3VudDpdICE9IGJ5dGVzKFtjb3VudF0pICogY291bnQ6CiAgICAgICAgcmFpc2UgVmFsdWVFcnJvcignYmFkIHBrY3M3IHBhZGRpbmcnKQogICAgcmV0dXJuIGRhdGFbOi1jb3VudF0KCgojID09PT09PT09PT09PT09PT09PT09IHp5X2RpZ2VzdO+8iOiHqueglCBWTSDlk4jluIzvvIxvcmFjbGUg5aSN5Yi75a6a5byP77yJID09PT09PT09PT09PT09PT09PT09CgpfWllfU0VFRCA9ICgxNzc5MDIyOTEwLCAzMTQ0MTUyMjg0LCAxMDEzODg1MjI3LCAyNzczNDYyODgzLAogICAgICAgICAgICAxMzU5ODc0MDg2LCAyNjAwODA5MTczLCA1Mjg3MTI2OTAsIDE1NDE0NDU0NDApCl9NQVNLMzIgPSA0Mjk0OTY3Mjk1CgoKZGVmIF9yb2wzMih2YWx1ZSwgY291bnQpOgogICAgcmV0dXJuICgodmFsdWUgPDwgY291bnQpIHwgKHZhbHVlID4+ICgzMiAtIGNvdW50KSkpICYgX01BU0szMgoKCmRlZiBfenlfZGlnZXN0KGRhdGEpOgogICAgIiIiTUQg57uT5p6E6Ieq5a6a5LmJ5ZOI5biM77yaMzJCIOWdl+OAgTEwIOi9riB4IDgg5q2lIEFSWO+8iHJvbCA1LzEz44CB5LmYIDB4ODVFQkNBNkLvvInjgIIiIiIKICAgIHN0YXRlID0gbGlzdChfWllfU0VFRCkKICAgIHBhZGRlZCA9IGRhdGEgKyBiJ1x4ODAnCiAgICBwYWRkZWQgKz0gYidceDAwJyAqICgoMjQgLSBsZW4ocGFkZGVkKSkgJSAzMikKICAgIHBhZGRlZCArPSBzdHJ1Y3QucGFjaygnPFEnLCBsZW4oZGF0YSkgKiA4KQogICAgZm9yIG9mZnNldCBpbiByYW5nZSgwLCBsZW4ocGFkZGVkKSwgMzIpOgogICAgICAgIHdvcmRzID0gc3RydWN0LnVucGFjaygnPDhJJywgcGFkZGVkW29mZnNldDpvZmZzZXQgKyAzMl0pCiAgICAgICAgZm9yIF8gaW4gcmFuZ2UoMTApOgogICAgICAgICAgICBmb3IgaSBpbiByYW5nZSg4KToKICAgICAgICAgICAgICAgIG1peGVkID0gKHN0YXRlW2ldICsgc3RhdGVbKGkgKyAxKSAmIDddKSAmIF9NQVNLMzIKICAgICAgICAgICAgICAgIG1peGVkID0gX3JvbDMyKG1peGVkLCA1KSBeIHdvcmRzW2ldCiAgICAgICAgICAgICAgICBtaXhlZCA9IChtaXhlZCAqIDIyNDY4MjI1MDcpICYgX01BU0szMgogICAgICAgICAgICAgICAgc3RhdGVbaV0gPSBtaXhlZCBeIF9yb2wzMihzdGF0ZVsoaSArIDMpICYgN10sIDEzKQogICAgcmV0dXJuIHN0cnVjdC5wYWNrKCc8OEknLCAqc3RhdGUpCgoKZGVmIF96eV9kaWdlc3RfaGV4KGRhdGEpOgogICAgcmV0dXJuIF96eV9kaWdlc3QoZGF0YSkuaGV4KCkKCgojID09PT09PT09PT09PT09PT09PT09IFpLMSAvIFpZQjEg5bin5a+G56CBID09PT09PT09PT09PT09PT09PT09CgpfU1RENjQgPSAoJ0FCQ0RFRkdISUpLTE1OT1BRUlNUVVZXWFlaYWJjZGVmZ2hpamtsbW5vcHFyc3R1dnd4eXonCiAgICAgICAgICAnMDEyMzQ1Njc4OSsvJykKX1pZNjQgPSAoJ1pZWFdWVVRTUlFQT05NTEtKSUhHRkVEQ0JBenl4d3Z1dHNycXBvbm1sa2ppaGdmZWRjYmEnCiAgICAgICAgICc5ODc2NTQzMjEwLV8nKQpfVE9fWlkgPSBzdHIubWFrZXRyYW5zKF9TVEQ2NCwgX1pZNjQpCl9UT19TVEQgPSBzdHIubWFrZXRyYW5zKF9aWTY0LCBfU1RENjQpCgoKZGVmIF96eTY0X2VuY29kZShyYXcpOgogICAgcmV0dXJuIGJhc2U2NC5iNjRlbmNvZGUocmF3KS5kZWNvZGUoJ2FzY2lpJykucnN0cmlwKCc9JykudHJhbnNsYXRlKF9UT19aWSkKCgpkZWYgX3p5NjRfZGVjb2RlKHRleHQpOgogICAgaWYgYW55KGMgbm90IGluIF9aWTY0IGZvciBjIGluIHRleHQpIG9yIGxlbih0ZXh0KSAlIDQgPT0gMToKICAgICAgICByYWlzZSBWYWx1ZUVycm9yKCdpbnZhbGlkIHp5NjQnKQogICAgcGxhaW4gPSB0ZXh0LnRyYW5zbGF0ZShfVE9fU1REKQogICAgcmV0dXJuIF9iNjRfc3RkX2RlY29kZShwbGFpbiArICc9JyAqICgtbGVuKHBsYWluKSAlIDQpKQoKCmRlZiBfbGF5ZXJfa2V5KGtleSwgbGFiZWwpOgogICAgcmV0dXJuIGhtYWMuZGlnZXN0KGtleSwgKCd6eS1teDF8JyArIGxhYmVsKS5lbmNvZGUoJ3V0Zi04JyksICdzaGEyNTYnKQoKCmRlZiBfaG1hY19zdHJlYW0oa2V5LCBzZWVkLCBzaXplKToKICAgIG91dCA9IGInJwogICAgY291bnRlciA9IDAKICAgIHdoaWxlIGxlbihvdXQpIDwgc2l6ZToKICAgICAgICBvdXQgKz0gaG1hYy5kaWdlc3Qoa2V5LCBzZWVkICsgc3RydWN0LnBhY2soJzxRJywgY291bnRlciksICdzaGEyNTYnKQogICAgICAgIGNvdW50ZXIgKz0gMQogICAgcmV0dXJuIG91dFs6c2l6ZV0KCgpkZWYgX2Jsb2NrX3Blcm11dGF0aW9uKGtleSk6CiAgICBzdHJlYW0gPSBfaG1hY19zdHJlYW0oa2V5LCBiJ3BtJywgNjQpCiAgICBwZXJtID0gbGlzdChyYW5nZSgxNikpCiAgICBjdXJzb3IgPSAwCiAgICBmb3IgaSBpbiByYW5nZSgxNSwgMCwgLTEpOgogICAgICAgIGogPSAoc3RyZWFtW2N1cnNvcl0gfCAoc3RyZWFtW2N1cnNvciArIDFdIDw8IDgpKSAlIChpICsgMSkKICAgICAgICBwZXJtW2ldLCBwZXJtW2pdID0gcGVybVtqXSwgcGVybVtpXQogICAgICAgIGN1cnNvciArPSAyCiAgICByZXR1cm4gcGVybQoKCmRlZiBfcGVybXV0ZV9ibG9ja3MoZGF0YSwgcGVybXV0YXRpb24pOgogICAgb3V0ID0gYnl0ZWFycmF5KGRhdGEpCiAgICBmb3Igb2Zmc2V0IGluIHJhbmdlKDAsIGxlbihkYXRhKSAtIDE1LCAxNik6CiAgICAgICAgb3V0W29mZnNldDpvZmZzZXQgKyAxNl0gPSBieXRlcyhkYXRhW29mZnNldCArIHBdCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBmb3IgcCBpbiBwZXJtdXRhdGlvbikKICAgIHJldHVybiBieXRlcyhvdXQpCgoKZGVmIF9hZXNfY2JjX2VuY3J5cHQoa2V5LCBpdiwgZGF0YSk6CiAgICByZXR1cm4gX0FFUy5uZXcoa2V5LCBfQUVTLk1PREVfQ0JDLCBpdikuZW5jcnlwdChkYXRhKQoKCmRlZiBfYWVzX2NiY19kZWNyeXB0KGtleSwgaXYsIGRhdGEpOgogICAgcmV0dXJuIF9BRVMubmV3KGtleSwgX0FFUy5NT0RFX0NCQywgaXYpLmRlY3J5cHQoZGF0YSkKCgpkZWYgX2ZyYW1lX2VuY3J5cHQocGxhaW4sIGtleSwgYWxpYXMsIGl2PU5vbmUpOgogICAgIiIiWksxIOaWh+acrOW4p++8muaOqeeggSAtPiDlnZfnva7mjaIgLT4gUEtDUzcgLT4gQUVTLTEyOC1DQkMgLT4gSE1BQyDmoIfnrb7jgIIiIiIKICAgIGlmIGl2IGlzIE5vbmU6CiAgICAgICAgaXYgPSBzZWNyZXRzLnRva2VuX2J5dGVzKDE2KQogICAgaWYgbGVuKGl2KSAhPSAxNiBvciBub3QgYWxpYXMgb3IgJy4nIGluIGFsaWFzOgogICAgICAgIHJhaXNlIFZhbHVlRXJyb3IoJ2ludmFsaWQgZnJhbWUgaXYvYWxpYXMnKQogICAgbWFzayA9IF9obWFjX3N0cmVhbShfbGF5ZXJfa2V5KGtleSwgJ0wxJyksIGl2Wzo4XSwgbGVuKHBsYWluKSkKICAgIHN0YWdlID0gYnl0ZXMoYSBeIGIgZm9yIGEsIGIgaW4gemlwKHBsYWluLCBtYXNrKSkKICAgIHN0YWdlID0gX3Blcm11dGVfYmxvY2tzKHN0YWdlLCBfYmxvY2tfcGVybXV0YXRpb24oX2xheWVyX2tleShrZXksICdMMicpKSkKICAgIGNpcGhlciA9IF9hZXNfY2JjX2VuY3J5cHQoX2xheWVyX2tleShrZXksICdMMycpWzoxNl0sIGl2LAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICBfcGtjczdfcGFkKHN0YWdlKSkKICAgIHRhZyA9IGhtYWMuZGlnZXN0KF9sYXllcl9rZXkoa2V5LCAnTDQnKSwKICAgICAgICAgICAgICAgICAgICAgIGInenktYScgKyBpdiArIGNpcGhlciArIGFsaWFzLmVuY29kZSgndXRmLTgnKSwKICAgICAgICAgICAgICAgICAgICAgICdzaGEyNTYnKVs6MTZdCiAgICByZXR1cm4gKCdaSzEuJyArIF96eTY0X2VuY29kZShpdikgKyAnLicgKyBfenk2NF9lbmNvZGUoY2lwaGVyKSArICcuJyArCiAgICAgICAgICAgIF96eTY0X2VuY29kZSh0YWcpICsgJy4nICsgYWxpYXMpLmVuY29kZSgndXRmLTgnKQoKCmRlZiBfZnJhbWVfZGVjcnlwdChmcmFtZSwga2V5LCBleHBlY3RlZF9hbGlhcz1Ob25lKToKICAgIGlmIGlzaW5zdGFuY2UoZnJhbWUsIGJ5dGVzKToKICAgICAgICBmcmFtZSA9IGZyYW1lLmRlY29kZSgndXRmLTgnKQogICAgcGFydHMgPSBmcmFtZS5zdHJpcCgpLnNwbGl0KCcuJykKICAgIGlmIGxlbihwYXJ0cykgIT0gNSBvciBwYXJ0c1swXSAhPSAnWksxJzoKICAgICAgICByYWlzZSBWYWx1ZUVycm9yKCdpbnZhbGlkIFpLMSBmcmFtZScpCiAgICBpdiwgY2lwaGVyLCB0YWcgPSAoX3p5NjRfZGVjb2RlKHBhcnRzWzFdKSwgX3p5NjRfZGVjb2RlKHBhcnRzWzJdKSwKICAgICAgICAgICAgICAgICAgICAgICBfenk2NF9kZWNvZGUocGFydHNbM10pKQogICAgYWxpYXMgPSBwYXJ0c1s0XQogICAgaWYgbGVuKGl2KSAhPSAxNiBvciBsZW4odGFnKSAhPSAxNiBvciBub3QgY2lwaGVyIG9yIGxlbihjaXBoZXIpICUgMTY6CiAgICAgICAgcmFpc2UgVmFsdWVFcnJvcignaW52YWxpZCBaSzEgZmllbGRzJykKICAgIGlmIGV4cGVjdGVkX2FsaWFzIGlzIG5vdCBOb25lIGFuZCBhbGlhcyAhPSBleHBlY3RlZF9hbGlhczoKICAgICAgICByYWlzZSBWYWx1ZUVycm9yKCd1bmV4cGVjdGVkIGFsaWFzJykKICAgIGV4cGVjdGVkID0gaG1hYy5kaWdlc3QoX2xheWVyX2tleShrZXksICdMNCcpLAogICAgICAgICAgICAgICAgICAgICAgICAgICBiJ3p5LWEnICsgaXYgKyBjaXBoZXIgKyBhbGlhcy5lbmNvZGUoJ3V0Zi04JyksCiAgICAgICAgICAgICAgICAgICAgICAgICAgICdzaGEyNTYnKVs6MTZdCiAgICBpZiBub3QgaG1hYy5jb21wYXJlX2RpZ2VzdCh0YWcsIGV4cGVjdGVkKToKICAgICAgICByYWlzZSBWYWx1ZUVycm9yKCdaSzEgdGFnIG1pc21hdGNoJykKICAgIHN0YWdlID0gX3BrY3M3X3VucGFkKF9hZXNfY2JjX2RlY3J5cHQoX2xheWVyX2tleShrZXksICdMMycpWzoxNl0sCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBpdiwgY2lwaGVyKSkKICAgIHBlcm11dGF0aW9uID0gX2Jsb2NrX3Blcm11dGF0aW9uKF9sYXllcl9rZXkoa2V5LCAnTDInKSkKICAgIGludmVyc2UgPSBbMF0gKiAxNgogICAgZm9yIGksIHZhbHVlIGluIGVudW1lcmF0ZShwZXJtdXRhdGlvbik6CiAgICAgICAgaW52ZXJzZVt2YWx1ZV0gPSBpCiAgICBzdGFnZSA9IF9wZXJtdXRlX2Jsb2NrcyhzdGFnZSwgaW52ZXJzZSkKICAgIG1hc2sgPSBfaG1hY19zdHJlYW0oX2xheWVyX2tleShrZXksICdMMScpLCBpdls6OF0sIGxlbihzdGFnZSkpCiAgICByZXR1cm4gYnl0ZXMoYSBeIGIgZm9yIGEsIGIgaW4gemlwKHN0YWdlLCBtYXNrKSkKCgpkZWYgX2Flc19jdHIoZGF0YSwga2V5LCBpdik6CiAgICBpZiBsZW4oa2V5KSAhPSAxNiBvciBsZW4oaXYpICE9IDE2OgogICAgICAgIHJhaXNlIFZhbHVlRXJyb3IoJ0FFUy0xMjgtQ1RSIGtleS9pdiBtdXN0IGJlIDE2IGJ5dGVzJykKICAgIGNvdW50ZXIgPSBpbnQuZnJvbV9ieXRlcyhpdiwgJ2JpZycpCiAgICBvdXQgPSBieXRlYXJyYXkoKQogICAgZm9yIG9mZnNldCBpbiByYW5nZSgwLCBsZW4oZGF0YSksIDE2KToKICAgICAgICBzdHJlYW0gPSBfQUVTLm5ldyhrZXksIF9BRVMuTU9ERV9FQ0IpLmVuY3J5cHQoCiAgICAgICAgICAgIGNvdW50ZXIudG9fYnl0ZXMoMTYsICdiaWcnKSkKICAgICAgICBvdXQuZXh0ZW5kKGEgXiBiIGZvciBhLCBiIGluIHppcChkYXRhW29mZnNldDpvZmZzZXQgKyAxNl0sIHN0cmVhbSkpCiAgICAgICAgY291bnRlciA9IChjb3VudGVyICsgMSkgJiAoKDEgPDwgMTI4KSAtIDEpCiAgICByZXR1cm4gYnl0ZXMob3V0KQoKCmRlZiBfYmluX2RlY3J5cHQoZnJhbWUsIGtleSwgZXhwZWN0ZWRfYWxpYXM9Tm9uZSk6CiAgICAiIiJaWUIxIOS6jOi/m+WItuWTjeW6lOW4p+ino+Wvhu+8iOS4jiBaSzEg5LiN5a+556ew77yM5piv5ZON5bqU5LiT55So5pa55ZCR77yJ44CCIiIiCiAgICBmcmFtZSA9IGJ5dGVzKGZyYW1lKQogICAgaWYgbGVuKGZyYW1lKSA8IDM0IG9yIGZyYW1lWzo0XSAhPSBiJ1pZQjEnIG9yIGZyYW1lWzRdICE9IDE6CiAgICAgICAgcmFpc2UgVmFsdWVFcnJvcignaW52YWxpZCBaWUIxIGZyYW1lJykKICAgIGFsaWFzX2xlbiA9IGZyYW1lWzVdCiAgICBub25jZV9hdCA9IDYgKyBhbGlhc19sZW4KICAgIGNpcGhlcl9hdCA9IG5vbmNlX2F0ICsgMTIKICAgIGlmIGxlbihmcmFtZSkgPCBjaXBoZXJfYXQgKyAxNjoKICAgICAgICByYWlzZSBWYWx1ZUVycm9yKCd0cnVuY2F0ZWQgWllCMSBmcmFtZScpCiAgICBhbGlhcyA9IGZyYW1lWzY6bm9uY2VfYXRdLmRlY29kZSgndXRmLTgnKQogICAgbm9uY2UgPSBmcmFtZVtub25jZV9hdDpub25jZV9hdCArIDhdCiAgICBkZWNsYXJlZCA9IHN0cnVjdC51bnBhY2soJz5JJywgZnJhbWVbbm9uY2VfYXQgKyA4OmNpcGhlcl9hdF0pWzBdCiAgICBjaXBoZXIsIHRhZyA9IGZyYW1lW2NpcGhlcl9hdDotMTZdLCBmcmFtZVstMTY6XQogICAgaWYgbGVuKGNpcGhlcikgIT0gZGVjbGFyZWQ6CiAgICAgICAgcmFpc2UgVmFsdWVFcnJvcignWllCMSBsZW5ndGggbWlzbWF0Y2gnKQogICAgaWYgZXhwZWN0ZWRfYWxpYXMgaXMgbm90IE5vbmUgYW5kIGFsaWFzICE9IGV4cGVjdGVkX2FsaWFzOgogICAgICAgIHJhaXNlIFZhbHVlRXJyb3IoJ3VuZXhwZWN0ZWQgYWxpYXMnKQogICAgZXhwZWN0ZWQgPSBobWFjLmRpZ2VzdChfbGF5ZXJfa2V5KGtleSwgJ0IzJyksIGInenktYicgKyBmcmFtZVs6LTE2XSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgJ3NoYTI1NicpWzoxNl0KICAgIGlmIG5vdCBobWFjLmNvbXBhcmVfZGlnZXN0KHRhZywgZXhwZWN0ZWQpOgogICAgICAgIHJhaXNlIFZhbHVlRXJyb3IoJ1pZQjEgdGFnIG1pc21hdGNoJykKICAgIHN0YWdlID0gX2Flc19jdHIoY2lwaGVyLCBfbGF5ZXJfa2V5KGtleSwgJ0IyJylbOjE2XSwgbm9uY2UgKyBieXRlcyg4KSkKICAgIHN0YWdlID0gYnl0ZXMoKHZhbHVlIC0gKCgxMzEgKiBpICsgbm9uY2VbMV0pICYgMjU1KSkgJiAyNTUKICAgICAgICAgICAgICAgICAgZm9yIGksIHZhbHVlIGluIGVudW1lcmF0ZShzdGFnZSkpCiAgICBtYXNrID0gX2htYWNfc3RyZWFtKF9sYXllcl9rZXkoa2V5LCAnQjEnKSwgbm9uY2UsIGxlbihzdGFnZSkpCiAgICByZXR1cm4gYnl0ZXMoYSBeIGIgZm9yIGEsIGIgaW4gemlwKHN0YWdlLCBtYXNrKSkKCgojID09PT09PT09PT09PT09PT09PT09IOS8muivneWvhumSpea0vueUnyAvIOetvuWQjSA9PT09PT09PT09PT09PT09PT09PQoKZGVmIF9wdXJwb3NlX2tleShyb290LCBwdXJwb3NlLCB2ZXJzaW9uLCBraWQ9JycpOgogICAgaWYgbGVuKHJvb3QpICE9IDMyOgogICAgICAgIHJhaXNlIFZhbHVlRXJyb3IoJ3Nlc3Npb24gcm9vdCBtdXN0IGJlIDMyIGJ5dGVzJykKICAgIGlmIHZlcnNpb24gPT0gMDoKICAgICAgICByZXR1cm4gcm9vdAogICAgaWYgdmVyc2lvbiA9PSAxOgogICAgICAgIG1zZyA9ICd6eS1rZGYtdjF8JyArIHB1cnBvc2UKICAgIGVsaWYgdmVyc2lvbiA9PSAyIGFuZCBraWQ6CiAgICAgICAgbXNnID0gJ3p5LWtkZi12MnwnICsga2lkICsgJ3wnICsgcHVycG9zZQogICAgZWxzZToKICAgICAgICByYWlzZSBWYWx1ZUVycm9yKCd1bnN1cHBvcnRlZCBrZGYgdmVyc2lvbicpCiAgICByZXR1cm4gaG1hYy5kaWdlc3Qocm9vdCwgbXNnLmVuY29kZSgndXRmLTgnKSwgJ3NoYTI1NicpCgoKZGVmIF9uZWdvdGlhdGVkX2tkZihzZXNzaW9uKToKICAgIGlmIHNlc3Npb24uZ2V0KCdrZGYnKSAhPSAxOgogICAgICAgIHJldHVybiAwCiAgICByZXR1cm4gMiBpZiBzZXNzaW9uLmdldCgna3JvdCcsIDApID49IDIgYW5kIHNlc3Npb24uZ2V0KCdraWQnKSBlbHNlIDEKCgpkZWYgX2hrZGY0OChzaGFyZWQsIGRldmljZV9pZCwgZmluZ2VycHJpbnQpOgogICAgcHJrID0gaG1hYy5kaWdlc3QoYid6eS1kZXZpY2UtdjMnLCBzaGFyZWQsICdzaGEyNTYnKQogICAgaW5mbyA9IChkZXZpY2VfaWQgKyAnfCcgKyBmaW5nZXJwcmludCkuZW5jb2RlKCd1dGYtOCcpCiAgICBmaXJzdCA9IGhtYWMuZGlnZXN0KHByaywgaW5mbyArIGInXHgwMScsICdzaGEyNTYnKQogICAgc2Vjb25kID0gaG1hYy5kaWdlc3QocHJrLCBmaXJzdCArIGluZm8gKyBiJ1x4MDInLCAnc2hhMjU2JykKICAgIHJldHVybiBmaXJzdCArIHNlY29uZFs6MTZdCgoKZGVmIF9wdWJfZmluZ2VycHJpbnQocHVibGljX2I2NCk6CiAgICByZXR1cm4gaGFzaGxpYi5zaGEyNTYoX2I2NF9zdGRfZGVjb2RlKHB1YmxpY19iNjQpKS5oZXhkaWdlc3QoKQoKCmRlZiBfb3Blbl9kZXZpY2VfZW52ZWxvcGUoZW52ZWxvcGUsIHNoYXJlZCwgZGV2aWNlX2lkLCBmaW5nZXJwcmludCk6CiAgICAiIiJaRFYxIOS/oeWwge+8mkhLREY0OCDmnZDmlpnmoKHpqowgSE1BQyDmoIfnrb7lkI7nu5nlh7ogKENCQyDlr4bpkqUsIGl2LCDlr4bmlocp44CCIiIiCiAgICBpZiBub3QgZW52ZWxvcGUuc3RhcnRzd2l0aCgnWkRWMS4nKSBvciBub3Qgc2hhcmVkOgogICAgICAgIHJhaXNlIFZhbHVlRXJyb3IoJ2ludmFsaWQgZGV2aWNlIGVudmVsb3BlJykKICAgIHZhbHVlID0gZW52ZWxvcGVbNTpdLnJlcGxhY2UoJy0nLCAnKycpLnJlcGxhY2UoJ18nLCAnLycpCiAgICByYXcgPSBfYjY0X3N0ZF9kZWNvZGUodmFsdWUgKyAnPScgKiAoLWxlbih2YWx1ZSkgJSA0KSkKICAgIGlmIGxlbihyYXcpIDwgNDggb3IgKGxlbihyYXcpIC0gMzIpICUgMTY6CiAgICAgICAgcmFpc2UgVmFsdWVFcnJvcignaW52YWxpZCBlbnZlbG9wZSBsZW5ndGgnKQogICAgaXYsIGNpcGhlciwgdGFnID0gcmF3WzoxNl0sIHJhd1sxNjotMTZdLCByYXdbLTE2Ol0KICAgIG1hdGVyaWFsID0gX2hrZGY0OChzaGFyZWQsIGRldmljZV9pZCwgZmluZ2VycHJpbnQpCiAgICBhc3NvY2lhdGVkID0gKCd6eS1kZXZpY2Uta2V5LXdyYXAtdjF8JyArIGRldmljZV9pZCArICd8JyArCiAgICAgICAgICAgICAgICAgIGZpbmdlcnByaW50KS5lbmNvZGUoJ3V0Zi04JykKICAgIGV4cGVjdGVkID0gaG1hYy5kaWdlc3QobWF0ZXJpYWxbMTY6XSwgYXNzb2NpYXRlZCArIGl2ICsgY2lwaGVyLAogICAgICAgICAgICAgICAgICAgICAgICAgICAnc2hhMjU2JylbOjE2XQogICAgaWYgbm90IGhtYWMuY29tcGFyZV9kaWdlc3QodGFnLCBleHBlY3RlZCk6CiAgICAgICAgcmFpc2UgVmFsdWVFcnJvcignZW52ZWxvcGUgdGFnIG1pc21hdGNoJykKICAgIHJldHVybiBtYXRlcmlhbFs6MTZdLCBpdiwgY2lwaGVyCgoKZGVmIF9maW5pc2hfZW5yb2xsbWVudChyZXNwb25zZSwgcHVibGljX2I2NCwgZGV2aWNlX2lkLCBlY2RoX2ZuKToKICAgIGlmIG5vdCBpc2luc3RhbmNlKHJlc3BvbnNlLCBkaWN0KSBvciByZXNwb25zZS5nZXQoJ2NvZGUnKSAhPSAwOgogICAgICAgIG1zZyA9IHJlc3BvbnNlLmdldCgnbXNnJykgaWYgaXNpbnN0YW5jZShyZXNwb25zZSwgZGljdCkgZWxzZSBOb25lCiAgICAgICAgY29kZSA9IHJlc3BvbnNlLmdldCgnY29kZScpIGlmIGlzaW5zdGFuY2UocmVzcG9uc2UsIGRpY3QpIGVsc2UgMAogICAgICAgIHJhaXNlIF9Qcm90b0Vycm9yKG1zZyBvciAnZGV2aWNlIGVucm9sbG1lbnQgcmVqZWN0ZWQnLCBjb2RlKQogICAgZGF0YSA9IHJlc3BvbnNlLmdldCgnZGF0YScpIG9yIHt9CiAgICBpZiBub3QgYWxsKGRhdGEuZ2V0KGspIGZvciBrIGluICgndG9rZW4nLCAnc2VydmVyX3B1YicsICdlbnYnKSk6CiAgICAgICAgcmFpc2UgX1Byb3RvRXJyb3IoJ2luY29tcGxldGUgZW5yb2xsbWVudCByZXNwb25zZScpCiAgICBzaGFyZWQgPSBlY2RoX2ZuKGRhdGFbJ3NlcnZlcl9wdWInXSkKICAgIGZpbmdlcnByaW50ID0gX3B1Yl9maW5nZXJwcmludChwdWJsaWNfYjY0KQogICAga2V5LCBpdiwgY2lwaGVyID0gX29wZW5fZGV2aWNlX2VudmVsb3BlKGRhdGFbJ2VudiddLCBzaGFyZWQsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgZGV2aWNlX2lkLCBmaW5nZXJwcmludCkKICAgIG1ldGEgPSBqc29uLmxvYWRzKF9wa2NzN191bnBhZChfYWVzX2NiY19kZWNyeXB0KGtleSwgaXYsIGNpcGhlcikKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICApLmRlY29kZSgndXRmLTgnKSkKICAgIHJvb3QgPSBieXRlcy5mcm9taGV4KF90ZXh0KG1ldGEuZ2V0KCdrZXknKSkuc3RyaXAoKSkKICAgIGlmIGxlbihyb290KSAhPSAzMjoKICAgICAgICByYWlzZSBfUHJvdG9FcnJvcignYmFkIHNlc3Npb24gcm9vdCcpCiAgICByZXR1cm4gewogICAgICAgICdyb290Jzogcm9vdCwKICAgICAgICAndG9rZW4nOiBfdGV4dChkYXRhWyd0b2tlbiddKSwKICAgICAgICAnZXhwJzogX251bWJlcihkYXRhLmdldCgnZXhwJykpLAogICAgICAgICdhbGlhcyc6IF90ZXh0KG1ldGEuZ2V0KCdhbGlhcycpKSwKICAgICAgICAnbW9kZSc6IF90ZXh0KG1ldGEuZ2V0KCdtb2RlJykpIG9yICdhZXMnLAogICAgICAgICdyZXEnOiBtZXRhLmdldCgncmVxJykgaXMgVHJ1ZSwKICAgICAgICAnY3J5cHRvX29uJzogZGF0YS5nZXQoJ2NyeXB0b19vbicpIGlzIFRydWUsCiAgICAgICAgJ2tkZic6IGRhdGEuZ2V0KCdrZGYnKSwKICAgICAgICAna3JvdCc6IF9udW1iZXIobWV0YS5nZXQoJ2tyb3QnLCBkYXRhLmdldCgna2V5X3JvdCcpKSksCiAgICAgICAgJ2tpZCc6IF90ZXh0KG1ldGEuZ2V0KCdraWQnLCBtZXRhLmdldCgnYWxpYXMnLCAnJykpKSwKICAgICAgICAna2V4cCc6IF9udW1iZXIobWV0YS5nZXQoJ2tleHAnLCBkYXRhLmdldCgna2V5X2V4cCcpKSksCiAgICAgICAgJ2F0dGVzdGVkJzogZGF0YS5nZXQoJ2F0dGVzdGVkJykgaXMgVHJ1ZSwKICAgIH0KCgpkZWYgX3YzX21lc3NhZ2UobWV0aG9kLCBwYXRoLCB0cywgbm9uY2UsIGJvZHksIGFwcF9rZXksIGRldmljZV9pZCwKICAgICAgICAgICAgICAgIHBsYXRmb3JtLCBhcHBfdmVyc2lvbiwgZGV2aWNlX2VudiwgZGV2aWNlX2ZwLAogICAgICAgICAgICAgICAgYXV0aG9yaXphdGlvbiwgZGV2aWNlX3Rva2VuKToKICAgICIiIngtZGV2aWNlLXNpZyDlvoXnrb7mtojmga/vvIgxNCDlhYPmjaLooYwgam9pbu+8jDc0Lzc0IOecn+Wunuagt+acrOmqjOetvuWumuW8j++8ieOAgiIiIgogICAgdmFsdWVzID0gKCd2MycsIG1ldGhvZCwgcGF0aCwgc3RyKHRzKSwgbm9uY2UsCiAgICAgICAgICAgICAgaGFzaGxpYi5zaGEyNTYoYm9keSkuaGV4ZGlnZXN0KCksIGFwcF9rZXksIGRldmljZV9pZCwKICAgICAgICAgICAgICBwbGF0Zm9ybSwgYXBwX3ZlcnNpb24sIGRldmljZV9lbnYsIGRldmljZV9mcCwgYXV0aG9yaXphdGlvbiwKICAgICAgICAgICAgICBoYXNobGliLnNoYTI1NihkZXZpY2VfdG9rZW4uZW5jb2RlKCd1dGYtOCcpKS5oZXhkaWdlc3QoKSkKICAgIHJldHVybiAnXG4nLmpvaW4odmFsdWVzKQoKCmRlZiBfenlfYXBwX2hlYWRlcihzZXNzaW9uX2tleSwgYWxpYXMsIGRldmljZV9pZCwgbWV0aG9kLCBwYXRoLCB0cywKICAgICAgICAgICAgICAgICAgIG5vbmNlLCBib2R5KToKICAgIG1peGVkID0gX3p5X2RpZ2VzdChzZXNzaW9uX2tleSArCiAgICAgICAgICAgICAgICAgICAgICAgX3p5X2RpZ2VzdCgoJ3p5LW14MnwnICsgZGV2aWNlX2lkKS5lbmNvZGUoJ3V0Zi04JykpKQogICAgbWVzc2FnZSA9ICdcbicuam9pbigobWV0aG9kLCBwYXRoLCBzdHIodHMpLCBub25jZSwKICAgICAgICAgICAgICAgICAgICAgICAgIGhhc2hsaWIuc2hhMjU2KGJvZHkpLmhleGRpZ2VzdCgpKSkKICAgIHRhaWwgPSBfenlfZGlnZXN0KG1peGVkICsgbWVzc2FnZS5lbmNvZGUoJ3V0Zi04JykpLmhleCgpCiAgICByZXR1cm4gJ3YxLicgKyBhbGlhcyArICcuJyArIHN0cih0cykgKyAnLicgKyBub25jZSArICcuJyArIHRhaWwKCgpkZWYgX3R1bm5lbF9wYXlsb2FkKG1ldGhvZCwgcGF0aCwgcXVlcnk9Tm9uZSwgYm9keT1Ob25lLCBiZWFyZXI9Tm9uZSk6CiAgICBxdWVyeV90ZXh0ID0gJyYnLmpvaW4oayArICc9JyArIHF1b3RlKHYsIHNhZmU9Ii1fLiF+KicoKSIpCiAgICAgICAgICAgICAgICAgICAgICAgICAgZm9yIGssIHYgaW4gKHF1ZXJ5IG9yIHt9KS5pdGVtcygpIGlmIHYgIT0gJycpCiAgICBwYXlsb2FkID0geydtJzogbWV0aG9kLCAncCc6IHBhdGgsICdxJzogcXVlcnlfdGV4dH0KICAgIGlmIGJvZHkgaXMgbm90IE5vbmU6CiAgICAgICAgcGF5bG9hZFsnYiddID0gYm9keQogICAgaWYgYmVhcmVyIGlzIG5vdCBOb25lOgogICAgICAgIHBheWxvYWRbJ2gnXSA9IHsnQXV0aG9yaXphdGlvbic6ICdCZWFyZXIgJyArIGJlYXJlcn0KICAgIHJldHVybiBwYXlsb2FkCgoKIyA9PT09PT09PT09PT09PT09PT09PSDorr7lpIflrqLmiLfnq68gPT09PT09PT09PT09PT09PT09PT0KCmRlZiBfZGVmYXVsdF9zdGF0ZV9wYXRoKCk6CiAgICB0cnk6CiAgICAgICAgZnJvbSBqYXZhIGltcG9ydCBqY2xhc3MKICAgICAgICBjb250ZXh0ID0gamNsYXNzKCdjb20uY2hhcXVvLnB5dGhvbi5QeXRob24nCiAgICAgICAgICAgICAgICAgICAgICAgICApLmdldFBsYXRmb3JtKCkuZ2V0QXBwbGljYXRpb24oKQogICAgICAgIGRpcmVjdG9yeSA9IHN0cihjb250ZXh0LmdldEZpbGVzRGlyKCkpCiAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgIGRpcmVjdG9yeSA9IG9zLnBhdGguam9pbihvcy5wYXRoLmV4cGFuZHVzZXIoJ34nKSwgJy5jb25maWcnKQogICAgcmV0dXJuIG9zLnBhdGguam9pbihkaXJlY3RvcnksICdtdXFpeGluZ2hlJywKICAgICAgICAgICAgICAgICAgICAgICAgJ211cWl4aW5naGUtc3RhdGUtdjEuanNvbicpCgoKZGVmIF9hdG9taWNfd3JpdGVfanNvbihwYXRoLCB2YWx1ZSk6CiAgICBkaXJlY3RvcnkgPSBvcy5wYXRoLmRpcm5hbWUocGF0aCkKICAgIGlmIGRpcmVjdG9yeToKICAgICAgICBvcy5tYWtlZGlycyhkaXJlY3RvcnksIGV4aXN0X29rPVRydWUpCiAgICBmZCwgdGVtcG9yYXJ5ID0gdGVtcGZpbGUubWtzdGVtcChwcmVmaXg9Jy5tcS0nLCBzdWZmaXg9Jy50bXAnLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgZGlyPWRpcmVjdG9yeSBvciAnLicpCiAgICB0cnk6CiAgICAgICAgd2l0aCBvcy5mZG9wZW4oZmQsICd3JywgZW5jb2Rpbmc9J3V0Zi04JykgYXMgc3RyZWFtOgogICAgICAgICAgICBqc29uLmR1bXAodmFsdWUsIHN0cmVhbSwgZW5zdXJlX2FzY2lpPUZhbHNlLAogICAgICAgICAgICAgICAgICAgICAgc2VwYXJhdG9ycz0oJywnLCAnOicpKQogICAgICAgICAgICBzdHJlYW0uZmx1c2goKQogICAgICAgICAgICBvcy5mc3luYyhzdHJlYW0uZmlsZW5vKCkpCiAgICAgICAgb3MucmVwbGFjZSh0ZW1wb3JhcnksIHBhdGgpCiAgICBmaW5hbGx5OgogICAgICAgIGlmIG9zLnBhdGguZXhpc3RzKHRlbXBvcmFyeSk6CiAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgIG9zLnVubGluayh0ZW1wb3JhcnkpCiAgICAgICAgICAgIGV4Y2VwdCBPU0Vycm9yOgogICAgICAgICAgICAgICAgcGFzcwoKCmNsYXNzIF9DbGllbnQob2JqZWN0KToKICAgICIiIuiuvuWkh+i6q+S7vSArIOS8muivneazqOWGjC/nu63mnJ8gKyDliqDlr4bpmqfpgZPjgILml6DnvZHnu5zliqjkvZzlj5HnlJ/lnKjmnoTpgKDmnJ/jgIIiIiIKCiAgICBkZWYgX19pbml0X18oc2VsZiwgc3RhdGVfcGF0aD1Ob25lKToKICAgICAgICBpZiByZXF1ZXN0cyBpcyBOb25lIG9yIF9FQ0MgaXMgTm9uZToKICAgICAgICAgICAgcmFpc2UgX1Byb3RvRXJyb3IoJ+i/kOihjOeOr+Wig+e8uuWwkSByZXF1ZXN0cy9DcnlwdG8g5bqTJykKICAgICAgICBzZWxmLnN0YXRlX3BhdGggPSBvcy5wYXRoLmFic3BhdGgob3MucGF0aC5leHBhbmR1c2VyKAogICAgICAgICAgICBzdGF0ZV9wYXRoIG9yIF9kZWZhdWx0X3N0YXRlX3BhdGgoKSkpCiAgICAgICAgc2VsZi5odHRwID0gcmVxdWVzdHMuU2Vzc2lvbigpCiAgICAgICAgc2VsZi5odHRwLnRydXN0X2VudiA9IEZhbHNlCiAgICAgICAgc2VsZi5sb2NrID0gdGhyZWFkaW5nLlJMb2NrKCkKICAgICAgICBzZWxmLmJhc2UgPSAnJwogICAgICAgIHNlbGYuc3RhdGUgPSB7fQogICAgICAgIHNlbGYua2V5ID0gTm9uZQogICAgICAgIHNlbGYucHVibGljID0gJycKICAgICAgICBzZWxmLmZpbmdlcnByaW50ID0gJycKICAgICAgICBzZWxmLmNvbW1pdF9mYWlsZWQgPSBGYWxzZQogICAgICAgIHNlbGYuZGlzY292ZXJ5X2NoZWNrZWRfYXQgPSAwCiAgICAgICAgc2VsZi5fbG9hZF9zdGF0ZSgpCgogICAgIyAtLS0tLS0tLS0tIOeKtuaAgSAtLS0tLS0tLS0tCiAgICBkZWYgX2xvYWRfc3RhdGUoc2VsZik6CiAgICAgICAgaWYgb3MucGF0aC5leGlzdHMoc2VsZi5zdGF0ZV9wYXRoKToKICAgICAgICAgICAgdmFsdWUgPSBOb25lCiAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgIHdpdGggb3BlbihzZWxmLnN0YXRlX3BhdGgsICdyJywgZW5jb2Rpbmc9J3V0Zi04JykgYXMgc3RyZWFtOgogICAgICAgICAgICAgICAgICAgIHZhbHVlID0ganNvbi5sb2FkKHN0cmVhbSkKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIHZhbHVlID0gTm9uZSAgICAgICMg5paH5Lu26KKr5oiq5patL+WGmeWdj++8jOaMieaNn+Wdj+WkhOeQhgogICAgICAgICAgICBpZiAobm90IGlzaW5zdGFuY2UodmFsdWUsIGRpY3QpIG9yIG5vdCB2YWx1ZS5nZXQoJ2RldmljZV9pZCcpCiAgICAgICAgICAgICAgICAgICAgb3Igbm90IHZhbHVlLmdldCgncHJpdmF0ZV9wZW0nKSk6CiAgICAgICAgICAgICAgICAjIOeKtuaAgeaNn+Wdj+S8muiuqeivpuaDhemhteavj+asoemDveWksei0pe+8iOmmlumhteacieejgeebmOe8k+WtmOeci+S4jeWHuuadpe+8ieOAggogICAgICAgICAgICAgICAgIyDlpIfku73ljp/ku7blkI7ph43lu7rorr7lpIfouqvku73vvIzkuI3nm7TmjqXmipvplJnljaHmrbvjgIIKICAgICAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgICAgICBvcy5yZXBsYWNlKHNlbGYuc3RhdGVfcGF0aCwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICclcy5jb3JydXB0LSVkJyAlIChzZWxmLnN0YXRlX3BhdGgsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgaW50KHRpbWUudGltZSgpKSkpCiAgICAgICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgICAgIHBhc3MKICAgICAgICAgICAgICAgIHZhbHVlID0gTm9uZQogICAgICAgICAgICBpZiB2YWx1ZSBpcyBOb25lOgogICAgICAgICAgICAgICAga2V5ID0gX0VDQy5nZW5lcmF0ZShjdXJ2ZT0nUC0yNTYnKQogICAgICAgICAgICAgICAgc2VsZi5zdGF0ZSA9IHsnZGV2aWNlX2lkJzogc3RyKHV1aWQudXVpZDQoKSksCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICdwcml2YXRlX3BlbSc6IGtleS5leHBvcnRfa2V5KGZvcm1hdD0nUEVNJyl9CiAgICAgICAgICAgICAgICBzZWxmLl9zYXZlKCkKICAgICAgICAgICAgZWxzZToKICAgICAgICAgICAgICAgIHNlbGYuc3RhdGUgPSB2YWx1ZQogICAgICAgIGVsc2U6CiAgICAgICAgICAgIGtleSA9IF9FQ0MuZ2VuZXJhdGUoY3VydmU9J1AtMjU2JykKICAgICAgICAgICAgc2VsZi5zdGF0ZSA9IHsnZGV2aWNlX2lkJzogc3RyKHV1aWQudXVpZDQoKSksCiAgICAgICAgICAgICAgICAgICAgICAgICAgJ3ByaXZhdGVfcGVtJzoga2V5LmV4cG9ydF9rZXkoZm9ybWF0PSdQRU0nKX0KICAgICAgICAgICAgc2VsZi5fc2F2ZSgpCiAgICAgICAgc2VsZi5rZXkgPSBfRUNDLmltcG9ydF9rZXkoc2VsZi5zdGF0ZVsncHJpdmF0ZV9wZW0nXSkKICAgICAgICBzZWxmLnB1YmxpYyA9IGJhc2U2NC5iNjRlbmNvZGUoCiAgICAgICAgICAgIHNlbGYua2V5LnB1YmxpY19rZXkoKS5leHBvcnRfa2V5KGZvcm1hdD0nREVSJykpLmRlY29kZSgnYXNjaWknKQogICAgICAgIHNlbGYuZmluZ2VycHJpbnQgPSBfcHViX2ZpbmdlcnByaW50KHNlbGYucHVibGljKQogICAgICAgICMgMC4wLjUg6LW3IGRldmljZV9pZCDnlLHlhazpkqXmjIfnurnmtL7nlJ/vvIjmipPljIXlrp7mtYsgenktYW5kLTxmcFs6MTZdPu+8ie+8jAogICAgICAgICMgMC4wLjIg5piv6ZqP5py6IHV1aWTjgILmtL7nlJ/lvI/kv53or4HlkIzkuIDlr4bpkqXlr7nlp4vnu4jlvpfliLDlkIzkuIAgZGV2aWNlX2lk44CCCiAgICAgICAgc2VsZi5zdGF0ZVsnZGV2aWNlX2lkJ10gPSAnenktYW5kLScgKyBzZWxmLmZpbmdlcnByaW50WzoxNl0KICAgICAgICBzZWxmLmJhc2UgPSBfdGV4dChzZWxmLnN0YXRlLmdldCgnYmFzZScpKQoKICAgIGRlZiBfc2F2ZShzZWxmKToKICAgICAgICBfYXRvbWljX3dyaXRlX2pzb24oc2VsZi5zdGF0ZV9wYXRoLCBzZWxmLnN0YXRlKQoKICAgICMgLS0tLS0tLS0tLSDlr4bpkqXmk43kvZwgLS0tLS0tLS0tLQogICAgZGVmIF9zaWduKHNlbGYsIG1lc3NhZ2UpOgogICAgICAgIGRpZ2VzdCA9IF9TSEEyNTYubmV3KG1lc3NhZ2UuZW5jb2RlKCd1dGYtOCcpKQogICAgICAgIHNpZ25hdHVyZSA9IF9EU1MubmV3KHNlbGYua2V5LCAnZmlwcy0xODYtMycsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgZW5jb2Rpbmc9J2RlcicpLnNpZ24oZGlnZXN0KQogICAgICAgIHJldHVybiBiYXNlNjQuYjY0ZW5jb2RlKHNpZ25hdHVyZSkuZGVjb2RlKCdhc2NpaScpCgogICAgZGVmIF9lY2RoKHNlbGYsIHBlZXJfYjY0KToKICAgICAgICBwb2ludCA9IF9FQ0MuaW1wb3J0X2tleShfYjY0X3N0ZF9kZWNvZGUocGVlcl9iNjQpKS5wb2ludFEKICAgICAgICBzaGFyZWRfcG9pbnQgPSBwb2ludCAqIHNlbGYua2V5LmQKICAgICAgICByZXR1cm4gaW50KHNoYXJlZF9wb2ludC54KS50b19ieXRlcygzMiwgJ2JpZycpCgogICAgIyAtLS0tLS0tLS0tIOWfuuehgCBIVFRQIC0tLS0tLS0tLS0KICAgIGRlZiBfaGVhZGVycyhzZWxmKToKICAgICAgICByZXR1cm4geydVc2VyLUFnZW50JzogX1VBLCAnQWNjZXB0JzogJ2FwcGxpY2F0aW9uL2pzb24nLAogICAgICAgICAgICAgICAgJ1gtQXBwLUtleSc6IEFQUF9LRVksICdYLUFwcC1WZXJzaW9uJzogQVBQX1ZFUlNJT04sCiAgICAgICAgICAgICAgICAnWC1BcHAtU2lnbic6IEFQUF9TSUdOQVRVUkUsICdYLVBsYXRmb3JtJzogX1BMQVRGT1JNLAogICAgICAgICAgICAgICAgJ1gtRGV2aWNlLUlkJzogc2VsZi5zdGF0ZVsnZGV2aWNlX2lkJ10sCiAgICAgICAgICAgICAgICAnWC1EZXZpY2UtRnAnOiBzZWxmLmZpbmdlcnByaW50LCAnWC1EZXZpY2UtRnAtVmVyJzogJzMnLAogICAgICAgICAgICAgICAgIyAwLjAuNSDmlrDlop7vvJrorr7lpIfnjq/looMgLyDmnLrlnosgLyDov5DooYzml7blrozmlbTmgKflpLQKICAgICAgICAgICAgICAgICdYLURldmljZS1FbnYnOiAnbicsICdYLURldmljZS1Nb2RlbCc6IF9ERVZJQ0VfTU9ERUwsCiAgICAgICAgICAgICAgICAnWC1aeS1HdWFyZC1WJzogJzEnLAogICAgICAgICAgICAgICAgJ1gtWnktUnVudGltZS1TaWcnOiBBUFBfU0lHTkFUVVJFLAogICAgICAgICAgICAgICAgJ1gtWnktUnVudGltZS1Qcm9vZic6IEFQUF9SVU5USU1FX1BST09GfQoKICAgIGRlZiBfcmF3KHNlbGYsIG1ldGhvZCwgcGF0aCwgYm9keT1Ob25lLCBoZWFkZXJzPU5vbmUsIGZhc3Q9RmFsc2UpOgogICAgICAgIG1lcmdlZCA9IHNlbGYuX2hlYWRlcnMoKQogICAgICAgIGlmIGhlYWRlcnM6CiAgICAgICAgICAgIG1lcmdlZC51cGRhdGUoaGVhZGVycykKICAgICAgICByZXNwb25zZSA9IHNlbGYuaHR0cC5yZXF1ZXN0KAogICAgICAgICAgICBtZXRob2QsIHNlbGYuYmFzZSArIHBhdGgsIGRhdGE9Ym9keSwgaGVhZGVycz1tZXJnZWQsCiAgICAgICAgICAgIHRpbWVvdXQ9X1RJTUVPVVRfRkFTVCBpZiBmYXN0IGVsc2UgX1RJTUVPVVQsCiAgICAgICAgICAgIGFsbG93X3JlZGlyZWN0cz1GYWxzZSkKICAgICAgICBpZiByZXNwb25zZS5zdGF0dXNfY29kZSAhPSAyMDA6CiAgICAgICAgICAgIHJhaXNlIF9Qcm90b0Vycm9yKCdIVFRQICVzJyAlIHJlc3BvbnNlLnN0YXR1c19jb2RlLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICByZXNwb25zZS5zdGF0dXNfY29kZSkKICAgICAgICByZXR1cm4gcmVzcG9uc2UKCiAgICAjIC0tLS0tLS0tLS0g5byV5a+8IC0tLS0tLS0tLS0KICAgIGRlZiBkaXNjb3ZlcihzZWxmLCBmYXN0PUZhbHNlLCBmb3JjZT1GYWxzZSk6CiAgICAgICAgbm93ID0gaW50KHRpbWUudGltZSgpKQogICAgICAgIGlmIChub3QgZm9yY2UgYW5kIHNlbGYuYmFzZQogICAgICAgICAgICAgICAgYW5kIG5vdyAtIHNlbGYuZGlzY292ZXJ5X2NoZWNrZWRfYXQgPCBfVFlQRVNfVFRMKToKICAgICAgICAgICAgcmV0dXJuCiAgICAgICAgcHJldmlvdXMgPSBzZWxmLmJhc2UKICAgICAgICB0aW1lb3V0ID0gX1RJTUVPVVRfRkFTVCBpZiBmYXN0IGVsc2UgKDgsIDE1KQogICAgICAgIGZvciB1cmwgaW4gQk9PVFNUUkFQX1VSTFM6CiAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgIHJlc3BvbnNlID0gc2VsZi5odHRwLmdldCh1cmwsIHRpbWVvdXQ9dGltZW91dCkKICAgICAgICAgICAgICAgIHJlc3BvbnNlLnJhaXNlX2Zvcl9zdGF0dXMoKQogICAgICAgICAgICAgICAgdmFsdWUgPSByZXNwb25zZS50ZXh0LnN0cmlwKCkKICAgICAgICAgICAgICAgIGlmIHZhbHVlLnN0YXJ0c3dpdGgoJ3snKToKICAgICAgICAgICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICAgICAgICAgIGNvbmZpZyA9IGpzb24ubG9hZHModmFsdWUpCiAgICAgICAgICAgICAgICAgICAgZXhjZXB0IChWYWx1ZUVycm9yLCBUeXBlRXJyb3IpOgogICAgICAgICAgICAgICAgICAgICAgICBjb25maWcgPSBOb25lCiAgICAgICAgICAgICAgICAgICAgdmFsdWUgPSAnJwogICAgICAgICAgICAgICAgICAgIGlmIGlzaW5zdGFuY2UoY29uZmlnLCBkaWN0KToKICAgICAgICAgICAgICAgICAgICAgICAgZm9yIGtleSBpbiAoJ2FwaV9iYXNlJywgJ2FwaUJhc2UnLCAnYmFzZScpOgogICAgICAgICAgICAgICAgICAgICAgICAgICAgaWYgX3RleHQoY29uZmlnLmdldChrZXkpKS5zdHJpcCgpOgogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIHZhbHVlID0gX3RleHQoY29uZmlnLmdldChrZXkpKS5zdHJpcCgpCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgYnJlYWsKICAgICAgICAgICAgICAgIHBhcnNlZCA9IHVybHNwbGl0KHZhbHVlKQogICAgICAgICAgICAgICAgaWYgKGxlbih2YWx1ZSkgPiAyMDQ4IG9yIHBhcnNlZC5zY2hlbWUgbm90IGluCiAgICAgICAgICAgICAgICAgICAgICAgICgnaHR0cCcsICdodHRwcycpIG9yIG5vdCBwYXJzZWQuaG9zdG5hbWUKICAgICAgICAgICAgICAgICAgICAgICAgb3IgcGFyc2VkLnF1ZXJ5IG9yIHBhcnNlZC5mcmFnbWVudAogICAgICAgICAgICAgICAgICAgICAgICBvciBwYXJzZWQudXNlcm5hbWUgb3IgcGFyc2VkLnBhc3N3b3JkKToKICAgICAgICAgICAgICAgICAgICBjb250aW51ZQogICAgICAgICAgICAgICAgc2VsZi5iYXNlID0gdmFsdWUucnN0cmlwKCcvJykKICAgICAgICAgICAgICAgIHNlbGYuZGlzY292ZXJ5X2NoZWNrZWRfYXQgPSBub3cKICAgICAgICAgICAgICAgIHNlbGYuc3RhdGVbJ2Jhc2UnXSA9IHNlbGYuYmFzZQogICAgICAgICAgICAgICAgc2VsZi5zdGF0ZVsnYmFzZV9jaGVja2VkX2F0J10gPSBub3cKICAgICAgICAgICAgICAgIHNlbGYuX3NhdmUoKQogICAgICAgICAgICAgICAgcmV0dXJuCiAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICBjb250aW51ZQogICAgICAgIGlmIG5vdCBwcmV2aW91czoKICAgICAgICAgICAgcGFyc2VkID0gdXJsc3BsaXQoREVGQVVMVF9CQVNFKQogICAgICAgICAgICBpZiAocGFyc2VkLnNjaGVtZSBpbiAoJ2h0dHAnLCAnaHR0cHMnKSBhbmQgcGFyc2VkLmhvc3RuYW1lCiAgICAgICAgICAgICAgICAgICAgYW5kIG5vdCBwYXJzZWQucXVlcnkgYW5kIG5vdCBwYXJzZWQuZnJhZ21lbnQKICAgICAgICAgICAgICAgICAgICBhbmQgbm90IHBhcnNlZC51c2VybmFtZSBhbmQgbm90IHBhcnNlZC5wYXNzd29yZCk6CiAgICAgICAgICAgICAgICBzZWxmLmJhc2UgPSBERUZBVUxUX0JBU0UKICAgICAgICAgICAgICAgIHNlbGYuZGlzY292ZXJ5X2NoZWNrZWRfYXQgPSBub3cKICAgICAgICAgICAgICAgIHNlbGYuc3RhdGVbJ2Jhc2UnXSA9IHNlbGYuYmFzZQogICAgICAgICAgICAgICAgc2VsZi5zdGF0ZVsnYmFzZV9jaGVja2VkX2F0J10gPSBub3cKICAgICAgICAgICAgICAgIHNlbGYuX3NhdmUoKQogICAgICAgICAgICAgICAgcmV0dXJuCiAgICAgICAgaWYgcHJldmlvdXM6CiAgICAgICAgICAgIHBhcnNlZCA9IHVybHNwbGl0KHByZXZpb3VzKQogICAgICAgICAgICBpZiAocGFyc2VkLnNjaGVtZSBpbiAoJ2h0dHAnLCAnaHR0cHMnKSBhbmQgcGFyc2VkLmhvc3RuYW1lCiAgICAgICAgICAgICAgICAgICAgYW5kIG5vdCBwYXJzZWQucXVlcnkgYW5kIG5vdCBwYXJzZWQuZnJhZ21lbnQKICAgICAgICAgICAgICAgICAgICBhbmQgbm90IHBhcnNlZC51c2VybmFtZSBhbmQgbm90IHBhcnNlZC5wYXNzd29yZCk6CiAgICAgICAgICAgICAgICBzZWxmLmRpc2NvdmVyeV9jaGVja2VkX2F0ID0gbm93CiAgICAgICAgICAgICAgICByZXR1cm4KICAgICAgICByYWlzZSBfUHJvdG9FcnJvcign5byV5a+85pyN5Yqh5Zmo5pqC5pe25LiN5Y+v6L6+JykKCiAgICAjIC0tLS0tLS0tLS0g5Lya6K+d5rOo5YaMIC8g57ut5pyfIC0tLS0tLS0tLS0KICAgIGRlZiBlbnN1cmVfc2Vzc2lvbihzZWxmLCBmYXN0PUZhbHNlKToKICAgICAgICB3aXRoIHNlbGYubG9jazoKICAgICAgICAgICAgc2VsZi5fbG9hZF9zdGF0ZSgpCiAgICAgICAgICAgICMgcmVuZXdhbF9wZW5kaW5nIOaYr+aMgeS5heWMluagh+iusO+8muS4iuasoeiuvuWkh+aPkOS6pOS4reaWreS8muaKiuWug+eVmeWcqOaWh+S7tumHjO+8jAogICAgICAgICAgICAjIOS5i+WQjuavj+S4quivt+axgumDveaKm+OAjOW+heehruiupOOAje+8jOmHjeWQr+S5n+ino+S4jeW8gOOAgui2hei/hyAxODAg56eS5Yik5a6a5Li65q6L5qCHCiAgICAgICAgICAgICMg55u05o6l5Lii5byD6YeN5p2l77yM6YG/5YWN5pW05Liq5rqQ5rC45LmF5LiN5Y+v55So44CCCiAgICAgICAgICAgIHBlbmRpbmcgPSBzZWxmLnN0YXRlLmdldCgncmVuZXdhbF9wZW5kaW5nJykKICAgICAgICAgICAgaWYgcGVuZGluZzoKICAgICAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgICAgICBzdGFsZSA9IGludCh0aW1lLnRpbWUoKSkgLSBpbnQocGVuZGluZykgPiAxODAKICAgICAgICAgICAgICAgIGV4Y2VwdCAoVHlwZUVycm9yLCBWYWx1ZUVycm9yKToKICAgICAgICAgICAgICAgICAgICBzdGFsZSA9IFRydWUKICAgICAgICAgICAgICAgIGlmIHN0YWxlOgogICAgICAgICAgICAgICAgICAgIHNlbGYuc3RhdGUucG9wKCdyZW5ld2FsX3BlbmRpbmcnLCBOb25lKQogICAgICAgICAgICAgICAgICAgIHNlbGYuc3RhdGUucG9wKCdzZXNzaW9uJywgTm9uZSkKICAgICAgICAgICAgICAgICAgICBzZWxmLnN0YXRlLnBvcCgnc2Vzc2lvbl9iaW5kaW5nJywgTm9uZSkKICAgICAgICAgICAgICAgICAgICBzZWxmLmNvbW1pdF9mYWlsZWQgPSBGYWxzZQogICAgICAgICAgICAgICAgICAgIHNlbGYuX3NhdmUoKQogICAgICAgICAgICBpZiBzZWxmLmNvbW1pdF9mYWlsZWQgb3Igc2VsZi5zdGF0ZS5nZXQoJ3JlbmV3YWxfcGVuZGluZycpOgogICAgICAgICAgICAgICAgcmFpc2UgX1Byb3RvRXJyb3IoJ+iuvuWkh+S8muivneaPkOS6pOe7k+aenOW+heehruiupCcpCiAgICAgICAgICAgIHNlbGYuZGlzY292ZXIoZmFzdD1mYXN0KQogICAgICAgICAgICBwcmV2aW91cyA9IHNlbGYuc3RhdGUuZ2V0KCdzZXNzaW9uJykgb3Ige30KICAgICAgICAgICAgYmluZGluZyA9IHsnYXBwX2tleSc6IEFQUF9LRVksICdhcHBfdmVyc2lvbic6IEFQUF9WRVJTSU9OLAogICAgICAgICAgICAgICAgICAgICAgICdhcHBfc2lnbmF0dXJlJzogQVBQX1NJR05BVFVSRSwgJ2Jhc2UnOiBzZWxmLmJhc2V9CiAgICAgICAgICAgIHNhdmVkX2JpbmRpbmcgPSBzZWxmLnN0YXRlLmdldCgnc2Vzc2lvbl9iaW5kaW5nJykKICAgICAgICAgICAgaWYgKGlzaW5zdGFuY2Uoc2F2ZWRfYmluZGluZywgZGljdCkKICAgICAgICAgICAgICAgICAgICBhbmQgc2F2ZWRfYmluZGluZy5nZXQoJ2FwcF9rZXknKSAhPSBBUFBfS0VZKToKICAgICAgICAgICAgICAgICMg5bqU55So5pu05paw5o2i5LqGIGFwcF9rZXnvvJrkuKLlvIPml6fkvJror53nu5HlrprvvIzph43mlrDms6jlhozorr7lpIcKICAgICAgICAgICAgICAgIHNlbGYuc3RhdGUucG9wKCdzZXNzaW9uJywgTm9uZSkKICAgICAgICAgICAgICAgIHNlbGYuc3RhdGUucG9wKCdzZXNzaW9uX2JpbmRpbmcnLCBOb25lKQogICAgICAgICAgICAgICAgc2VsZi5zdGF0ZS5wb3AoJ3JlbmV3YWxfcGVuZGluZycsIE5vbmUpCiAgICAgICAgICAgICAgICBzZWxmLl9zYXZlKCkKICAgICAgICAgICAgaWYgKHNhdmVkX2JpbmRpbmcgPT0gYmluZGluZyBhbmQgcHJldmlvdXMuZ2V0KCd0b2tlbicpCiAgICAgICAgICAgICAgICAgICAgYW5kIG1pbihfbnVtYmVyKHByZXZpb3VzLmdldCgna2V4cCcpKSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgIF9udW1iZXIocHJldmlvdXMuZ2V0KCdleHAnKSkpCiAgICAgICAgICAgICAgICAgICAgPiBpbnQodGltZS50aW1lKCkpICsgMzApOgogICAgICAgICAgICAgICAgcmV0dXJuIHByZXZpb3VzCiAgICAgICAgICAgIGNoYWxsZW5nZV9yZXNwID0gc2VsZi5fcmF3KCdHRVQnLCAnL2FwaS92MS9zZWN1cml0eS9hdHRlc3QnLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBmYXN0PWZhc3QpLmpzb24oKQogICAgICAgICAgICBpZiBjaGFsbGVuZ2VfcmVzcC5nZXQoJ2NvZGUnKSAhPSAwOgogICAgICAgICAgICAgICAgcmFpc2UgX1Byb3RvRXJyb3IoY2hhbGxlbmdlX3Jlc3AuZ2V0KCdtc2cnKQogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgb3IgJ+iuvuWkh+aMkeaImOWksei0pScsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBjaGFsbGVuZ2VfcmVzcC5nZXQoJ2NvZGUnKSkKICAgICAgICAgICAgY2hhbGxlbmdlID0gY2hhbGxlbmdlX3Jlc3AuZ2V0KCdkYXRhJykgb3Ige30KICAgICAgICAgICAgaWYgY2hhbGxlbmdlLmdldCgncmVxdWlyZWQnKSBhbmQgY2hhbGxlbmdlLmdldCgnbW9kZScpICE9ICdzb2Z0JzoKICAgICAgICAgICAgICAgIHJhaXNlIF9Qcm90b0Vycm9yKCfmnI3liqHlmajopoHmsYLljp8gQVBQIOeahOiuvuWkh+ivgeaYjicpCiAgICAgICAgICAgIHRpbWVzdGFtcCA9IGludCh0aW1lLnRpbWUoKSkKICAgICAgICAgICAgbm9uY2UgPSBfbm9uY2VfaGV4KCkKICAgICAgICAgICAgbWVzc2FnZSA9ICdcbicuam9pbigoJ3p5LWRldmljZS1yZWctdjEnLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBzZWxmLnN0YXRlWydkZXZpY2VfaWQnXSwgX1BMQVRGT1JNLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBBUFBfVkVSU0lPTiwgc2VsZi5wdWJsaWMsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIHN0cih0aW1lc3RhbXApLCBub25jZSkpCiAgICAgICAgICAgIHBheWxvYWQgPSB7J2RldmljZV9pZCc6IHNlbGYuc3RhdGVbJ2RldmljZV9pZCddLAogICAgICAgICAgICAgICAgICAgICAgICdwbGF0Zm9ybSc6IF9QTEFURk9STSwgJ2FwcF92ZXJzaW9uJzogQVBQX1ZFUlNJT04sCiAgICAgICAgICAgICAgICAgICAgICAgJ3B1YmxpY19rZXknOiBzZWxmLnB1YmxpYywKICAgICAgICAgICAgICAgICAgICAgICAncHJvb2YnOiBzZWxmLl9zaWduKG1lc3NhZ2UpLCAndHMnOiB0aW1lc3RhbXAsCiAgICAgICAgICAgICAgICAgICAgICAgJ25vbmNlJzogbm9uY2UsICdrcm90JzogMn0KICAgICAgICAgICAgaWYgcHJldmlvdXMuZ2V0KCd0b2tlbicpOgogICAgICAgICAgICAgICAgcGF5bG9hZFsncmVuZXdfdG9rZW4nXSA9IHByZXZpb3VzWyd0b2tlbiddCiAgICAgICAgICAgICAgICBpZiBwcmV2aW91cy5nZXQoJ3Jvb3QnKToKICAgICAgICAgICAgICAgICAgICBwYXlsb2FkWydyb3RfcHJvb2YnXSA9IGhtYWMubmV3KAogICAgICAgICAgICAgICAgICAgICAgICBieXRlcy5mcm9taGV4KHByZXZpb3VzWydyb290J10pLCBiJ3p5LXJvdC12MScsCiAgICAgICAgICAgICAgICAgICAgICAgIGhhc2hsaWIuc2hhMjU2KS5oZXhkaWdlc3QoKQogICAgICAgICAgICBzZWxmLnN0YXRlWydyZW5ld2FsX3BlbmRpbmcnXSA9IHRpbWVzdGFtcAogICAgICAgICAgICBzZWxmLl9zYXZlKCkKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgcmVzcG9uc2UgPSBzZWxmLl9yYXcoCiAgICAgICAgICAgICAgICAgICAgJ1BPU1QnLCAnL2FwaS92MS9zZWN1cml0eS9kZXZpY2UnLAogICAgICAgICAgICAgICAgICAgIGJvZHk9X2pzb25fYnl0ZXMocGF5bG9hZCksCiAgICAgICAgICAgICAgICAgICAgaGVhZGVycz17J0NvbnRlbnQtVHlwZSc6ICdhcHBsaWNhdGlvbi9qc29uJ30sCiAgICAgICAgICAgICAgICAgICAgZmFzdD1mYXN0KS5qc29uKCkKICAgICAgICAgICAgICAgIHNlc3Npb24gPSBfZmluaXNoX2Vucm9sbG1lbnQocmVzcG9uc2UsIHNlbGYucHVibGljLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBzZWxmLnN0YXRlWydkZXZpY2VfaWQnXSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgc2VsZi5fZWNkaCkKICAgICAgICAgICAgICAgIHNlc3Npb25bJ3Jvb3QnXSA9IHNlc3Npb25bJ3Jvb3QnXS5oZXgoKQogICAgICAgICAgICAgICAgc2VsZi5zdGF0ZVsnc2Vzc2lvbiddID0gc2Vzc2lvbgogICAgICAgICAgICAgICAgc2VsZi5zdGF0ZVsnc2Vzc2lvbl9iaW5kaW5nJ10gPSBiaW5kaW5nCiAgICAgICAgICAgICAgICBzZWxmLnN0YXRlLnBvcCgncmVuZXdhbF9wZW5kaW5nJywgTm9uZSkKICAgICAgICAgICAgICAgIHNlbGYuX3NhdmUoKQogICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgc2VsZi5jb21taXRfZmFpbGVkID0gVHJ1ZQogICAgICAgICAgICAgICAgc2VsZi5zdGF0ZVsnc2Vzc2lvbiddID0gcHJldmlvdXMKICAgICAgICAgICAgICAgIHNlbGYuc3RhdGVbJ3JlbmV3YWxfcGVuZGluZyddID0gdGltZXN0YW1wCiAgICAgICAgICAgICAgICByYWlzZQogICAgICAgICAgICByZXR1cm4gc2Vzc2lvbgoKICAgICMgLS0tLS0tLS0tLSDliqDlr4bpmqfpgZMgLS0tLS0tLS0tLQogICAgZGVmIHJlcXVlc3Qoc2VsZiwgcGF0aCwgcXVlcnk9Tm9uZSwgYmVhcmVyPU5vbmUsIGZhc3Q9RmFsc2UpOgogICAgICAgIHRyeToKICAgICAgICAgICAgcmV0dXJuIHNlbGYuX3R1bm5lbF9yZXF1ZXN0KHBhdGgsIHF1ZXJ5LCBiZWFyZXIsIGZhc3QpCiAgICAgICAgZXhjZXB0IF9Qcm90b0Vycm9yIGFzIGVycm9yOgogICAgICAgICAgICBpZiBub3QgX2lzX3Nlc3Npb25fZXhwaXJlZChlcnJvcik6CiAgICAgICAgICAgICAgICByYWlzZQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICMg6L+e5o6l5bGC5aSx6LSl77yIYmFzZSDmjILkuoYgLyDnvZHnu5zmipbliqjvvInvvJrlvLrliLbph43mjqLlvJXlr7zlnLDlnYDlho3or5XkuIDmrKHvvIwKICAgICAgICAgICAgIyDlkKbliJnor6bmg4XpobXmr4/mrKHpg73opoHnrYnmu6HotoXml7bmiY3miqXjgIzor7fmsYLlpLHotKXjgI3jgIIKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgd2l0aCBzZWxmLmxvY2s6CiAgICAgICAgICAgICAgICAgICAgc2VsZi5kaXNjb3ZlcnlfY2hlY2tlZF9hdCA9IDAKICAgICAgICAgICAgICAgICAgICBzZWxmLmJhc2UgPSAnJwogICAgICAgICAgICAgICAgc2VsZi5kaXNjb3ZlcihmYXN0PWZhc3QsIGZvcmNlPVRydWUpCiAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICBwYXNzCiAgICAgICAgICAgIHJldHVybiBzZWxmLl90dW5uZWxfcmVxdWVzdChwYXRoLCBxdWVyeSwgYmVhcmVyLCBmYXN0KQogICAgICAgIHdpdGggc2VsZi5sb2NrOgogICAgICAgICAgICBzZWxmLnN0YXRlLnBvcCgnc2Vzc2lvbicsIE5vbmUpCiAgICAgICAgICAgIHNlbGYuc3RhdGUucG9wKCdzZXNzaW9uX2JpbmRpbmcnLCBOb25lKQogICAgICAgICAgICBzZWxmLnN0YXRlLnBvcCgncmVuZXdhbF9wZW5kaW5nJywgTm9uZSkKICAgICAgICAgICAgc2VsZi5fc2F2ZSgpCiAgICAgICAgcmV0dXJuIHNlbGYuX3R1bm5lbF9yZXF1ZXN0KHBhdGgsIHF1ZXJ5LCBiZWFyZXIsIGZhc3QpCgogICAgZGVmIF90dW5uZWxfcmVxdWVzdChzZWxmLCBwYXRoLCBxdWVyeT1Ob25lLCBiZWFyZXI9Tm9uZSwgZmFzdD1GYWxzZSk6CiAgICAgICAgd2l0aCBzZWxmLmxvY2s6CiAgICAgICAgICAgIHN0b3JlZCA9IHNlbGYuZW5zdXJlX3Nlc3Npb24oZmFzdD1mYXN0KQogICAgICAgICAgICBzZXNzaW9uID0gZGljdChzdG9yZWQpCiAgICAgICAgICAgIHNlc3Npb25bJ3Jvb3QnXSA9IGJ5dGVzLmZyb21oZXgoc3RvcmVkWydyb290J10pCiAgICAgICAgICAgIHZlcnNpb24gPSBfbmVnb3RpYXRlZF9rZGYoc2Vzc2lvbikKICAgICAgICAgICAgaWYgKHNlc3Npb24uZ2V0KCdtb2RlJykgIT0gJ2FlcycKICAgICAgICAgICAgICAgICAgICBvciBub3Qgc2Vzc2lvbi5nZXQoJ2NyeXB0b19vbicpCiAgICAgICAgICAgICAgICAgICAgb3Igbm90IHNlc3Npb24uZ2V0KCdyZXEnKSk6CiAgICAgICAgICAgICAgICByYWlzZSBfUHJvdG9FcnJvcign5pyN5Yqh5Zmo5Yqg5a+G5qih5byP5LiN5Y+X5pSv5oyBJykKICAgICAgICAgICAgcGF5bG9hZCA9IF90dW5uZWxfcGF5bG9hZCgnR0VUJywgcGF0aCwgcXVlcnk9cXVlcnksCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgYmVhcmVyPWJlYXJlcikKICAgICAgICAgICAgcmVxX2tleSA9IF9wdXJwb3NlX2tleShzZXNzaW9uWydyb290J10sICdyZXEnLCB2ZXJzaW9uLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIHNlc3Npb24uZ2V0KCdraWQnLCAnJykpCiAgICAgICAgICAgIGJvZHkgPSBfZnJhbWVfZW5jcnlwdChfanNvbl9ieXRlcyhwYXlsb2FkKSwgcmVxX2tleSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIHNlc3Npb25bJ2FsaWFzJ10pCiAgICAgICAgICAgIGhlYWRlcnMgPSBzZWxmLl9zaWduZWRfaGVhZGVycyhzZXNzaW9uLCB2ZXJzaW9uLCBib2R5LAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgZmFzdD1mYXN0KQogICAgICAgICAgICByZXNwb25zZSA9IHNlbGYuX3JhdygnUE9TVCcsICcvYXBpL3YxL3p5JywgYm9keT1ib2R5LAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBoZWFkZXJzPWhlYWRlcnMsIGZhc3Q9ZmFzdCkKICAgICAgICAgICAgcGxhaW4gPSBzZWxmLl9kZWNyeXB0X3Jlc3BvbnNlKHNlc3Npb24sIHZlcnNpb24sIHJlc3BvbnNlKQogICAgICAgICAgICByZXR1cm4gc2VsZi5fdW53cmFwKHBsYWluKQoKICAgIGRlZiBfc2lnbmVkX2hlYWRlcnMoc2VsZiwgc2Vzc2lvbiwgdmVyc2lvbiwgYm9keSwgZmFzdD1GYWxzZSk6CiAgICAgICAgaGVhZGVycyA9IHNlbGYuX2hlYWRlcnMoKQogICAgICAgIHRzID0gaW50KHRpbWUudGltZSgpKQogICAgICAgIGRldmljZV9ub25jZSA9IF9ub25jZV9oZXgoKQogICAgICAgIGFwcF9ub25jZSA9IF9ub25jZV9oZXgoKQogICAgICAgIGNhbm9uaWNhbCA9IF92M19tZXNzYWdlKAogICAgICAgICAgICAnUE9TVCcsICcvYXBpL3YxL3p5JywgdHMsIGRldmljZV9ub25jZSwgYm9keSwKICAgICAgICAgICAgaGVhZGVyc1snWC1BcHAtS2V5J10sIGhlYWRlcnNbJ1gtRGV2aWNlLUlkJ10sIF9QTEFURk9STSwKICAgICAgICAgICAgQVBQX1ZFUlNJT04sIF9ERVZJQ0VfRU5WLCBzZWxmLmZpbmdlcnByaW50LCAnJywgc2Vzc2lvblsndG9rZW4nXSkKICAgICAgICBoZWFkZXJzWydYLVNpZ24tViddID0gJzMnCiAgICAgICAgaGVhZGVyc1snWC1EZXZpY2UtVG9rZW4nXSA9IHNlc3Npb25bJ3Rva2VuJ10KICAgICAgICBoZWFkZXJzWydYLURldmljZS1UcyddID0gc3RyKHRzKQogICAgICAgIGhlYWRlcnNbJ1gtRGV2aWNlLU5vbmNlJ10gPSBkZXZpY2Vfbm9uY2UKICAgICAgICBoZWFkZXJzWydYLURldmljZS1TaWcnXSA9IHNlbGYuX3NpZ24oY2Fub25pY2FsKQogICAgICAgIGlmIHZlcnNpb246CiAgICAgICAgICAgIGhlYWRlcnNbJ1gtWnktS2RmJ10gPSBzdHIodmVyc2lvbikKICAgICAgICBpZiBzZXNzaW9uLmdldCgnY3J5cHRvX29uJyk6CiAgICAgICAgICAgIGhkcl9rZXkgPSBfcHVycG9zZV9rZXkoc2Vzc2lvblsncm9vdCddLCAnaGRyJywgdmVyc2lvbiwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBzZXNzaW9uLmdldCgna2lkJywgJycpKQogICAgICAgICAgICBoZWFkZXJzWydYLVp5LUFwcCddID0gX3p5X2FwcF9oZWFkZXIoCiAgICAgICAgICAgICAgICBoZHJfa2V5LCBzZXNzaW9uWydhbGlhcyddLCBoZWFkZXJzWydYLURldmljZS1JZCddLAogICAgICAgICAgICAgICAgJ1BPU1QnLCAnL2FwaS92MS96eScsIHRzLCBhcHBfbm9uY2UsIGJvZHkpCiAgICAgICAgaWYgc2Vzc2lvbi5nZXQoJ2NyeXB0b19vbicpIGFuZCBzZXNzaW9uLmdldCgncmVxJyk6CiAgICAgICAgICAgIGhlYWRlcnNbJ0NvbnRlbnQtVHlwZSddID0gJ2FwcGxpY2F0aW9uL29jdGV0LXN0cmVhbScKICAgICAgICAgICAgaGVhZGVyc1snWC1aeS1FbmMnXSA9IHNlc3Npb25bJ21vZGUnXQogICAgICAgIHJldHVybiBoZWFkZXJzCgogICAgZGVmIF9kZWNyeXB0X3Jlc3BvbnNlKHNlbGYsIHNlc3Npb24sIHZlcnNpb24sIHJlc3BvbnNlKToKICAgICAgICBjb250ZW50ID0gcmVzcG9uc2UuY29udGVudAogICAgICAgIHJlc3Bfa2V5ID0gX3B1cnBvc2Vfa2V5KHNlc3Npb25bJ3Jvb3QnXSwgJ3Jlc3AnLCB2ZXJzaW9uLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIHNlc3Npb24uZ2V0KCdraWQnLCAnJykpCiAgICAgICAgaWYgY29udGVudC5zdGFydHN3aXRoKGInWllCMScpOgogICAgICAgICAgICByZXR1cm4gX2Jpbl9kZWNyeXB0KGNvbnRlbnQsIHJlc3Bfa2V5LCBzZXNzaW9uWydhbGlhcyddKQogICAgICAgIGlmIGNvbnRlbnQuc3RhcnRzd2l0aChiJ1pLMS4nKToKICAgICAgICAgICAgcmV0dXJuIF9mcmFtZV9kZWNyeXB0KGNvbnRlbnQsIHJlc3Bfa2V5LCBzZXNzaW9uWydhbGlhcyddKQogICAgICAgIGlmIHJlc3BvbnNlLmhlYWRlcnMuZ2V0KCdYLVp5LUVuYycpOgogICAgICAgICAgICByYWlzZSBfUHJvdG9FcnJvcign5peg5rOV6K+G5Yir5pyN5Yqh5Zmo5Yqg5a+G5ZON5bqUJykKICAgICAgICByZXR1cm4gY29udGVudAoKICAgIEBzdGF0aWNtZXRob2QKICAgIGRlZiBfdW53cmFwKHBsYWluKToKICAgICAgICByZXN1bHQgPSBqc29uLmxvYWRzKHBsYWluKQogICAgICAgIF9jaGVja19jb2RlKHJlc3VsdCkKICAgICAgICBlbnZlbG9wZSA9IHJlc3VsdC5nZXQoJ2RhdGEnKQogICAgICAgIGlmIChub3QgaXNpbnN0YW5jZShlbnZlbG9wZSwgZGljdCkKICAgICAgICAgICAgICAgIG9yIG5vdCBhbGwoayBpbiBlbnZlbG9wZSBmb3IgayBpbiAoJ3MnLCAnYicpKSk6CiAgICAgICAgICAgIHJhaXNlIF9Qcm90b0Vycm9yKCfmjqXlj6Pkv6HlsIHmoLzlvI/plJnor68nKQogICAgICAgIGlmIF9udW1iZXIoZW52ZWxvcGVbJ3MnXSkgIT0gMjAwOgogICAgICAgICAgICByYWlzZSBfUHJvdG9FcnJvcign5o6l5Y+jIEhUVFAgJXMnICUgZW52ZWxvcGVbJ3MnXSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgX251bWJlcihlbnZlbG9wZVsncyddKSkKICAgICAgICBpbm5lciA9IGpzb24ubG9hZHMoX2I2NF9zdGRfZGVjb2RlKGVudmVsb3BlWydiJ10pKQogICAgICAgIF9jaGVja19jb2RlKGlubmVyKQogICAgICAgIHJldHVybiBpbm5lci5nZXQoJ2RhdGEnKQoKICAgIGRlZiBjbG9zZShzZWxmKToKICAgICAgICB0cnk6CiAgICAgICAgICAgIHNlbGYuaHR0cC5jbG9zZSgpCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgcGFzcwoKCmRlZiBfaXNfc2Vzc2lvbl9leHBpcmVkKGVycm9yKToKICAgIHRleHQgPSBfdGV4dChlcnJvci5hcmdzWzBdKSBpZiBnZXRhdHRyKGVycm9yLCAnYXJncycsIE5vbmUpIGVsc2UgJycKICAgIHJldHVybiAn5Lya6K+d5a+G6ZKl5bey6L+H5pyfJyBpbiB0ZXh0IG9yICfkvJror53lt7Lov4fmnJ8nIGluIHRleHQKCgpkZWYgX2NoZWNrX2NvZGUocmVzdWx0KToKICAgIGlmIG5vdCBpc2luc3RhbmNlKHJlc3VsdCwgZGljdCkgb3IgcmVzdWx0LmdldCgnY29kZScpICE9IDA6CiAgICAgICAgbXNnID0gcmVzdWx0LmdldCgnbXNnJykgaWYgaXNpbnN0YW5jZShyZXN1bHQsIGRpY3QpIGVsc2UgTm9uZQogICAgICAgIGNvZGUgPSByZXN1bHQuZ2V0KCdjb2RlJykgaWYgaXNpbnN0YW5jZShyZXN1bHQsIGRpY3QpIGVsc2UgMAogICAgICAgIHJhaXNlIF9Qcm90b0Vycm9yKG1zZyBvciAn5pyN5Yqh5Zmo6L+U5Zue6ZSZ6K+vJywgY29kZSkKCgojID09PT09PT09PT09PT09PT09PT09IOaVsOaNruaVtOW9oiA9PT09PT09PT09PT09PT09PT09PQoKZGVmIF9sYWJlbCh2YWx1ZSk6CiAgICByZXR1cm4gX3RleHQodmFsdWUpLnJlcGxhY2UoJyQnLCAn77yEJykucmVwbGFjZSgnIycsICfvvIMnKQoKCmRlZiBfdm9kX2l0ZW0odmFsdWUsIGJhc2U9JycpOgogICAgaWYgbm90IGlzaW5zdGFuY2UodmFsdWUsIGRpY3QpIG9yIG5vdCB2YWx1ZS5nZXQoJ2lkJyk6CiAgICAgICAgcmV0dXJuIE5vbmUKICAgIHBpY3R1cmUgPSBfdGV4dCh2YWx1ZS5nZXQoJ3BpYycpKQogICAgIyAwLjAuNSDmlrDlop4gYmFkZ2Ug5a2X5q6177yI5aaCICc0SyfvvInjgILmnI3liqHnq6/kuI3miorlroPng6flnKjlm77kuIrvvIwKICAgICMg5omA5Lul5Zyo6KeS5qCH5L2N572u5ou85Ye65p2l77yM5ZCm5YiZ5YiX6KGo6aG155yL5LiN5Ye65piv5LiN5pivIDRLIOeJh+a6kOOAggogICAgYmFkZ2UgPSBfdGV4dCh2YWx1ZS5nZXQoJ2JhZGdlJykpLnN0cmlwKCkKICAgIHJlbWFya3MgPSBfdGV4dCh2YWx1ZS5nZXQoJ3JlbWFya3MnKSkKICAgIGlmIGJhZGdlIGFuZCBiYWRnZSBub3QgaW4gcmVtYXJrczoKICAgICAgICByZW1hcmtzID0gKGJhZGdlICsgJ8K3JyArIHJlbWFya3MpIGlmIHJlbWFya3MgZWxzZSBiYWRnZQogICAgcmV0dXJuIHsndm9kX2lkJzogX3RleHQodmFsdWVbJ2lkJ10pLAogICAgICAgICAgICAndm9kX25hbWUnOiBfdGV4dCh2YWx1ZS5nZXQoJ25hbWUnKSksCiAgICAgICAgICAgICd2b2RfcGljJzogdXJsam9pbihiYXNlLCBwaWN0dXJlKSBpZiBwaWN0dXJlIGVsc2UgJycsCiAgICAgICAgICAgICd2b2RfcmVtYXJrcyc6IHJlbWFya3MsCiAgICAgICAgICAgICd2b2RfeWVhcic6IF90ZXh0KHZhbHVlLmdldCgneWVhcicpKSwKICAgICAgICAgICAgJ3ZvZF9hcmVhJzogX3RleHQodmFsdWUuZ2V0KCdhcmVhJykpLAogICAgICAgICAgICAndm9kX3Njb3JlJzogX3RleHQodmFsdWUuZ2V0KCdzY29yZScpCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBvciB2YWx1ZS5nZXQoJ2RvdWJhbl9zY29yZScpKSwKICAgICAgICAgICAgJ3R5cGVfbmFtZSc6IF90ZXh0KHZhbHVlLmdldCgnY2xhc3MnKSl9CgoKZGVmIF92b2RfaXRlbXModmFsdWVzLCBiYXNlPScnKToKICAgIHJldHVybiBbZW50cnkgZm9yIGVudHJ5IGluCiAgICAgICAgICAgIChfdm9kX2l0ZW0odiwgYmFzZSkgZm9yIHYgaW4KICAgICAgICAgICAgICh2YWx1ZXMgaWYgaXNpbnN0YW5jZSh2YWx1ZXMsIGxpc3QpIGVsc2UgW10pKSBpZiBlbnRyeV0KCgpfTElWRV9OQU1FID0gJ+ebtOaSrScKX0xJVkVfVEFHID0gJ2xpdmUnCl9MSVZFX1RUTCA9IDMwMApfTElWRV9CVUNLRVRTID0gKCgnX19sdl9jY3R2X18nLCAn5aSu6KeGJywgJ2NjdHYnKSwKICAgICAgICAgICAgICAgICAoJ19fbHZfc2F0X18nLCAn5Y2r6KeGJywgJ3NhdCcpLAogICAgICAgICAgICAgICAgICgnX19sdl9sb2NhbF9fJywgJ+WcsOaWueWPsCcsICdsb2NhbCcpKQoKCmRlZiBfbGl2ZV9idWNrZXQobmFtZSk6CiAgICB0ZXh0ID0gX3RleHQobmFtZSkKICAgIHVwcGVyID0gdGV4dC51cHBlcigpCiAgICBpZiB1cHBlci5zdGFydHN3aXRoKCdDQ1RWJykgb3IgdXBwZXIuc3RhcnRzd2l0aCgnQ0dUTicpIFwKICAgICAgICAgICAgb3IgJ+WkruinhicgaW4gdGV4dDoKICAgICAgICByZXR1cm4gJ2NjdHYnCiAgICBpZiAn5Y2r6KeGJyBpbiB0ZXh0OgogICAgICAgIHJldHVybiAnc2F0JwogICAgcmV0dXJuICdsb2NhbCcKCgpkZWYgX3dpdGhfbGl2ZShjbGFzc2VzKToKICAgIHJvd3MgPSBsaXN0KGNsYXNzZXMgb3IgW10pCiAgICBoYXZlID0gc2V0KF90ZXh0KHIuZ2V0KCd0eXBlX2lkJykpIGZvciByIGluIHJvd3MpCiAgICBmb3IgdGlkLCB0bmFtZSwgX2J1Y2tldCBpbiBfTElWRV9CVUNLRVRTOgogICAgICAgIGlmIHRpZCBub3QgaW4gaGF2ZToKICAgICAgICAgICAgcm93cy5hcHBlbmQoeyd0eXBlX2lkJzogdGlkLCAndHlwZV9uYW1lJzogdG5hbWV9KQogICAgcmV0dXJuIHJvd3MKCgpkZWYgX251bWVyaWNfY2xhc3NlcyhjbGFzc2VzKToKICAgIHJldHVybiBbciBmb3IgciBpbiAoY2xhc3NlcyBvciBbXSkKICAgICAgICAgICAgaWYgX3RleHQoci5nZXQoJ3R5cGVfaWQnKSkuaXNkaWdpdCgpXQoKCmRlZiBfaXNfbGl2ZV9pZCh2YWx1ZSk6CiAgICB0ZXh0ID0gX3RleHQodmFsdWUpCiAgICByZXR1cm4gdGV4dC5zdGFydHN3aXRoKF9MSVZFX1RBRykgYW5kIHRleHRbbGVuKF9MSVZFX1RBRyk6XS5pc2RpZ2l0KCkKCgpkZWYgX2xpdmVfY2lkKHZhbHVlKToKICAgIHJldHVybiBpbnQoX3RleHQodmFsdWUpW2xlbihfTElWRV9UQUcpOl0pCgoKZGVmIF9mbGF0dGVuX2NhdGVnb3JpZXModmFsdWVzKToKICAgIHJlc3VsdCwgc2VlbiA9IFtdLCBzZXQoKQoKICAgIGRlZiB2aXNpdChyb3dzKToKICAgICAgICBmb3Igcm93IGluIHJvd3MgaWYgaXNpbnN0YW5jZShyb3dzLCBsaXN0KSBlbHNlIFtdOgogICAgICAgICAgICBpZiBub3QgaXNpbnN0YW5jZShyb3csIGRpY3QpOgogICAgICAgICAgICAgICAgY29udGludWUKICAgICAgICAgICAga2V5ID0gX3RleHQocm93LmdldCgnaWQnKSkKICAgICAgICAgICAgaWYga2V5IGFuZCBrZXkgbm90IGluIHNlZW46CiAgICAgICAgICAgICAgICBzZWVuLmFkZChrZXkpCiAgICAgICAgICAgICAgICByZXN1bHQuYXBwZW5kKHsndHlwZV9pZCc6IGtleSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICd0eXBlX25hbWUnOiBfdGV4dChyb3cuZ2V0KCduYW1lJykpfSkKICAgICAgICAgICAgdmlzaXQocm93LmdldCgnY2hpbGRyZW4nKSkKCiAgICB2aXNpdCh2YWx1ZXMpCiAgICByZXR1cm4gcmVzdWx0CgoKZGVmIF9ob21lX2xpc3QoZGF0YSwgYmFzZT0nJyk6CiAgICBvdXQsIHNlZW4gPSBbXSwgc2V0KCkKICAgIHNlY3Rpb25zID0gZGF0YS5nZXQoJ3NlY3Rpb25zJykgaWYgaXNpbnN0YW5jZShkYXRhLCBkaWN0KSBlbHNlIE5vbmUKICAgIGZvciBzZWN0aW9uIGluIHNlY3Rpb25zIGlmIGlzaW5zdGFuY2Uoc2VjdGlvbnMsIGxpc3QpIGVsc2UgW106CiAgICAgICAgaWYgbm90IGlzaW5zdGFuY2Uoc2VjdGlvbiwgZGljdCk6CiAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgZm9yIGVudHJ5IGluIF92b2RfaXRlbXMoc2VjdGlvbi5nZXQoJ2l0ZW1zJyksIGJhc2UpOgogICAgICAgICAgICBpZiBlbnRyeVsndm9kX2lkJ10gbm90IGluIHNlZW46CiAgICAgICAgICAgICAgICBzZWVuLmFkZChlbnRyeVsndm9kX2lkJ10pCiAgICAgICAgICAgICAgICBvdXQuYXBwZW5kKGVudHJ5KQogICAgcmV0dXJuIG91dAoKCmRlZiBfcGFja19lcGlzb2RlKHZvZF9pZCwgZ3JvdXAsIGVwaXNvZGUpOgogICAgcmF3ID0ganNvbi5kdW1wcyhbX251bWJlcih2b2RfaWQpLCBfbnVtYmVyKGdyb3VwKSwKICAgICAgICAgICAgICAgICAgICAgIF9udW1iZXIoZXBpc29kZSldLAogICAgICAgICAgICAgICAgICAgICBzZXBhcmF0b3JzPSgnLCcsICc6JykpLmVuY29kZSgndXRmLTgnKQogICAgcmV0dXJuICdtcXhoOicgKyBiYXNlNjQudXJsc2FmZV9iNjRlbmNvZGUocmF3KS5kZWNvZGUoCiAgICAgICAgJ2FzY2lpJykucnN0cmlwKCc9JykKCgpkZWYgX3VucGFja19lcGlzb2RlKHZhbHVlKToKICAgIGlmIChub3QgaXNpbnN0YW5jZSh2YWx1ZSwgc3RyKSBvciBub3QgdmFsdWUuc3RhcnRzd2l0aCgnbXF4aDonKQogICAgICAgICAgICBvciBsZW4odmFsdWUpID4gMjU2KToKICAgICAgICByYWlzZSBWYWx1ZUVycm9yKCdpbnZhbGlkIGVwaXNvZGUgcmVmZXJlbmNlJykKICAgIHJhdyA9IHZhbHVlWzU6XQogICAgZGVjb2RlZCA9IGpzb24ubG9hZHMoYmFzZTY0LnVybHNhZmVfYjY0ZGVjb2RlKAogICAgICAgIHJhdyArICc9JyAqICgtbGVuKHJhdykgJSA0KSkuZGVjb2RlKCd1dGYtOCcpKQogICAgaWYgKG5vdCBpc2luc3RhbmNlKGRlY29kZWQsIGxpc3QpIG9yIGxlbihkZWNvZGVkKSAhPSAzCiAgICAgICAgICAgIG9yIGFueSh0eXBlKHYpIGlzIG5vdCBpbnQgZm9yIHYgaW4gZGVjb2RlZCkpOgogICAgICAgIHJhaXNlIFZhbHVlRXJyb3IoJ2ludmFsaWQgZXBpc29kZSByZWZlcmVuY2UnKQogICAgaWYgZGVjb2RlZFswXSA8PSAwIG9yIG1pbihkZWNvZGVkWzE6XSkgPCAwOgogICAgICAgIHJhaXNlIFZhbHVlRXJyb3IoJ2ludmFsaWQgZXBpc29kZSBpbmRleCcpCiAgICByZXR1cm4gZGVjb2RlZAoKCl9MSU5FX0NOID0geycxJzogJ+S4gCcsICcyJzogJ+S6jCcsICczJzogJ+S4iScsICc0JzogJ+WbmycsICc1JzogJ+S6lCcsCiAgICAgICAgICAgICc2JzogJ+WFrScsICc3JzogJ+S4gycsICc4JzogJ+WFqycsICc5JzogJ+S5nSd9CgoKZGVmIF9saW5lX3N0eWxlKHJhdyk6CiAgICAiIiLnur/ot6/lkI3nhafov73lv4bpo47moLw6IOiTneWFieKRoCAtPiDwn5Sl6JOd5YWJ8J+UpSwg6JOd5YWJ4pGhIC0+IPCflKXok53lhYnkuozwn5SlLCA0S+S4k+e6v+KRoCAtPiDwn5SlNEvkuJPnur/wn5SlIiIiCiAgICB0ZXh0ID0gX3RleHQocmF3KQogICAgaWYgbm90IHRleHQ6CiAgICAgICAgcmV0dXJuIHRleHQKICAgIGNpcmNsZWQgPSB7J+KRoCc6ICcxJywgJ+KRoSc6ICcyJywgJ+KRoic6ICczJywgJ+KRoyc6ICc0JywgJ+KRpCc6ICc1JywKICAgICAgICAgICAgICAgJ+KRpSc6ICc2JywgJ+KRpic6ICc3JywgJ+KRpyc6ICc4JywgJ+KRqCc6ICc5JywgJ+KRqSc6ICcxMCd9CiAgICBiYXNlLCBudW0gPSB0ZXh0LCAnJwogICAgaWYgdGV4dCBhbmQgdGV4dFstMV0gaW4gY2lyY2xlZDoKICAgICAgICBiYXNlLCBudW0gPSB0ZXh0WzotMV0sIGNpcmNsZWRbdGV4dFstMV1dCiAgICBpZiBub3QgbnVtOgogICAgICAgIHJldHVybiAnXFUwMDAxRjUyNScgKyB0ZXh0ICsgJ1xVMDAwMUY1MjUnCiAgICBpZiBudW0gPT0gJzEnOgogICAgICAgIHJldHVybiAnXFUwMDAxRjUyNScgKyBiYXNlICsgJ1xVMDAwMUY1MjUnCiAgICByZXR1cm4gJ1xVMDAwMUY1MjUnICsgYmFzZSArIF9MSU5FX0NOLmdldChudW0sIG51bSkgKyAnXFUwMDAxRjUyNScKCmRlZiBfZGV0YWlsX3ZvZChkYXRhLCBiYXNlPScnKToKICAgIGlmIG5vdCBpc2luc3RhbmNlKGRhdGEsIGRpY3QpOgogICAgICAgIHJldHVybiBOb25lCiAgICByYXcgPSBkYXRhLmdldCgnaXRlbScpCiAgICB2b2QgPSBfdm9kX2l0ZW0ocmF3LCBiYXNlKQogICAgaWYgbm90IHZvZDoKICAgICAgICByZXR1cm4gTm9uZQogICAgY29udGVudCA9IF90ZXh0KHJhdy5nZXQoJ2NvbnRlbnRfaHRtbCcpIG9yIHJhdy5nZXQoJ2JsdXJiJykpCiAgICB2b2QudXBkYXRlKHsKICAgICAgICAndm9kX2FjdG9yJzogX3RleHQocmF3LmdldCgnYWN0b3InKSksCiAgICAgICAgJ3ZvZF9kaXJlY3Rvcic6IF90ZXh0KHJhdy5nZXQoJ2RpcmVjdG9yJykpLAogICAgICAgICd2b2RfY29udGVudCc6IGh0bWwudW5lc2NhcGUocmUuc3ViKCc8W14+XSo+JywgJycsIGNvbnRlbnQpKSwKICAgIH0pCiAgICBsaW5lcywgcGxheWxpc3RzLCBzZWVuID0gW10sIFtdLCB7fQogICAgZm9yIGdyb3VwX2luZGV4LCBncm91cCBpbiBlbnVtZXJhdGUoZGF0YS5nZXQoJ3BsYXlfZ3JvdXBzJykgb3IgW10pOgogICAgICAgIGlmIG5vdCBpc2luc3RhbmNlKGdyb3VwLCBkaWN0KToKICAgICAgICAgICAgY29udGludWUKICAgICAgICB0aXRsZSA9IF9sYWJlbChfbGluZV9zdHlsZShncm91cC5nZXQoJ25hbWUnKQogICAgICAgICAgICAgICAgICAgICAgIG9yIGdyb3VwLmdldCgnZnJvbScpCiAgICAgICAgICAgICAgICAgICAgICAgb3IgJ+e6v+i3rycgKyBzdHIoZ3JvdXBfaW5kZXggKyAxKSkpCiAgICAgICAgc2Vlblt0aXRsZV0gPSBzZWVuLmdldCh0aXRsZSwgMCkgKyAxCiAgICAgICAgaWYgc2Vlblt0aXRsZV0gPiAxOgogICAgICAgICAgICB0aXRsZSArPSAnICgnICsgc3RyKHNlZW5bdGl0bGVdKSArICcpJwogICAgICAgIGVwaXNvZGVzID0gW10KICAgICAgICBmb3IgaW5kZXgsIGVwIGluIGVudW1lcmF0ZShncm91cC5nZXQoJ2VwaXNvZGVzJykgb3IgW10pOgogICAgICAgICAgICBpZiBpc2luc3RhbmNlKGVwLCBkaWN0KToKICAgICAgICAgICAgICAgIGVwaXNvZGVzLmFwcGVuZCgKICAgICAgICAgICAgICAgICAgICBfbGFiZWwoZXAuZ2V0KCduYW1lJykgb3Igc3RyKGluZGV4ICsgMSkpICsgJyQnICsKICAgICAgICAgICAgICAgICAgICBfcGFja19lcGlzb2RlKHZvZFsndm9kX2lkJ10sIGdyb3VwX2luZGV4LCBpbmRleCkpCiAgICAgICAgaWYgZXBpc29kZXM6CiAgICAgICAgICAgIGxpbmVzLmFwcGVuZCh0aXRsZSkKICAgICAgICAgICAgcGxheWxpc3RzLmFwcGVuZCgnIycuam9pbihlcGlzb2RlcykpCiAgICB2b2RbJ3ZvZF9wbGF5X2Zyb20nXSA9ICckJCQnLmpvaW4obGluZXMpCiAgICB2b2RbJ3ZvZF9wbGF5X3VybCddID0gJyQkJCcuam9pbihwbGF5bGlzdHMpCiAgICByZXR1cm4gdm9kCgoKZGVmIF9tZWRpYV9oZWFkZXJzKHZhbHVlKToKICAgIGlmIGlzaW5zdGFuY2UodmFsdWUsIHN0cik6CiAgICAgICAgcGFyc2VkID0ge30KICAgICAgICBmb3IgbGluZSBpbiB2YWx1ZS5zcGxpdGxpbmVzKCk6CiAgICAgICAgICAgIGlmICc6JyBpbiBsaW5lOgogICAgICAgICAgICAgICAgaywgdiA9IGxpbmUuc3BsaXQoJzonLCAxKQogICAgICAgICAgICAgICAgcGFyc2VkW2suc3RyaXAoKV0gPSB2LnN0cmlwKCkKICAgICAgICB2YWx1ZSA9IHBhcnNlZAogICAgaWYgbm90IGlzaW5zdGFuY2UodmFsdWUsIGRpY3QpOgogICAgICAgIHJldHVybiB7fQogICAgcmVzdWx0ID0ge30KICAgIGZvciBrZXksIGl0ZW1fdmFsdWUgaW4gdmFsdWUuaXRlbXMoKToKICAgICAgICBrZXkgPSBzdHIoa2V5KQogICAgICAgIGlmIChub3QgaXNpbnN0YW5jZShpdGVtX3ZhbHVlLCAoc3RyLCBpbnQsIGZsb2F0KSkKICAgICAgICAgICAgICAgIG9yIGFueShjIGluIGtleSArIHN0cihpdGVtX3ZhbHVlKSBmb3IgYyBpbiAnXHJcbicpCiAgICAgICAgICAgICAgICBvciBub3QgcmUuZnVsbG1hdGNoKCJbISMkJSYnKisuXl9gfH4wLTlBLVphLXotXSsiLCBrZXkpKToKICAgICAgICAgICAgY29udGludWUKICAgICAgICBmb3Igb2xkX2tleSBpbiBsaXN0KHJlc3VsdCk6CiAgICAgICAgICAgIGlmIG9sZF9rZXkubG93ZXIoKSA9PSBrZXkubG93ZXIoKToKICAgICAgICAgICAgICAgIGRlbCByZXN1bHRbb2xkX2tleV0KICAgICAgICByZXN1bHRba2V5XSA9IHN0cihpdGVtX3ZhbHVlKQogICAgcmV0dXJuIHJlc3VsdAoKCiMgPT09PT09PT09PT09PT09PT09PT0gU3BpZGVyID09PT09PT09PT09PT09PT09PT09CgpfRVJSX01TR1MgPSB7MTAwMzogJ+W9k+WJjei0puWPt+aXoOaSreaUvuadg+mZkCcsIDIwMDI6ICflvZPliY3nur/ot6/op6PmnpDlpLHotKXvvIzor7fliIfmjaLlhbbku5bnur/ot68nLAogICAgICAgICAgICAgNDAxOiAn55m75b2V54q25oCB5bey5aSx5pWIJywgNDAzOiAn5pyN5Yqh5Zmo5ouS57ud6K+35rGCJywKICAgICAgICAgICAgIDQyOTogJ+ivt+axgui/h+S6jumikee5ge+8jOivt+eojeWQjumHjeivlSd9CgoKX1lFQVJfTUlOID0gMjAwMAoKCmRlZiBfZnVsbF95ZWFycyh2YWx1ZXMpOgogICAgIiIi5pyN5Yqh56uv55+t5Ymn55qEIHllYXIg5YiX6KGo5piv57y655qE77yI5Y+q57uZIDIwMjYvMjAyNe+8jOWunumZhSAyMDI0IOS5n+acieeJh++8ie+8jAogICAg5oyJ5Yed5bmV55qE5YGa5rOV6KGl5YWo5oiQIOmhtuW5tC4uMjAwMCDnmoTlrozmlbTljLrpl7TjgIIiIiIKICAgIHllYXJzID0gW10KICAgIGZvciB2YWx1ZSBpbiB2YWx1ZXMgb3IgW106CiAgICAgICAgdGV4dCA9IF90ZXh0KHZhbHVlKQogICAgICAgIGlmIHRleHQuaXNkaWdpdCgpIGFuZCBsZW4odGV4dCkgPT0gNDoKICAgICAgICAgICAgeWVhcnMuYXBwZW5kKGludCh0ZXh0KSkKICAgIHRvcCA9IG1heCh5ZWFycykgaWYgeWVhcnMgZWxzZSB0aW1lLmxvY2FsdGltZSgpLnRtX3llYXIKICAgIHJldHVybiBbc3RyKGl0ZW0pIGZvciBpdGVtIGluIHJhbmdlKHRvcCwgX1lFQVJfTUlOIC0gMSwgLTEpXQoKCmRlZiBfc2hhcGVfZmlsdGVycyhkYXRhLCB0eXBlX25hbWU9JycpOgogICAgcmVzdWx0ID0gW10KICAgIGlmIG5vdCBpc2luc3RhbmNlKGRhdGEsIGRpY3QpOgogICAgICAgIGRhdGEgPSB7fQogICAgaWYgJ+efreWJpycgaW4gX3RleHQodHlwZV9uYW1lKToKICAgICAgICByZXN1bHQuYXBwZW5kKHsna2V5JzogJ3llYXInLCAnbmFtZSc6ICflubTku70nLCAndmFsdWUnOiBbCiAgICAgICAgICAgIHsnbic6ICflhajpg6gnLCAndic6ICcnfV0gKyBbCiAgICAgICAgICAgIHsnbic6IHllYXIsICd2JzogeWVhcn0gZm9yIHllYXIgaW4gX2Z1bGxfeWVhcnMoZGF0YS5nZXQoJ3llYXInKSldfSkKICAgIGVsc2U6CiAgICAgICAgZm9yIGtleSwgdGl0bGUgaW4gKCgnY2xhc3MnLCAn57G75Z6LJyksICgnYXJlYScsICflnLDljLonKSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgKCd5ZWFyJywgJ+W5tOS7vScpLCAoJ2xhbmcnLCAn6K+t6KiAJykpOgogICAgICAgICAgICB2YWx1ZXMgPSBkYXRhLmdldChrZXkpCiAgICAgICAgICAgIGlmIG5vdCBpc2luc3RhbmNlKHZhbHVlcywgbGlzdCkgb3Igbm90IHZhbHVlczoKICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgICAgIGlmIGtleSAhPSAneWVhcicgYW5kIGxlbih2YWx1ZXMpIDwgMjoKICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgICAgIG9wdGlvbnMgPSBbeyduJzogJ+WFqOmDqCcsICd2JzogJyd9XQogICAgICAgICAgICBvcHRpb25zICs9IFt7J24nOiBfdGV4dCh2KSwgJ3YnOiBfdGV4dCh2KX0gZm9yIHYgaW4gdmFsdWVzCiAgICAgICAgICAgICAgICAgICAgICAgIGlmIGlzaW5zdGFuY2UodiwgKHN0ciwgaW50KSkgYW5kIF90ZXh0KHYpXQogICAgICAgICAgICByZXN1bHQuYXBwZW5kKHsna2V5Jzoga2V5LCAnbmFtZSc6IHRpdGxlLCAndmFsdWUnOiBvcHRpb25zfSkKICAgIHJlc3VsdC5hcHBlbmQoeydrZXknOiAnb3JkZXInLCAnbmFtZSc6ICfmjpLluo8nLCAndmFsdWUnOiBbCiAgICAgICAgeyduJzogJ+acgOaWsCcsICd2JzogJyd9LAogICAgICAgIHsnbic6ICfmnIDng60nLCAndic6ICdoaXRzJ30sCiAgICAgICAgeyduJzogJ+ivhOWIhicsICd2JzogJ3Njb3JlJ31dfSkKICAgIHJldHVybiByZXN1bHQKCgpkZWYgX3BhZ2VfcmVzdWx0KGRhdGEsIHBhZ2UsIGJhc2U9JycpOgogICAgcm93cyA9IF92b2RfaXRlbXMoZGF0YS5nZXQoJ2xpc3QnKSwgYmFzZSkgaWYgaXNpbnN0YW5jZSgKICAgICAgICBkYXRhLCBkaWN0KSBlbHNlIFtdCiAgICB0b3RhbCA9IG1heCgwLCBfbnVtYmVyKGRhdGEuZ2V0KCd0b3RhbCcpKSkgaWYgaXNpbnN0YW5jZSgKICAgICAgICBkYXRhLCBkaWN0KSBlbHNlIDAKICAgIHNpemUgPSBtYXgoMSwgX251bWJlcihkYXRhLmdldCgnc2l6ZScpLCAyMCkpIGlmIGlzaW5zdGFuY2UoCiAgICAgICAgZGF0YSwgZGljdCkgZWxzZSAyMAogICAgcmV0dXJuIHsnbGlzdCc6IHJvd3MsICdwYWdlJzogcGFnZSwKICAgICAgICAgICAgJ3BhZ2Vjb3VudCc6IG1heCgxLCAodG90YWwgKyBzaXplIC0gMSkgLy8gc2l6ZSksCiAgICAgICAgICAgICdsaW1pdCc6IHNpemUsICd0b3RhbCc6IHRvdGFsfQoKCmRlZiBfbm9ybV9vcHRpb25zKGV4dGVuZCk6CiAgICBpZiBpc2luc3RhbmNlKGV4dGVuZCwgZGljdCk6CiAgICAgICAgcmV0dXJuIGRpY3QoZXh0ZW5kKQogICAgaWYgaXNpbnN0YW5jZShleHRlbmQsIHN0cikgYW5kIGV4dGVuZC5zdHJpcCgpOgogICAgICAgIHRyeToKICAgICAgICAgICAgdmFsdWUgPSBqc29uLmxvYWRzKGV4dGVuZCkKICAgICAgICAgICAgcmV0dXJuIGRpY3QodmFsdWUpIGlmIGlzaW5zdGFuY2UodmFsdWUsIGRpY3QpIGVsc2Uge30KICAgICAgICBleGNlcHQgKFZhbHVlRXJyb3IsIFR5cGVFcnJvcik6CiAgICAgICAgICAgIHJldHVybiB7fQogICAgcmV0dXJuIHt9CgoKZGVmIF9ub3JtX2lkcyhpZHMpOgogICAgaWYgaWRzIGlzIE5vbmU6CiAgICAgICAgcmV0dXJuIFtdCiAgICBpZiBpc2luc3RhbmNlKGlkcywgKGxpc3QsIHR1cGxlKSk6CiAgICAgICAgcmV0dXJuIGxpc3QoaWRzKQogICAgaWYgaXNpbnN0YW5jZShpZHMsIHN0cik6CiAgICAgICAgdGV4dCA9IGlkcy5zdHJpcCgpCiAgICAgICAgaWYgdGV4dC5zdGFydHN3aXRoKCdbJyk6CiAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgIHZhbHVlID0ganNvbi5sb2Fkcyh0ZXh0KQogICAgICAgICAgICAgICAgaWYgaXNpbnN0YW5jZSh2YWx1ZSwgbGlzdCk6CiAgICAgICAgICAgICAgICAgICAgcmV0dXJuIHZhbHVlCiAgICAgICAgICAgIGV4Y2VwdCAoVmFsdWVFcnJvciwgVHlwZUVycm9yKToKICAgICAgICAgICAgICAgIHBhc3MKICAgICAgICByZXR1cm4gW2lkc10gaWYgdGV4dCBlbHNlIFtdCiAgICByZXR1cm4gW2lkc10KCgpkZWYgX25vcm1fZXh0ZW5kKGV4dGVuZCk6CiAgICBpZiBpc2luc3RhbmNlKGV4dGVuZCwgZGljdCk6CiAgICAgICAgcmV0dXJuIGV4dGVuZAogICAgaWYgaXNpbnN0YW5jZShleHRlbmQsIHN0cikgYW5kIGV4dGVuZC5zdHJpcCgpOgogICAgICAgIHRyeToKICAgICAgICAgICAgdmFsdWUgPSBqc29uLmxvYWRzKGV4dGVuZCkKICAgICAgICAgICAgcmV0dXJuIHZhbHVlIGlmIGlzaW5zdGFuY2UodmFsdWUsIGRpY3QpIGVsc2Uge30KICAgICAgICBleGNlcHQgKFZhbHVlRXJyb3IsIFR5cGVFcnJvcik6CiAgICAgICAgICAgIHJldHVybiB7fQogICAgcmV0dXJuIHt9CgoKY2xhc3MgU3BpZGVyKF9CYXNlU3BpZGVyKToKCiAgICBkZWYgX19pbml0X18oc2VsZiwgKmFyZ3MsICoqa3dhcmdzKToKICAgICAgICB0cnk6CiAgICAgICAgICAgIHN1cGVyKCkuX19pbml0X18oKQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHBhc3MKICAgICAgICBzZWxmLm9wdGlvbnMgPSB7fQogICAgICAgIHNlbGYuY2xpZW50ID0gTm9uZQogICAgICAgIHNlbGYubGFzdF9lcnJvciA9ICcnCiAgICAgICAgc2VsZi5fbG9jayA9IHRocmVhZGluZy5STG9jaygpCiAgICAgICAgc2VsZi5fZGV0YWlsX2NhY2hlID0ge30KICAgICAgICBzZWxmLl9kaXNrID0gTm9uZQogICAgICAgIHNlbGYuX3JlZnJlc2hpbmcgPSBGYWxzZQogICAgICAgIHNlbGYuX3Jlc29sdmVkID0gc2V0KCkKICAgICAgICBzZWxmLl9saXZlX2NhY2hlID0gTm9uZQoKICAgICMgLS0tLS0tLS0tLSDln7rnoYDorr7mlr0gLS0tLS0tLS0tLQogICAgZGVmIGluaXQoc2VsZiwgZXh0ZW5kPScnKToKICAgICAgICBzZWxmLm9wdGlvbnMgPSBfbm9ybV9vcHRpb25zKGV4dGVuZCkKICAgICAgICB0cnk6CiAgICAgICAgICAgIHNlbGYuX2NsaWVudCgpCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbiBhcyBlcnJvcjoKICAgICAgICAgICAgc2VsZi5fZmFpbChlcnJvcikKCiAgICBkZWYgZ2V0TmFtZShzZWxmKToKICAgICAgICByZXR1cm4gX1NJVEVfTkFNRQoKICAgIGRlZiBnZXREZXBlbmRlbmNlKHNlbGYpOgogICAgICAgIHJldHVybiBbXQoKICAgIGRlZiBfY2xpZW50KHNlbGYpOgogICAgICAgIGlmIHNlbGYuY2xpZW50IGlzIE5vbmU6CiAgICAgICAgICAgIHNlbGYuY2xpZW50ID0gX0NsaWVudChzZWxmLm9wdGlvbnMuZ2V0KCdzdGF0ZV9wYXRoJykgb3IgTm9uZSkKICAgICAgICByZXR1cm4gc2VsZi5jbGllbnQKCiAgICBkZWYgX2Jhc2Uoc2VsZik6CiAgICAgICAgdHJ5OgogICAgICAgICAgICByZXR1cm4gc2VsZi5fY2xpZW50KCkuYmFzZQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHJldHVybiAnJwoKICAgIGRlZiBfdG9rZW4oc2VsZik6CiAgICAgICAgdG9rZW4gPSBzZWxmLm9wdGlvbnMuZ2V0KCd0b2tlbicpCiAgICAgICAgcmV0dXJuIHRva2VuIGlmIGlzaW5zdGFuY2UodG9rZW4sIHN0cikgYW5kIHRva2VuIGVsc2UgTm9uZQoKICAgIGRlZiBfZmFpbChzZWxmLCBlcnJvcik6CiAgICAgICAgY29kZSA9IGdldGF0dHIoZXJyb3IsICdjb2RlJywgMCkKICAgICAgICBpZiB0eXBlKGNvZGUpIGlzIG5vdCBpbnQgb3Igbm90IDAgPCBjb2RlIDwgMTAwMDAwMDoKICAgICAgICAgICAgY29kZSA9IDAKICAgICAgICBpZiBpc2luc3RhbmNlKGVycm9yLCBfUHJvdG9FcnJvcik6CiAgICAgICAgICAgICMg5pyq55+l5Lia5Yqh56CB5Yir5ZCe5oiQ5LiA5Y+l44CM5pyN5Yqh5Zmo6K+35rGC5aSx6LSl44CN77ya5oqK5Y2P6K6u5bGC5Y6f5aeL5o+P6L+w5bim5Ye65p2l77yMCiAgICAgICAgICAgICMg5ZCm5YiZ55WM6Z2i5LiK55yL5LiN5Ye65Yiw5bqV5piv57y65bqT44CB6K6+5aSH6K+B5piO6L+Y5piv5Lya6K+d6L+H5pyf44CCCiAgICAgICAgICAgIG1lc3NhZ2UgPSBfRVJSX01TR1MuZ2V0KGNvZGUpIG9yIF90ZXh0KGVycm9yKSBvciAn5pyN5Yqh5Zmo6K+35rGC5aSx6LSlJwogICAgICAgICAgICBpZiBjb2RlOgogICAgICAgICAgICAgICAgbWVzc2FnZSArPSAn77yIJWTvvIknICUgY29kZQogICAgICAgIGVsc2U6CiAgICAgICAgICAgIG1lc3NhZ2UgPSAn6K+35rGC5aSx6LSl77yM6K+356iN5ZCO6YeN6K+VJwogICAgICAgICAgICBfbG9nKCdyZXF1ZXN0IGZhaWxlZDogJXInICUgKGVycm9yLCkpCiAgICAgICAgc2VsZi5sYXN0X2Vycm9yID0gbWVzc2FnZQogICAgICAgIHJldHVybiBtZXNzYWdlCgogICAgZGVmIF9yZXF1ZXN0KHNlbGYsIHBhdGgsIHF1ZXJ5PU5vbmUsIGZhc3Q9RmFsc2UpOgogICAgICAgIHJldHVybiBzZWxmLl9jbGllbnQoKS5yZXF1ZXN0KHBhdGgsIHF1ZXJ5LAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIGJlYXJlcj1zZWxmLl90b2tlbigpLCBmYXN0PWZhc3QpCgogICAgIyAtLS0tLS0tLS0tIOmmlumhteejgeebmOe8k+WtmCArIHN0YWxlLXdoaWxlLXJldmFsaWRhdGUgLS0tLS0tLS0tLQogICAgZGVmIF9jYWNoZV9wYXRoKHNlbGYpOgogICAgICAgIHRyeToKICAgICAgICAgICAgZGlyZWN0b3J5ID0gb3MucGF0aC5kaXJuYW1lKHNlbGYuX2NsaWVudCgpLnN0YXRlX3BhdGgpCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgZGlyZWN0b3J5ID0gb3MucGF0aC5kaXJuYW1lKF9kZWZhdWx0X3N0YXRlX3BhdGgoKSkKICAgICAgICByZXR1cm4gb3MucGF0aC5qb2luKGRpcmVjdG9yeSwgJ2hvbWUtY2FjaGUtdjEuanNvbicpCgogICAgZGVmIF9sb2FkX2Rpc2soc2VsZik6CiAgICAgICAgaWYgc2VsZi5fZGlzayBpcyBub3QgTm9uZToKICAgICAgICAgICAgcmV0dXJuIHNlbGYuX2Rpc2sKICAgICAgICBjYWNoZSA9IHt9CiAgICAgICAgdHJ5OgogICAgICAgICAgICB3aXRoIG9wZW4oc2VsZi5fY2FjaGVfcGF0aCgpLCAncicsIGVuY29kaW5nPSd1dGYtOCcpIGFzIHN0cmVhbToKICAgICAgICAgICAgICAgIHZhbHVlID0ganNvbi5sb2FkKHN0cmVhbSkKICAgICAgICAgICAgaWYgaXNpbnN0YW5jZSh2YWx1ZSwgZGljdCk6CiAgICAgICAgICAgICAgICBjYWNoZSA9IHZhbHVlCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgY2FjaGUgPSB7fQogICAgICAgIHNlbGYuX2Rpc2sgPSBjYWNoZQogICAgICAgIHJldHVybiBjYWNoZQoKICAgIGRlZiBfc2F2ZV9kaXNrKHNlbGYpOgogICAgICAgIHRyeToKICAgICAgICAgICAgX2F0b21pY193cml0ZV9qc29uKHNlbGYuX2NhY2hlX3BhdGgoKSwgc2VsZi5fZGlzayBvciB7fSkKICAgICAgICBleGNlcHQgRXhjZXB0aW9uIGFzIGVycm9yOgogICAgICAgICAgICBfbG9nKCdob21lIGNhY2hlIHNhdmUgZmFpbGVkOiAlcicgJSAoZXJyb3IsKSkKCiAgICBkZWYgX2ZldGNoX2ZpbHRlcnNfc3luYyhzZWxmLCBjYWNoZSwgY2xhc3Nlcyk6CiAgICAgICAgIiIiZmlsdGVycyDnvJPlrZjkuLrnqbrml7blkIzmraXooaXmi4nvvIzkv53or4HpppbmrKEgZmlsdGVyIOiwg+eUqOWwseacieetm+mAieWZqOOAgiIiIgogICAgICAgIHN0b3JlZCA9IGNhY2hlLnNldGRlZmF1bHQoJ2ZpbHRlcnMnLCB7fSkKICAgICAgICBnb3QgPSBGYWxzZQogICAgICAgIGZvciByb3cgaW4gX251bWVyaWNfY2xhc3NlcyhjbGFzc2VzKVs6MzBdOgogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICBkYXRhID0gc2VsZi5fcmVxdWVzdCgnL2FwaS92MS92b2QvZmlsdGVycycsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICB7J3R5cGVfaWQnOiByb3dbJ3R5cGVfaWQnXX0pCiAgICAgICAgICAgICAgICBzdG9yZWRbcm93Wyd0eXBlX2lkJ11dID0geydhdCc6IGludCh0aW1lLnRpbWUoKSksCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICdkYXRhJzogZGF0YX0KICAgICAgICAgICAgICAgIGdvdCA9IFRydWUKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgaWYgZ290OgogICAgICAgICAgICBzZWxmLl9zYXZlX2Rpc2soKQogICAgICAgIHJldHVybiBzZWxmLl9maWx0ZXJzX2Zyb21fY2FjaGUoY2FjaGUsIGNsYXNzZXMpCgogICAgZGVmIF9maWx0ZXJzX2Zyb21fY2FjaGUoc2VsZiwgY2FjaGUsIGNsYXNzZXMpOgogICAgICAgIGZpbHRlcnMgPSB7fQogICAgICAgIHN0b3JlZCA9IGNhY2hlLmdldCgnZmlsdGVycycpIG9yIHt9CiAgICAgICAgZm9yIHJvdyBpbiBfbnVtZXJpY19jbGFzc2VzKGNsYXNzZXMpOgogICAgICAgICAgICBlbnRyeSA9IHN0b3JlZC5nZXQocm93Wyd0eXBlX2lkJ10pCiAgICAgICAgICAgIGlmIGlzaW5zdGFuY2UoZW50cnksIGRpY3QpOgogICAgICAgICAgICAgICAgZmlsdGVyc1tyb3dbJ3R5cGVfaWQnXV0gPSBfc2hhcGVfZmlsdGVycygKICAgICAgICAgICAgICAgIGVudHJ5LmdldCgnZGF0YScpLCByb3cuZ2V0KCd0eXBlX25hbWUnKSkKICAgICAgICByZXR1cm4gZmlsdGVycwoKICAgIGRlZiBfaG9tZV9zdGFsZShzZWxmLCBjYWNoZSwgd2FudF9maWx0ZXJzLCBjbGFzc2VzKToKICAgICAgICBub3cgPSB0aW1lLnRpbWUoKQogICAgICAgIGlmIG5vdyAtIF9udW1iZXIoY2FjaGUuZ2V0KCd0eXBlc19hdCcpKSA+IF9UWVBFU19UVEw6CiAgICAgICAgICAgIHJldHVybiBUcnVlCiAgICAgICAgaWYgbm93IC0gX251bWJlcihjYWNoZS5nZXQoJ2hvbWVfYXQnKSkgPiBfSE9NRV9UVEw6CiAgICAgICAgICAgIHJldHVybiBUcnVlCiAgICAgICAgaWYgd2FudF9maWx0ZXJzOgogICAgICAgICAgICBzdG9yZWQgPSBjYWNoZS5nZXQoJ2ZpbHRlcnMnKSBvciB7fQogICAgICAgICAgICBmb3Igcm93IGluIF9udW1lcmljX2NsYXNzZXMoY2xhc3Nlcyk6CiAgICAgICAgICAgICAgICBlbnRyeSA9IHN0b3JlZC5nZXQocm93Wyd0eXBlX2lkJ10pCiAgICAgICAgICAgICAgICBpZiAobm90IGlzaW5zdGFuY2UoZW50cnksIGRpY3QpCiAgICAgICAgICAgICAgICAgICAgICAgIG9yIG5vdyAtIF9udW1iZXIoZW50cnkuZ2V0KCdhdCcpKSA+IF9UWVBFU19UVEwpOgogICAgICAgICAgICAgICAgICAgIHJldHVybiBUcnVlCiAgICAgICAgcmV0dXJuIEZhbHNlCgogICAgZGVmIF9raWNrX3JlZnJlc2goc2VsZik6CiAgICAgICAgd2l0aCBzZWxmLl9sb2NrOgogICAgICAgICAgICBpZiBzZWxmLl9yZWZyZXNoaW5nOgogICAgICAgICAgICAgICAgcmV0dXJuCiAgICAgICAgICAgIHNlbGYuX3JlZnJlc2hpbmcgPSBUcnVlCiAgICAgICAgdGhyZWFkID0gdGhyZWFkaW5nLlRocmVhZCh0YXJnZXQ9c2VsZi5fcmVmcmVzaF93b3JrZXIsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBuYW1lPSdtdXFpeGluZ2hlLXJlZnJlc2gnKQogICAgICAgIHRocmVhZC5kYWVtb24gPSBUcnVlCiAgICAgICAgdGhyZWFkLnN0YXJ0KCkKCiAgICBkZWYgX3JlZnJlc2hfd29ya2VyKHNlbGYpOgogICAgICAgIHRyeToKICAgICAgICAgICAgY2FjaGUgPSBzZWxmLl9sb2FkX2Rpc2soKQogICAgICAgICAgICB0eXBlcyA9IHNlbGYuX3JlcXVlc3QoJy9hcGkvdjEvdHlwZXMnKQogICAgICAgICAgICBjYWNoZVsndHlwZXMnXSA9IHR5cGVzCiAgICAgICAgICAgIGNhY2hlWyd0eXBlc19hdCddID0gaW50KHRpbWUudGltZSgpKQogICAgICAgICAgICBob21lID0gc2VsZi5fcmVxdWVzdCgnL2FwaS92MS9ob21lJykKICAgICAgICAgICAgY2FjaGVbJ2hvbWUnXSA9IGhvbWUKICAgICAgICAgICAgY2FjaGVbJ2hvbWVfYXQnXSA9IGludCh0aW1lLnRpbWUoKSkKICAgICAgICAgICAgc3RvcmVkID0gY2FjaGUuc2V0ZGVmYXVsdCgnZmlsdGVycycsIHt9KQogICAgICAgICAgICBmb3Igcm93IGluIF9mbGF0dGVuX2NhdGVnb3JpZXModHlwZXMpWzozMF06CiAgICAgICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICAgICAgZGF0YSA9IHNlbGYuX3JlcXVlc3QoJy9hcGkvdjEvdm9kL2ZpbHRlcnMnLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIHsndHlwZV9pZCc6IHJvd1sndHlwZV9pZCddfSkKICAgICAgICAgICAgICAgICAgICBzdG9yZWRbcm93Wyd0eXBlX2lkJ11dID0geydhdCc6IGludCh0aW1lLnRpbWUoKSksCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAnZGF0YSc6IGRhdGF9CiAgICAgICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgICAgIHNlbGYuX3NhdmVfZGlzaygpCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbiBhcyBlcnJvcjoKICAgICAgICAgICAgX2xvZygnaG9tZSByZWZyZXNoIGZhaWxlZDogJXInICUgKGVycm9yLCkpCiAgICAgICAgZmluYWxseToKICAgICAgICAgICAgd2l0aCBzZWxmLl9sb2NrOgogICAgICAgICAgICAgICAgc2VsZi5fcmVmcmVzaGluZyA9IEZhbHNlCgogICAgZGVmIF9jb2xkX2hvbWUoc2VsZiwgd2FudF9maWx0ZXJzKToKICAgICAgICAiIiLml6Dno4Hnm5jnvJPlrZjml7bnmoTlkIzmraXpppblj5bvvIjlv6vpgJ/mqKHlvI/vvIzljZXmrKHlsJ3or5XvvInjgIIiIiIKICAgICAgICBjYWNoZSA9IHNlbGYuX2xvYWRfZGlzaygpCiAgICAgICAgdHlwZXMgPSBzZWxmLl9yZXF1ZXN0KCcvYXBpL3YxL3R5cGVzJywgZmFzdD1UcnVlKQogICAgICAgIGNhY2hlWyd0eXBlcyddID0gdHlwZXMKICAgICAgICBjYWNoZVsndHlwZXNfYXQnXSA9IGludCh0aW1lLnRpbWUoKSkKICAgICAgICBob21lID0gc2VsZi5fcmVxdWVzdCgnL2FwaS92MS9ob21lJywgZmFzdD1UcnVlKQogICAgICAgIGNhY2hlWydob21lJ10gPSBob21lCiAgICAgICAgY2FjaGVbJ2hvbWVfYXQnXSA9IGludCh0aW1lLnRpbWUoKSkKICAgICAgICBjbGFzc2VzID0gX2ZsYXR0ZW5fY2F0ZWdvcmllcyh0eXBlcykKICAgICAgICBpZiB3YW50X2ZpbHRlcnM6CiAgICAgICAgICAgIHN0b3JlZCA9IGNhY2hlLnNldGRlZmF1bHQoJ2ZpbHRlcnMnLCB7fSkKICAgICAgICAgICAgZm9yIHJvdyBpbiBjbGFzc2VzWzozMF06CiAgICAgICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICAgICAgZGF0YSA9IHNlbGYuX3JlcXVlc3QoJy9hcGkvdjEvdm9kL2ZpbHRlcnMnLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIHsndHlwZV9pZCc6IHJvd1sndHlwZV9pZCddfSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBmYXN0PVRydWUpCiAgICAgICAgICAgICAgICAgICAgc3RvcmVkW3Jvd1sndHlwZV9pZCddXSA9IHsnYXQnOiBpbnQodGltZS50aW1lKCkpLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgJ2RhdGEnOiBkYXRhfQogICAgICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgICAgICBjb250aW51ZQogICAgICAgIHNlbGYuX3NhdmVfZGlzaygpCiAgICAgICAgcmV0dXJuIGNsYXNzZXMsIGhvbWUKCiAgICAjIC0tLS0tLS0tLS0g6aaW6aG1IC0tLS0tLS0tLS0KICAgIGRlZiBob21lQ29udGVudChzZWxmLCBmaWx0ZXI9RmFsc2UpOgogICAgICAgIHJlc3VsdCA9IHsnY2xhc3MnOiBbXSwgJ2ZpbHRlcnMnOiB7fSwgJ2xpc3QnOiBbXX0KICAgICAgICB0cnk6CiAgICAgICAgICAgIGNhY2hlID0gc2VsZi5fbG9hZF9kaXNrKCkKICAgICAgICAgICAgaWYgY2FjaGUuZ2V0KCd0eXBlcycpIGlzIG5vdCBOb25lIG9yIFwKICAgICAgICAgICAgICAgICAgICBjYWNoZS5nZXQoJ2hvbWUnKSBpcyBub3QgTm9uZToKICAgICAgICAgICAgICAgIGNsYXNzZXMgPSBfd2l0aF9saXZlKF9mbGF0dGVuX2NhdGVnb3JpZXMoY2FjaGUuZ2V0KCd0eXBlcycpKSkKICAgICAgICAgICAgICAgIHJlc3VsdFsnY2xhc3MnXSA9IGNsYXNzZXMKICAgICAgICAgICAgICAgIHJlc3VsdFsnbGlzdCddID0gX2hvbWVfbGlzdChjYWNoZS5nZXQoJ2hvbWUnKSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBzZWxmLl9iYXNlKCkpCiAgICAgICAgICAgICAgICByZXN1bHRbJ2ZpbHRlcnMnXSA9IHNlbGYuX2ZpbHRlcnNfZnJvbV9jYWNoZSgKICAgICAgICAgICAgICAgICAgICBjYWNoZSwgY2xhc3NlcykKICAgICAgICAgICAgICAgIGlmIG5vdCByZXN1bHRbJ2ZpbHRlcnMnXSBvciBhbnkoCiAgICAgICAgICAgICAgICAgICAgICAgIG5vdCByZXN1bHRbJ2ZpbHRlcnMnXS5nZXQoclsndHlwZV9pZCddKQogICAgICAgICAgICAgICAgICAgICAgICBmb3IgciBpbiBfbnVtZXJpY19jbGFzc2VzKGNsYXNzZXMpKToKICAgICAgICAgICAgICAgICAgICByZXN1bHRbJ2ZpbHRlcnMnXSA9IHNlbGYuX2ZldGNoX2ZpbHRlcnNfc3luYygKICAgICAgICAgICAgICAgICAgICAgICAgY2FjaGUsIGNsYXNzZXMpCiAgICAgICAgICAgICAgICBpZiBzZWxmLl9ob21lX3N0YWxlKGNhY2hlLCBUcnVlLCBjbGFzc2VzKToKICAgICAgICAgICAgICAgICAgICBzZWxmLl9raWNrX3JlZnJlc2goKQogICAgICAgICAgICAgICAgcmV0dXJuIHJlc3VsdAogICAgICAgICAgICBjbGFzc2VzLCBob21lID0gc2VsZi5fY29sZF9ob21lKFRydWUpCiAgICAgICAgICAgIGNsYXNzZXMgPSBfd2l0aF9saXZlKGNsYXNzZXMpCiAgICAgICAgICAgIHJlc3VsdFsnY2xhc3MnXSA9IGNsYXNzZXMKICAgICAgICAgICAgcmVzdWx0WydsaXN0J10gPSBfaG9tZV9saXN0KGhvbWUsIHNlbGYuX2Jhc2UoKSkKICAgICAgICAgICAgcmVzdWx0WydmaWx0ZXJzJ10gPSBzZWxmLl9maWx0ZXJzX2Zyb21fY2FjaGUoCiAgICAgICAgICAgICAgICBzZWxmLl9sb2FkX2Rpc2soKSwgY2xhc3NlcykKICAgICAgICBleGNlcHQgRXhjZXB0aW9uIGFzIGVycm9yOgogICAgICAgICAgICByZXN1bHRbJ21zZyddID0gc2VsZi5fZmFpbChlcnJvcikKICAgICAgICByZXR1cm4gcmVzdWx0CgogICAgZGVmIGhvbWVWaWRlb0NvbnRlbnQoc2VsZik6CiAgICAgICAgdHJ5OgogICAgICAgICAgICBjYWNoZSA9IHNlbGYuX2xvYWRfZGlzaygpCiAgICAgICAgICAgIGlmIGNhY2hlLmdldCgnaG9tZScpIGlzIG5vdCBOb25lOgogICAgICAgICAgICAgICAgaWYgdGltZS50aW1lKCkgLSBfbnVtYmVyKGNhY2hlLmdldCgnaG9tZV9hdCcpKSA+IF9IT01FX1RUTDoKICAgICAgICAgICAgICAgICAgICBzZWxmLl9raWNrX3JlZnJlc2goKQogICAgICAgICAgICAgICAgcmV0dXJuIHsnbGlzdCc6IF9ob21lX2xpc3QoY2FjaGUuZ2V0KCdob21lJyksCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBzZWxmLl9iYXNlKCkpfQogICAgICAgICAgICBob21lID0gc2VsZi5fcmVxdWVzdCgnL2FwaS92MS9ob21lJywgZmFzdD1UcnVlKQogICAgICAgICAgICBjYWNoZVsnaG9tZSddID0gaG9tZQogICAgICAgICAgICBjYWNoZVsnaG9tZV9hdCddID0gaW50KHRpbWUudGltZSgpKQogICAgICAgICAgICBzZWxmLl9zYXZlX2Rpc2soKQogICAgICAgICAgICByZXR1cm4geydsaXN0JzogX2hvbWVfbGlzdChob21lLCBzZWxmLl9iYXNlKCkpfQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb24gYXMgZXJyb3I6CiAgICAgICAgICAgIHJldHVybiB7J2xpc3QnOiBbXSwgJ21zZyc6IHNlbGYuX2ZhaWwoZXJyb3IpfQoKICAgICMgLS0tLS0tLS0tLSDliIbnsbsgLyDmkJzntKIgLS0tLS0tLS0tLQogICAgZGVmIGNhdGVnb3J5Q29udGVudChzZWxmLCB0aWQsIHBnLCBmaWx0ZXI9RmFsc2UsIGV4dGVuZD1Ob25lKToKICAgICAgICBwYWdlID0gbWF4KDEsIF9udW1iZXIocGcsIDEpKQogICAgICAgIHRpZCA9IF90ZXh0KHRpZCkKICAgICAgICBpZiBub3QgdGlkOgogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICBjYWNoZSA9IHNlbGYuX2xvYWRfZGlzaygpCiAgICAgICAgICAgICAgICByb3dzID0gX2hvbWVfbGlzdChjYWNoZS5nZXQoJ2hvbWUnKSwgc2VsZi5fYmFzZSgpKQogICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgcm93cyA9IFtdCiAgICAgICAgICAgIHJldHVybiB7J2xpc3QnOiByb3dzLCAncGFnZSc6IHBhZ2UsICdwYWdlY291bnQnOiAxLAogICAgICAgICAgICAgICAgICAgICdsaW1pdCc6IGxlbihyb3dzKSBvciAyMCwgJ3RvdGFsJzogbGVuKHJvd3MpfQogICAgICAgIGJ1Y2tldCA9IHNlbGYuX2xpdmVfYnVja2V0X29mX3RpZCh0aWQpCiAgICAgICAgaWYgYnVja2V0OgogICAgICAgICAgICByZXR1cm4gc2VsZi5fbGl2ZV9jYXRlZ29yeShidWNrZXQsIHBhZ2UpCiAgICAgICAgcXVlcnkgPSB7J3R5cGVfaWQnOiB0aWQsICdwYWdlJzogc3RyKHBhZ2UpLCAnc2l6ZSc6ICcyMCd9CiAgICAgICAgZXh0ID0gX25vcm1fZXh0ZW5kKGV4dGVuZCkKICAgICAgICBmb3Iga2V5IGluICgnY2xhc3MnLCAnYXJlYScsICd5ZWFyJywgJ2xhbmcnLCAnb3JkZXInKToKICAgICAgICAgICAgdmFsdWUgPSBleHQuZ2V0KGtleSkKICAgICAgICAgICAgaWYgaXNpbnN0YW5jZSh2YWx1ZSwgKHN0ciwgaW50KSkgYW5kIF90ZXh0KHZhbHVlKToKICAgICAgICAgICAgICAgIHF1ZXJ5W2tleV0gPSBfdGV4dCh2YWx1ZSkKICAgICAgICB0cnk6CiAgICAgICAgICAgIGRhdGEgPSBzZWxmLl9yZXF1ZXN0KCcvYXBpL3YxL3ZvZC9saXN0JywgcXVlcnkpCiAgICAgICAgICAgIHJldHVybiBfcGFnZV9yZXN1bHQoZGF0YSwgcGFnZSwgc2VsZi5fYmFzZSgpKQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb24gYXMgZXJyb3I6CiAgICAgICAgICAgIHJldHVybiB7J2xpc3QnOiBbXSwgJ3BhZ2UnOiBwYWdlLCAncGFnZWNvdW50JzogcGFnZSwKICAgICAgICAgICAgICAgICAgICAnbGltaXQnOiAyMCwgJ3RvdGFsJzogMCwgJ21zZyc6IHNlbGYuX2ZhaWwoZXJyb3IpfQoKICAgIGRlZiBzZWFyY2hDb250ZW50KHNlbGYsIGtleSwgcXVpY2s9RmFsc2UsIHBnPScxJyk6CiAgICAgICAgcGFnZSA9IG1heCgxLCBfbnVtYmVyKHBnLCAxKSkKICAgICAgICB0cnk6CiAgICAgICAgICAgIGRhdGEgPSBzZWxmLl9yZXF1ZXN0KCcvYXBpL3YxL3NlYXJjaCcsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIHsna3cnOiBfdGV4dChrZXkpLCAncGFnZSc6IHN0cihwYWdlKX0pCiAgICAgICAgICAgIHJldHVybiBfcGFnZV9yZXN1bHQoZGF0YSwgcGFnZSwgc2VsZi5fYmFzZSgpKQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb24gYXMgZXJyb3I6CiAgICAgICAgICAgIHJldHVybiB7J2xpc3QnOiBbXSwgJ3BhZ2UnOiBwYWdlLCAncGFnZWNvdW50JzogcGFnZSwKICAgICAgICAgICAgICAgICAgICAnbGltaXQnOiAyMCwgJ3RvdGFsJzogMCwgJ21zZyc6IHNlbGYuX2ZhaWwoZXJyb3IpfQoKICAgIGRlZiBzZWFyY2hDb250ZW50UGFnZShzZWxmLCBrZXksIHF1aWNrPUZhbHNlLCBwZz0nMScpOgogICAgICAgIHJldHVybiBzZWxmLnNlYXJjaENvbnRlbnQoa2V5LCBxdWljaywgcGcpCgogICAgIyAtLS0tLS0tLS0tIOivpuaDhSAtLS0tLS0tLS0tCiAgICBkZWYgX2ZldGNoX2RldGFpbChzZWxmLCB2aWQpOgogICAgICAgIHdpdGggc2VsZi5fbG9jazoKICAgICAgICAgICAgZW50cnkgPSBzZWxmLl9kZXRhaWxfY2FjaGUuZ2V0KHZpZCkKICAgICAgICAgICAgaWYgZW50cnkgYW5kIGVudHJ5WzBdID4gdGltZS50aW1lKCk6CiAgICAgICAgICAgICAgICByZXR1cm4gZW50cnlbMV0KICAgICAgICBkYXRhID0gc2VsZi5fcmVxdWVzdCgnL2FwaS92MS92b2QvZGV0YWlsLycgKyBzdHIodmlkKSkKICAgICAgICB3aXRoIHNlbGYuX2xvY2s6CiAgICAgICAgICAgIHNlbGYuX2RldGFpbF9jYWNoZVt2aWRdID0gKHRpbWUudGltZSgpICsgX0RFVEFJTF9UVEwsIGRhdGEpCiAgICAgICAgcmV0dXJuIGRhdGEKCiAgICAjIC0tLS0tLS0tLS0g55u05pKtIC0tLS0tLS0tLS0KICAgIGRlZiBfbGl2ZV9jaGFubmVscyhzZWxmKToKICAgICAgICB3aXRoIHNlbGYuX2xvY2s6CiAgICAgICAgICAgIGVudHJ5ID0gc2VsZi5fbGl2ZV9jYWNoZQogICAgICAgICAgICBpZiBlbnRyeSBhbmQgZW50cnlbMF0gPiB0aW1lLnRpbWUoKToKICAgICAgICAgICAgICAgIHJldHVybiBlbnRyeVsxXQogICAgICAgIGRhdGEgPSBzZWxmLl9yZXF1ZXN0KCcvYXBpL3YxL2xpdmUvY2hhbm5lbHMnKQogICAgICAgIHJvd3MgPSBbXQogICAgICAgIGZvciBncm91cCBpbiAoZGF0YSBpZiBpc2luc3RhbmNlKGRhdGEsIGxpc3QpIGVsc2UgW10pOgogICAgICAgICAgICBpZiBub3QgaXNpbnN0YW5jZShncm91cCwgZGljdCk6CiAgICAgICAgICAgICAgICBjb250aW51ZQogICAgICAgICAgICBnbmFtZSA9IF90ZXh0KGdyb3VwLmdldCgnbmFtZScpKQogICAgICAgICAgICBjaGFucyA9IGdyb3VwLmdldCgnY2hhbm5lbHMnKQogICAgICAgICAgICBmb3IgY2hhbiBpbiAoY2hhbnMgaWYgaXNpbnN0YW5jZShjaGFucywgbGlzdCkgZWxzZSBbXSk6CiAgICAgICAgICAgICAgICBpZiBub3QgaXNpbnN0YW5jZShjaGFuLCBkaWN0KToKICAgICAgICAgICAgICAgICAgICBjb250aW51ZQogICAgICAgICAgICAgICAgY2lkID0gX3RleHQoY2hhbi5nZXQoJ2lkJykpCiAgICAgICAgICAgICAgICBpZiBub3QgY2lkOgogICAgICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgICAgICAgICByb3dzLmFwcGVuZCh7J2dyb3VwJzogZ25hbWUsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgJ2lkJzogY2lkLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICduYW1lJzogX3RleHQoY2hhbi5nZXQoJ25hbWUnKSksCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgJ3VybCc6IF90ZXh0KGNoYW4uZ2V0KCd1cmwnKSksCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgJ2xvZ28nOiBfdGV4dChjaGFuLmdldCgnbG9nbycpKX0pCiAgICAgICAgd2l0aCBzZWxmLl9sb2NrOgogICAgICAgICAgICBzZWxmLl9saXZlX2NhY2hlID0gKHRpbWUudGltZSgpICsgX0xJVkVfVFRMLCByb3dzKQogICAgICAgIHJldHVybiByb3dzCgogICAgQHN0YXRpY21ldGhvZAogICAgZGVmIF9saXZlX2J1Y2tldF9vZl90aWQodGlkKToKICAgICAgICBmb3IgdGlkXywgX25hbWUsIGJ1Y2tldCBpbiBfTElWRV9CVUNLRVRTOgogICAgICAgICAgICBpZiB0aWQgPT0gdGlkXzoKICAgICAgICAgICAgICAgIHJldHVybiBidWNrZXQKICAgICAgICByZXR1cm4gJycKCiAgICBkZWYgX2xpdmVfY2F0ZWdvcnkoc2VsZiwgYnVja2V0LCBwYWdlKToKICAgICAgICBzaXplID0gMjAKICAgICAgICB0cnk6CiAgICAgICAgICAgIHJvd3MgPSBbY2hhbiBmb3IgY2hhbiBpbiBzZWxmLl9saXZlX2NoYW5uZWxzKCkKICAgICAgICAgICAgICAgICAgICBpZiBfbGl2ZV9idWNrZXQoY2hhblsnbmFtZSddKSA9PSBidWNrZXRdCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbiBhcyBlcnJvcjoKICAgICAgICAgICAgcmV0dXJuIHsnbGlzdCc6IFtdLCAncGFnZSc6IHBhZ2UsICdwYWdlY291bnQnOiAxLAogICAgICAgICAgICAgICAgICAgICdsaW1pdCc6IHNpemUsICd0b3RhbCc6IDAsICdtc2cnOiBzZWxmLl9mYWlsKGVycm9yKX0KICAgICAgICBzdGFydCA9IChwYWdlIC0gMSkgKiBzaXplCiAgICAgICAgaXRlbXMgPSBbXQogICAgICAgIGZvciBjaGFuIGluIHJvd3Nbc3RhcnQ6c3RhcnQgKyBzaXplXToKICAgICAgICAgICAgaXRlbXMuYXBwZW5kKHsndm9kX2lkJzogX0xJVkVfVEFHICsgY2hhblsnaWQnXSwKICAgICAgICAgICAgICAgICAgICAgICAgICAndm9kX25hbWUnOiBjaGFuWyduYW1lJ10gb3IgY2hhblsnaWQnXSwKICAgICAgICAgICAgICAgICAgICAgICAgICAndm9kX3BpYyc6IGNoYW5bJ2xvZ28nXSwKICAgICAgICAgICAgICAgICAgICAgICAgICAndm9kX3JlbWFya3MnOiBjaGFuWydncm91cCddfSkKICAgICAgICByZXR1cm4geydsaXN0JzogaXRlbXMsICdwYWdlJzogcGFnZSwKICAgICAgICAgICAgICAgICdwYWdlY291bnQnOiBtYXgoMSwgKGxlbihyb3dzKSArIHNpemUgLSAxKSAvLyBzaXplKSwKICAgICAgICAgICAgICAgICdsaW1pdCc6IHNpemUsICd0b3RhbCc6IGxlbihyb3dzKX0KCiAgICBkZWYgX2xpdmVfZGV0YWlsKHNlbGYsIGxpdmVfaWQpOgogICAgICAgIGNpZCA9IHN0cihfbGl2ZV9jaWQobGl2ZV9pZCkpCiAgICAgICAgbmFtZSwgbG9nbywgZ3JvdXAgPSBjaWQsICcnLCAnJwogICAgICAgIGZvciBjaGFuIGluIHNlbGYuX2xpdmVfY2hhbm5lbHMoKToKICAgICAgICAgICAgaWYgY2hhblsnaWQnXSA9PSBjaWQ6CiAgICAgICAgICAgICAgICBuYW1lID0gY2hhblsnbmFtZSddIG9yIGNpZAogICAgICAgICAgICAgICAgbG9nbyA9IGNoYW5bJ2xvZ28nXQogICAgICAgICAgICAgICAgZ3JvdXAgPSBjaGFuWydncm91cCddCiAgICAgICAgICAgICAgICBicmVhawogICAgICAgIHJldHVybiB7J3ZvZF9pZCc6IF9MSVZFX1RBRyArIGNpZCwKICAgICAgICAgICAgICAgICd2b2RfbmFtZSc6IG5hbWUsCiAgICAgICAgICAgICAgICAndm9kX3BpYyc6IGxvZ28sCiAgICAgICAgICAgICAgICAndm9kX3JlbWFya3MnOiBncm91cCBvciBfTElWRV9OQU1FLAogICAgICAgICAgICAgICAgJ3R5cGVfbmFtZSc6IF9MSVZFX05BTUUsCiAgICAgICAgICAgICAgICAndm9kX3BsYXlfZnJvbSc6IF9MSVZFX05BTUUsCiAgICAgICAgICAgICAgICAndm9kX3BsYXlfdXJsJzogX0xJVkVfTkFNRSArICckJyArIF9MSVZFX1RBRyArIGNpZCwKICAgICAgICAgICAgICAgICd2b2RfY29udGVudCc6ICflrp7ml7bnm7Tmkq3popHpgZMnfQoKICAgIGRlZiBfbGl2ZV9wbGF5KHNlbGYsIGxpdmVfaWQpOgogICAgICAgIHRyeToKICAgICAgICAgICAgY2lkID0gc3RyKF9saXZlX2NpZChsaXZlX2lkKSkKICAgICAgICAgICAgY2hhbiA9IE5vbmUKICAgICAgICAgICAgZm9yIGl0ZW0gaW4gc2VsZi5fbGl2ZV9jaGFubmVscygpOgogICAgICAgICAgICAgICAgaWYgaXRlbVsnaWQnXSA9PSBjaWQ6CiAgICAgICAgICAgICAgICAgICAgY2hhbiA9IGl0ZW0KICAgICAgICAgICAgICAgICAgICBicmVhawogICAgICAgICAgICBpZiBjaGFuIGlzIE5vbmU6CiAgICAgICAgICAgICAgICByYWlzZSBfUHJvdG9FcnJvcign55u05pKt6aKR6YGT5LiN5a2Y5ZyoJykKICAgICAgICAgICAgdXJsID0gY2hhblsndXJsJ10KICAgICAgICAgICAgaWYgdXJsc3BsaXQodXJsKS5zY2hlbWUgbm90IGluICgnaHR0cCcsICdodHRwcycpOgogICAgICAgICAgICAgICAgZGF0YSA9IHNlbGYuX3JlcXVlc3QoJy9hcGkvdjEvbGl2ZS9yZXNvbHZlJywKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIHsnaWQnOiBjaWQsICd1cmwnOiB1cmx9KQogICAgICAgICAgICAgICAgdXJsID0gX3RleHQoZGF0YS5nZXQoJ3VybCcpKSBpZiBpc2luc3RhbmNlKGRhdGEsIGRpY3QpIFwKICAgICAgICAgICAgICAgICAgICBlbHNlICcnCiAgICAgICAgICAgIHVybCA9IHVybC5zdHJpcCgpCiAgICAgICAgICAgIGlmIHVybHNwbGl0KHVybCkuc2NoZW1lIG5vdCBpbiAoJ2h0dHAnLCAnaHR0cHMnKToKICAgICAgICAgICAgICAgIHJhaXNlIF9Qcm90b0Vycm9yKCfnm7Tmkq3lnLDlnYDop6PmnpDlpLHotKUnKQogICAgICAgICAgICByZXR1cm4geydwYXJzZSc6IDAsICdwbGF5VXJsJzogJycsICd1cmwnOiB1cmwsCiAgICAgICAgICAgICAgICAgICAgJ2hlYWRlcic6IHsnVXNlci1BZ2VudCc6ICdva2h0dHAvMy4xMid9fQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb24gYXMgZXJyb3I6CiAgICAgICAgICAgIHJldHVybiB7J3BhcnNlJzogMCwgJ3BsYXlVcmwnOiAnJywgJ3VybCc6ICcnLCAnaGVhZGVyJzoge30sCiAgICAgICAgICAgICAgICAgICAgJ21zZyc6IHNlbGYuX2ZhaWwoZXJyb3IpfQoKICAgIGRlZiBkZXRhaWxDb250ZW50KHNlbGYsIGlkcyk6CiAgICAgICAgcmVzdWx0ID0gW10KICAgICAgICB0cnk6CiAgICAgICAgICAgIGZvciB2YWx1ZSBpbiBfbm9ybV9pZHMoaWRzKVs6NV06CiAgICAgICAgICAgICAgICBpZiBfaXNfbGl2ZV9pZCh2YWx1ZSk6CiAgICAgICAgICAgICAgICAgICAgcm93ID0gc2VsZi5fbGl2ZV9kZXRhaWwodmFsdWUpCiAgICAgICAgICAgICAgICAgICAgaWYgcm93OgogICAgICAgICAgICAgICAgICAgICAgICByZXN1bHQuYXBwZW5kKHJvdykKICAgICAgICAgICAgICAgICAgICBjb250aW51ZQogICAgICAgICAgICAgICAgdmlkID0gX251bWJlcih2YWx1ZSkKICAgICAgICAgICAgICAgIGlmIHZpZCA8PSAwOgogICAgICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgICAgICAgICBkYXRhID0gc2VsZi5fZmV0Y2hfZGV0YWlsKHZpZCkKICAgICAgICAgICAgICAgIHJvdyA9IF9kZXRhaWxfdm9kKGRhdGEsIHNlbGYuX2Jhc2UoKSkKICAgICAgICAgICAgICAgIGlmIHJvdzoKICAgICAgICAgICAgICAgICAgICByZXN1bHQuYXBwZW5kKHJvdykKICAgICAgICAgICAgcmV0dXJuIHsnbGlzdCc6IHJlc3VsdH0KICAgICAgICBleGNlcHQgRXhjZXB0aW9uIGFzIGVycm9yOgogICAgICAgICAgICByZXR1cm4geydsaXN0JzogcmVzdWx0LCAnbXNnJzogc2VsZi5fZmFpbChlcnJvcil9CgogICAgIyAtLS0tLS0tLS0tIOaSreaUviAtLS0tLS0tLS0tCiAgICBkZWYgcGxheWVyQ29udGVudChzZWxmLCBmbGFnLCBpZCwgdmlwRmxhZ3M9Tm9uZSk6CiAgICAgICAgaWYgX2lzX2xpdmVfaWQoaWQpOgogICAgICAgICAgICByZXR1cm4gc2VsZi5fbGl2ZV9wbGF5KGlkKQogICAgICAgIHRyeToKICAgICAgICAgICAgdmlkLCBncm91cCwgZXBpc29kZSA9IF91bnBhY2tfZXBpc29kZShfdGV4dChpZCkpCiAgICAgICAgICAgIGRhdGEgPSBzZWxmLl9yZXF1ZXN0KAogICAgICAgICAgICAgICAgJy9hcGkvdjEvdm9kL3BsYXkvJWQvJWQvJWQnICUgKHZpZCwgZ3JvdXAgKyAxLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIGVwaXNvZGUgKyAxKSkKICAgICAgICAgICAgdmFsdWUgPSBkYXRhLmdldCgnZXBpc29kZScpIGlmIGlzaW5zdGFuY2UoZGF0YSwgZGljdCkgXAogICAgICAgICAgICAgICAgZWxzZSBOb25lCiAgICAgICAgICAgIGlmIG5vdCBpc2luc3RhbmNlKHZhbHVlLCBkaWN0KToKICAgICAgICAgICAgICAgIHJhaXNlIF9Qcm90b0Vycm9yKCfmnI3liqHlmajmnKrov5Tlm57mkq3mlL7kv6Hmga8nKQogICAgICAgICAgICBpZiB2YWx1ZS5nZXQoJ2VuY3J5cHRlZCcpIG9yIHZhbHVlLmdldCgnZHJtJyk6CiAgICAgICAgICAgICAgICByYWlzZSBfUHJvdG9FcnJvcign5q2k57q/6Lev6ZyA6KaB5Y6fIEFQUCDnmoTkuJPnlKjop6PnoIHlmagnKQogICAgICAgICAgICB1cmwgPSBfdGV4dCh2YWx1ZS5nZXQoJ3VybCcpKS5zdHJpcCgpCiAgICAgICAgICAgIGlmIHVybHNwbGl0KHVybCkuc2NoZW1lIG5vdCBpbiAoJ2h0dHAnLCAnaHR0cHMnKToKICAgICAgICAgICAgICAgIHJhaXNlIF9Qcm90b0Vycm9yKCfmkq3mlL7lnLDlnYDkuLrnqbrmiJbml6DmlYgnKQogICAgICAgICAgICBoZWFkZXJzID0gX21lZGlhX2hlYWRlcnMoZGF0YS5nZXQoJ2hlYWRlcnMnKSkKICAgICAgICAgICAgZm9yIGtleSwgaXRlbV92YWx1ZSBpbiBfbWVkaWFfaGVhZGVycygKICAgICAgICAgICAgICAgICAgICB2YWx1ZS5nZXQoJ2hlYWRlcnMnKSkuaXRlbXMoKToKICAgICAgICAgICAgICAgIGZvciBvbGRfa2V5IGluIGxpc3QoaGVhZGVycyk6CiAgICAgICAgICAgICAgICAgICAgaWYgb2xkX2tleS5sb3dlcigpID09IGtleS5sb3dlcigpOgogICAgICAgICAgICAgICAgICAgICAgICBkZWwgaGVhZGVyc1tvbGRfa2V5XQogICAgICAgICAgICAgICAgaGVhZGVyc1trZXldID0gaXRlbV92YWx1ZQogICAgICAgICAgICB3aXRoIHNlbGYuX2xvY2s6CiAgICAgICAgICAgICAgICBpZiBsZW4oc2VsZi5fcmVzb2x2ZWQpID49IDEyODoKICAgICAgICAgICAgICAgICAgICBzZWxmLl9yZXNvbHZlZC5wb3AoKQogICAgICAgICAgICAgICAgc2VsZi5fcmVzb2x2ZWQuYWRkKHVybCkKICAgICAgICAgICAgcmV0dXJuIHsncGFyc2UnOiAwLCAncGxheVVybCc6ICcnLCAndXJsJzogdXJsLAogICAgICAgICAgICAgICAgICAgICdoZWFkZXInOiBoZWFkZXJzfQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb24gYXMgZXJyb3I6CiAgICAgICAgICAgIHJldHVybiB7J3BhcnNlJzogMCwgJ3BsYXlVcmwnOiAnJywgJ3VybCc6ICcnLCAnaGVhZGVyJzoge30sCiAgICAgICAgICAgICAgICAgICAgJ21zZyc6IHNlbGYuX2ZhaWwoZXJyb3IpfQoKICAgICMgLS0tLS0tLS0tLSDmnYLpobkgLS0tLS0tLS0tLQogICAgZGVmIGlzVmlkZW9Gb3JtYXQoc2VsZiwgdXJsKToKICAgICAgICBpZiBub3QgaXNpbnN0YW5jZSh1cmwsIHN0cik6CiAgICAgICAgICAgIHJldHVybiBGYWxzZQogICAgICAgIHdpdGggc2VsZi5fbG9jazoKICAgICAgICAgICAgaWYgdXJsIGluIHNlbGYuX3Jlc29sdmVkOgogICAgICAgICAgICAgICAgcmV0dXJuIFRydWUKICAgICAgICB0cnk6CiAgICAgICAgICAgIHJldHVybiBib29sKHJlLnNlYXJjaChyJ1wuKG0zdTh8bXA0fG1wZHxmbHZ8bWt2fHRzKSQnLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgdXJsc3BsaXQodXJsKS5wYXRoLCByZS5JKSkKICAgICAgICBleGNlcHQgVmFsdWVFcnJvcjoKICAgICAgICAgICAgcmV0dXJuIEZhbHNlCgogICAgZGVmIG1hbnVhbFZpZGVvQ2hlY2soc2VsZik6CiAgICAgICAgcmV0dXJuIEZhbHNlCgogICAgZGVmIGFjdGlvbihzZWxmLCBhY3Rpb24pOgogICAgICAgIGlmIGFjdGlvbiA9PSAndmVyc2lvbic6CiAgICAgICAgICAgIHJldHVybiAnJXMgJXMgLyBidWlsZCAlZCcgJSAoX1NJVEVfTkFNRSwgQVBQX1ZFUlNJT04sCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgQVBQX0JVSUxEKQogICAgICAgIHJldHVybiBzZWxmLmxhc3RfZXJyb3IgaWYgYWN0aW9uID09ICdzdGF0dXMnIGVsc2UgJycKCiAgICBkZWYgbGl2ZUNvbnRlbnQoc2VsZiwgdXJsKToKICAgICAgICByZXR1cm4ge30KCiAgICBkZWYgbG9jYWxQcm94eShzZWxmLCBwYXJhbSk6CiAgICAgICAgcmV0dXJuIFs0MDQsICd0ZXh0L3BsYWluJywgJycsIHt9LCAwXQoKICAgIGRlZiBkZXN0cm95KHNlbGYpOgogICAgICAgIHRyeToKICAgICAgICAgICAgaWYgc2VsZi5jbGllbnQgaXMgbm90IE5vbmU6CiAgICAgICAgICAgICAgICBzZWxmLmNsaWVudC5jbG9zZSgpCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgcGFzcwogICAgICAgIHdpdGggc2VsZi5fbG9jazoKICAgICAgICAgICAgc2VsZi5fZGV0YWlsX2NhY2hlLmNsZWFyKCkKICAgICAgICAgICAgc2VsZi5fcmVzb2x2ZWQuY2xlYXIoKQo=",
}

def _py_source_bytes(name: str) -> Optional[bytes]:
    import base64 as _b64m
    e = _PY_SOURCES_B64.get(name)
    if not e:
        return None
    try:
        return _b64m.b64decode(e)
    except Exception:
        return None

def _py_site(host_header: str, proto: str = "http") -> List[Dict[str, Any]]:
    base = "%s://%s" % (proto, host_header)
    return [
        {"key": "yezi4k", "name": "椰子4K | py加载器", "type": 3,
         "api": base + "/py/yezi4k.py", "searchable": 1, "quickSearch": 1, "filterable": 0},
        {"key": "muqixinghe", "name": "幕启星河 | py加载器", "type": 3,
         "api": base + "/py/muqixinghe.py", "searchable": 1, "quickSearch": 1, "filterable": 0},
    ]

def build_py_config(host_header: str, proto: str = "http") -> Dict[str, Any]:
    base = "%s://%s" % (proto, host_header)
    spider = base + "/spider.jar"
    if _JAR_MD5:
        spider += ";md5;" + _JAR_MD5
    return {
        "spider": spider,
        "sites": [
            {"key": "mediahub", "name": "MediaHub资源库", "type": 1,
             "api": base + "/api.php/provide/vod/", "searchable": 1, "quickSearch": 1, "filterable": 0},
        ] + _py_site(host_header, proto),
        "lives": [], "parses": [], "flags": [], "wallpaper": "",
        "warningText": "影视仓 py 加载器源（椰子4K / 幕启星河） + MediaHub资源库 · 本配置由 mediahub_host.py 本地生成",
    }

# ===================== Emby 层 · py 源桥接（椰子4K / 幕启星河） =====================
# 把两个 py 源作为两个 Emby 虚拟库接入：浏览走它们的分类/搜索，播放用 playerContent
# 解出的直链 302（不经过 Render 代理）。所有结果带短 TTL 缓存，py 工作最多 2 线程并发。
_PYV = {"yezi4k": "椰子4K", "muqixinghe": "幕启星河"}
_PYSPI: Dict[str, Any] = {}
_PYSPI_LOCK = threading.Lock()
_PYV_CACHE: Dict[str, Tuple[float, Any]] = {}
_PYV_LOCK = threading.Lock()
_PYSPI_SEM = threading.BoundedSemaphore(2)
_PYSPI_SEMS: Dict[str, Any] = {}
_PYSPI_SEMS_LOCK = threading.Lock()

def _py_sem(name: str):
    with _PYSPI_SEMS_LOCK:
        s = _PYSPI_SEMS.get(name)
        if s is None:
            s = threading.BoundedSemaphore(2)
            _PYSPI_SEMS[name] = s
        return s

def _py_net(name: str, timeout: float):
    """拿该源自己的并发名额（最多等 timeout 秒）；拿不到返回 None，调用方立刻回缓存/空。"""
    s = _py_sem(name)
    return s if s.acquire(timeout=timeout) else None

def _py_net_done(s) -> None:
    try:
        if s is not None:
            s.release()
    except Exception:
        pass
_PYWARMED = 0.0

def _py_spider(name: str):
    with _PYSPI_LOCK:
        sp = _PYSPI.get(name)
        if sp is not None:
            return sp
    data = _py_source_bytes(name)
    if not data:
        return None
    try:
        import types
        mod = types.ModuleType("_mhub_py_" + name)
        exec(compile(data.decode("utf-8"), "/py/%s.py" % name, "exec"), mod.__dict__)
        sp = mod.Spider()
        sp.init('')
        with _PYSPI_LOCK:
            _PYSPI[name] = sp
        print("[host] py spider %s ready" % name)
        return sp
    except Exception as exc:
        print("[host] py spider %s init failed: %s" % (name, exc))
        return None

_PYWARM_LOCK = threading.Lock()
_PYWARM_RUNNING = False

def _warm_details() -> None:
    """webdav 正常时后台把各库首页条目详情填进 _EMBY_DET_CACHE，挂了也能兜底。"""
    time.sleep(6)
    classes = get_classes()
    for c in classes:
        tid = str(c.get("type_id") or "")
        if not tid:
            continue
        try:
            data = handle_vod({"ac": ["videolist"], "t": [tid], "pg": ["1"]}, "{BASE}")
        except Exception:
            continue
        for vod in (data.get("list") or [])[:15]:
            if isinstance(vod, dict):
                try:
                    _emby_vod_detail(str(vod.get("vod_id") or ""))
                except Exception:
                    pass
        time.sleep(0.5)

def _py_warm() -> None:
    """后台预热：加载 spider → 取各视图分类（落盘）→ 预取每个视图首页（进 900s 分类缓存）。"""
    global _PYWARM_RUNNING, _PYWARMED
    with _PYWARM_LOCK:
        if _PYWARM_RUNNING:
            return
        _PYWARM_RUNNING = True
    _PYWARMED = time.time()

    def _run():
        global _PYWARM_RUNNING
        try:
            names = list(_PYV)
            # 先只取「分类清单」（1 个小请求/源），尽快让 Emby 视图出齐 10 个 py 库
            for n in names:
                try:
                    _py_view_classes_fetch(n)
                except Exception:
                    pass
                time.sleep(0.3)
            # 再预取每个视图首页（进 900s 分类缓存，点开秒开）
            for n in names:
                for c in _py_view_classes(n):
                    tid = str(c.get("type_id"))
                    try:
                        items, _total = _py_list_items("pyv:%s:%s" % (n, tid), 0, 50, "")
                    except Exception:
                        items = []
                    # 囤 15 条详情进磁盘缓存（上游健康时 0.2s/条；挂了则自动跳过，不影响首页）
                    _fails = 0
                    for it in items[:15]:
                        iid = str(it.get("Id") or "")
                        if iid.startswith("pyi:%s:" % n):
                            try:
                                if _py_detail(n, iid.split(":")[2], wait=8.0):
                                    _fails = 0
                                else:
                                    _fails += 1
                            except Exception:
                                _fails += 1
                            if _fails >= 3:   # 上游挂了：别干等，留给 stale 兜底
                                break
        except Exception as exc:
            print("[host] py warm: %s" % exc)
        finally:
            _PYWARM_RUNNING = False
    threading.Thread(target=_run, daemon=True).start()

def _py_views_all() -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for n in _PYV:
        for c in _py_view_classes(n):
            ct = "movies" if str(c.get("type_name")) in ("电影", "短剧") else "tvshows"
            out.append({
                "Name": "%s · %s" % (_PYV[n], str(c.get("type_name") or c.get("type_id"))),
                "Id": "pyv:%s:%s" % (n, c.get("type_id")),
                "ServerId": _EMBY_SID,
                "Type": "CollectionFolder",
                "CollectionType": ct,
                "IsFolder": True,
                "MediaType": "Unknown",
                "CanDelete": False,
                "CanDownload": False,
            })
    return out

PYV_CLASSES_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".pyv_classes.json")

# ---- py 源详情磁盘缓存（上游慢/挂时兜底：爆米花点开过的条目 0ms 出详情）----
PY_DET_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".py_details.json")
_PY_DET_MEM: Dict[str, Any] = {}          # key -> (ts, vod_or_None)
_PY_DET_FAIL_TTL = 60.0
_PY_DET_OK_TTL = 6.0 * 3600.0


def _py_det_load() -> None:
    global PY_DET_FILE
    PY_DET_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".py_details.json")
    try:
        if os.path.isfile(PY_DET_FILE):
            d = json.load(open(PY_DET_FILE, "r", encoding="utf-8"))
            _PY_DET_MEM.update(d)
    except Exception:
        pass


def _py_det_save(force_key: str = "") -> None:
    try:
        now = time.time()
        keep = {k: v for k, v in list(_PY_DET_MEM.items())
                if (v[1] and (now - v[0]) < _PY_DET_OK_TTL)
                or (not v[1] and (now - v[0]) < _PY_DET_FAIL_TTL)}
        if not keep:
            return
        tmp = PY_DET_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(keep, fh, ensure_ascii=False)
        os.replace(tmp, PY_DET_FILE)
    except Exception:
        pass


_py_det_load()

# ---- Emby 详情磁盘缓存（webdav 挂掉时兜底：点开过的条目仍能出详情/播放）----
_EMBY_DET_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".emby_details.json")
_EMBY_DET_CACHE: Dict[str, Tuple[float, Optional[Dict[str, Any]]]] = {}   # vid -> (ts, vod|None)
_EMBY_DET_LOCK = threading.Lock()
def _emby_det_load() -> None:
    global _EMBY_DET_CACHE
    try:
        if os.path.isfile(_EMBY_DET_FILE):
            d = json.load(open(_EMBY_DET_FILE, "r", encoding="utf-8"))
            _EMBY_DET_CACHE = {k: (float(v[0]), v[1]) for k, v in d.items()}
            print("[host] emby detail cache loaded: %d" % len(_EMBY_DET_CACHE))
    except Exception as exc:
        print("[host] emby detail cache load fail: %s" % exc)
def _emby_det_save() -> None:
    try:
        with _EMBY_DET_LOCK:
            snap = {k: [v[0], v[1]] for k, v in list(_EMBY_DET_CACHE.items())[-800:]}
        tmp = _EMBY_DET_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(snap, fh, ensure_ascii=False)
        os.replace(tmp, _EMBY_DET_FILE)
    except Exception as exc:
        print("[host] emby detail cache save fail: %s" % exc)
_PYV_CLASSES_DISK: Dict[str, Any] = {}

def _py_classes_disk_read() -> None:
    try:
        if os.path.isfile(PYV_CLASSES_FILE):
            d = json.load(open(PYV_CLASSES_FILE, "r", encoding="utf-8"))
            if isinstance(d, dict):
                _PYV_CLASSES_DISK.update(d)
    except Exception:
        pass

def _py_classes_disk_write() -> None:
    try:
        data = {}
        for k, v in _PYV_CLASSES_DISK.items():
            data[k] = v
        tmp = PYV_CLASSES_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False)
        os.replace(tmp, PYV_CLASSES_FILE)
    except Exception:
        pass

def _py_view_classes(name: str) -> List[Dict[str, Any]]:
    """只读缓存（内存 → 磁盘），绝不阻塞在网络上；缺缓存就唤醒后台预热。"""
    key = "cls:" + name
    now = time.time()
    with _PYV_LOCK:
        hit = _PYV_CACHE.get(key)
    if hit and (now - hit[0]) < 6 * 3600:
        return hit[1]
    d = _PYV_CLASSES_DISK.get(name)
    if isinstance(d, dict):
        cls = d.get("classes") or []
        ts = float(d.get("ts") or 0)
        with _PYV_LOCK:
            _PYV_CACHE[key] = (ts or now, cls)
        if now - ts >= 6 * 3600:
            _py_warm()
        return cls
    _py_warm()
    return []

def _py_view_classes_fetch(name: str) -> List[Dict[str, Any]]:
    """真正去爬（只在预热线程里调用）。"""
    sp = _py_spider(name)
    cls: List[Dict[str, Any]] = []
    if sp:
        _s = _py_net(name, 25)
        if _s is not None:
            try:
                r = sp.homeContent(False)
                cls = [c for c in (r.get("class") or [])
                       if isinstance(c, dict) and c.get("type_id") is not None
                       and "__lv_" not in str(c.get("type_id"))]
            except Exception as exc:
                print("[host] py views %s: %s" % (name, exc))
            finally:
                _py_net_done(_s)
    if cls:
        now = time.time()
        with _PYV_LOCK:
            _PYV_CACHE["cls:" + name] = (now, cls)
        _PYV_CLASSES_DISK[name] = {"ts": now, "classes": cls}
        _py_classes_disk_write()
    return cls

def _py_item_obj(name: str, vod: Dict[str, Any], vid: str) -> Dict[str, Any]:
    pic = str(vod.get("vod_pic") or "")
    if pic.startswith("{BASE}"):
        pic = pic.replace("{BASE}", "http://127.0.0.1")
    with _EMBY_PIC_LOCK:
        _EMBY_PIC["pyi:%s:%s" % (name, vid)] = pic
    d = _emby_item(vod, _emby_looks_series(vod))
    d["Id"] = "pyi:%s:%s" % (name, vid)
    return d

def _py_list_items(parent_id: str, start: int, limit: int, wd: str) -> Tuple[List[Any], int]:
    # py 季列表：se:<name>:<vid>:<season>
    if parent_id.startswith("se:"):
        p = parent_id.split(":")
        name, vid, season = p[1], p[2], int(p[3]) if len(p) > 3 else 1
        vod = _py_detail(name, vid)
        eps = _emby_episodes_from_vod(vod) if vod else []
        all_ep = [(i, e) for i, e in enumerate(eps) if int(e.get("season") or 1) == season]
        out = []
        for i, e in all_ep[start:start + limit]:
            d = _emby_episode_item(e, vod, i)
            d["Id"] = "pye:%s:%s:%d" % (name, vid, i)
            out.append(d)
        return out, len(all_ep)
    parts = parent_id.split(":")
    name = parts[1] if len(parts) > 2 else ""
    sp = _py_spider(name) if name in _PYV else None
    if not sp:
        return [], 0
    if wd:
        key = "search:%s|%s" % (name, wd)
        now = time.time()
        r = None
        with _PYV_LOCK:
            hit = _PYV_CACHE.get(key)
            if hit and (now - hit[0]) < 300:
                r = hit[1]
        if r is None:
            _s = _py_net(name, 10)
            if _s is not None:
                try:
                    r = sp.searchContent(wd, False) or {}
                except Exception:
                    r = {}
                finally:
                    _py_net_done(_s)
            else:
                r = {}
            if r:
                with _PYV_LOCK:
                    _PYV_CACHE[key] = (now, r)
        lst = [v for v in (r.get("list") or []) if isinstance(v, dict)]
        out = [_py_item_obj(name, v, str(v.get("vod_id") or "")) for v in lst]
        return out, len(out)
    tid = parts[2]
    spg = int(limit) if int(limit) > 0 else 20
    pnum = max(1, start // spg + 1)
    key = "cat:%s|%s|%d" % (name, tid, pnum)
    now = time.time()
    hit = None
    with _PYV_LOCK:
        hit = _PYV_CACHE.get(key)
    if hit and (now - hit[0]) < 900:
        lst, pcount = hit[1]
    else:
        lst, pcount, r = [], 1, {}
        _s = _py_net(name, 10)
        if _s is not None:
            try:
                r = sp.categoryContent(tid, str(pnum), True, {}) or {}
                lst = [v for v in (r.get("list") or []) if isinstance(v, dict)]
                pcount = max(1, int(r.get("pagecount") or 1))
                with _PYV_LOCK:
                    _PYV_CACHE[key] = (now, (lst, pcount))
                    if len(_PYV_CACHE) > 500:
                        for k in list(_PYV_CACHE)[:100]:
                            _PYV_CACHE.pop(k, None)
            except Exception as exc:
                print("[host] py category %s|%s: %s" % (name, tid, exc))
            finally:
                _py_net_done(_s)
    total = pcount * spg
    out = []
    for v in lst:
        d = _py_item_obj(name, v, str(v.get("vod_id") or ""))
        out.append(d)
    return out, total

def _py_detail(name: str, vid: str, wait: float = 10.0) -> Optional[Dict[str, Any]]:
    key = "det:" + name + "|" + vid
    now = time.time()
    # 1) 磁盘缓存优先（上游慢/挂时，点开过的条目 0ms 出详情）
    with _PYV_LOCK:
        mem = _PY_DET_MEM.get(key)
        if mem:
            ttl = _PY_DET_OK_TTL if mem[1] else _PY_DET_FAIL_TTL
            if (now - mem[0]) < ttl:
                return mem[1]
            # 过期但有旧成功值：直接回旧值（不重新打上游；播放直链会随 302 实时解析）
            if mem[1]:
                return mem[1]
    stale = mem[1] if (mem and mem[1]) else None        # 失败时的兜底
    stale_ts = mem[0] if (mem and mem[1]) else 0.0      # 旧成功的时间戳
    sp = _py_spider(name)
    vod: Optional[Dict[str, Any]] = None
    if sp:
        _s = _py_net(name, wait)
        if _s is not None:
            try:
                d = sp.detailContent([vid]) or {}
                lst = d.get("list") or []
                if lst:
                    vod = lst[0]
            except Exception as exc:
                # 网络异常不二次重试：上游挂时一次超时（~35s）后直接走 stale 兜底，
                # 避免爆米花/预热被 70s+ 的请求堵死
                print("[host] py detail %s|%s: %s" % (name, vid, exc))
            finally:
                _py_net_done(_s)
    with _PYV_LOCK:
        _PYV_CACHE[key] = (now, vod)
        if len(_PYV_CACHE) > 400:
            for k in list(_PYV_CACHE)[:100]:
                _PYV_CACHE.pop(k, None)
        # 2) 写内存+磁盘详情缓存（成功 6h 有效；失败 60s 内不再打上游）
        if vod:
            _PY_DET_MEM[key] = (now, vod)
        elif stale:
            _PY_DET_MEM[key] = (stale_ts, stale)   # 保留旧成功时间戳，继续兜底
        else:
            _PY_DET_MEM[key] = (now, None)
    _py_det_save(force_key=key)
    if vod:
        return vod
    # 3) 上游失败但有过成功缓存 → 回旧值兜底（爆米花仍能出数据）
    return stale or None

def _py_resolve(name: str, vod: Dict[str, Any], ep: Dict[str, Any]) -> str:
    raw = str(ep.get("url") or "")
    if raw.startswith("http"):
        return raw
    if not raw:
        return ""
    key = "url:%s|%s|ep%s" % (name, str(vod.get("vod_id") or ""), ep.get("index", ""))
    now = time.time()
    with _PYV_LOCK:
        hit = _PYV_CACHE.get(key)
        if hit and (now - hit[0]) < 600:
            return hit[1]
    sp = _py_spider(name)
    url = ""
    if sp and raw:
        fl = str(vod.get("vod_play_from") or "").split("$$$")[0]
        _s = _py_net(name, 12)
        if _s is not None:
            try:
                pr = sp.playerContent(fl, raw, None) or {}
                url = str(pr.get("url") or "")
            except Exception as exc:
                print("[host] py resolve %s|%s: %s" % (name, key, exc))
            finally:
                _py_net_done(_s)
    with _PYV_LOCK:
        _PYV_CACHE[key] = (now, url)
        if len(_PYV_CACHE) > 400:
            for k in list(_PYV_CACHE)[:100]:
                _PYV_CACHE.pop(k, None)
    return url

def _py_ep_parts(item_id: str) -> Tuple[str, str, int]:
    p = item_id.split(":")
    return p[1], p[2], int(p[3]) if len(p) > 3 else 0

def _py_media_source(ep: Dict[str, Any], number: int, item_id: str, base: str) -> Dict[str, Any]:
    name = item_id.split(":")[1] if item_id.count(":") >= 2 else ""
    vid = item_id.split(":")[2] if item_id.count(":") >= 3 else ""
    sp = _py_spider(name)
    url = ""
    if sp:
        vodc = _py_detail(name, vid) or {}
        fl = str(vodc.get("vod_play_from") or "").split("$$$")[0]
        r0 = str(ep.get("url") or "")
        key = "url:%s|%s|ep%s" % (name, vid, ep.get("index", number))
        now = time.time()
        with _PYV_LOCK:
            hit = _PYV_CACHE.get(key)
            if hit and (now - hit[0]) < 600:
                url = hit[1]
            else:
                url = ""
        if not url:
            if r0.startswith("http"):
                url = r0
            else:
                _s = _py_net(name, 12)
                if _s is not None:
                    try:
                        pr = sp.playerContent(fl, r0, None) or {}
                        url = str(pr.get("url") or "")
                    except Exception:
                        url = ""
                    finally:
                        _py_net_done(_s)
                if url:
                    with _PYV_LOCK:
                        _PYV_CACHE[key] = (now, url)
    ext = os.path.splitext(urllib.parse.urlparse(url).path)[1].lstrip(".").lower() or "mkv"
    msid = hashlib.md5(("%s|%d" % (item_id, number)).encode("utf-8", "ignore")).hexdigest()[:16]
    return {
        "Id": msid,
        "Name": str(ep.get("name") or ("%d" % (number + 1))),
        "Path": url,
        "Protocol": "Http",
        "Container": ext,
        "Size": 0, "Bitrate": 0, "RunTimeTicks": 0,
        "SupportsDirectStream": True, "SupportsDirectPlay": True, "SupportsTranscoding": False,
        "IsInfiniteStream": False, "IsRemote": True,
        "DirectStreamUrl": "%s/emby/Videos/%s/stream?static=true&MediaSourceId=%s&api_key=%s"
                           % (base, urllib.parse.quote(item_id), msid, _EMBY_TOKEN),
        "MediaStreams": [
            {"Index": 0, "Type": "Video", "Codec": "h264", "IsInterlaced": False, "IsDefault": True,
             "IsExternal": False},
            {"Index": 1, "Type": "Audio", "Codec": "aac", "IsDefault": True, "IsExternal": False},
        ],
        "MediaAttachments": [], "Formats": [], "RequiredHttpHeaders": {},
    }

def _py_item_detail(item_id: str, base: str) -> Optional[Dict[str, Any]]:
    if item_id.startswith("pye:"):
        name, vid, num = _py_ep_parts(item_id)
        vod = _py_detail(name, vid)
        if not vod:
            return None
        eps = _emby_episodes_from_vod(vod)
        if not (0 <= num < len(eps)):
            return None
        ep = _emby_episode_item(eps[num], vod, num)
        ep["Id"] = item_id
        ep["MediaSources"] = [_py_media_source(eps[num], num, item_id, base)]
        ep["Path"] = str(eps[num].get("url") or "")
        ep["Overview"] = str(vod.get("vod_remarks") or "")
        return ep
    name, vid = item_id.split(":")[1], item_id.split(":")[2]
    vod = _py_detail(name, vid)
    if not vod:
        return None
    eps = _emby_episodes_from_vod(vod)
    item = _py_item_obj(name, vod, vid)
    item["Overview"] = str(vod.get("vod_content") or vod.get("vod_remarks") or "")
    lines = _py_lines(vod)
    multi_line_movie = len(lines) > 1 and max(lines.values()) == 1
    item["Series"] = (not multi_line_movie) and len(eps) > 1
    if multi_line_movie or len(eps) <= 1:
        # 单片（含多线路）：直接给 MediaSources，不按季展示
        if eps:
            item["MediaSources"] = [_py_media_source(e, i, item_id, base) for i, e in enumerate(eps[:4])]
            item["Path"] = str(eps[0].get("url") or "")
    else:
        seasons: Dict[int, str] = {}
        for e in eps:
            s = int(e.get("season") or 1)
            seasons[s] = seasons.get(s, "") or (e.get("season_name") or "")
        item["Seasons"] = [{"Id": "se:%s:%s:%d" % (name, vid, s)} for s in sorted(seasons)]
        item["EpisodeCount"] = len(eps)
        item["RecursiveItemCount"] = len(eps)
    return item

def _py_lines(vod: Dict[str, Any]) -> Dict[int, int]:
    """$$$ 分隔的是「线路」：{线路序: 该线路集数}。"""
    lines: Dict[int, int] = {}
    for e in _emby_episodes_from_vod(vod):
        s = int(e.get("season") or 1)
        lines[s] = lines.get(s, 0) + 1
    return lines

def _py_playback_info(item_id: str, base: str) -> Dict[str, Any]:
    if item_id.startswith("pye:"):
        name, vid, num = _py_ep_parts(item_id)
        vod = _py_detail(name, vid)
        eps = _emby_episodes_from_vod(vod) if vod else []
        if eps and 0 <= num < len(eps):
            src = _py_media_source(eps[num], num, item_id, base)
            if src.get("Path"):
                return {"MediaSources": [src],
                        "PlaySessionId": "ps-" + hashlib.md5(item_id.encode()).hexdigest()[:12],
                        "ErrorCode": "Success"}
        return {"MediaSources": [], "PlaySessionId": "ps", "ErrorCode": "NoMediaError"}
    name, vid = item_id.split(":")[1], item_id.split(":")[2]
    vod = _py_detail(name, vid)
    eps = _emby_episodes_from_vod(vod) if vod else []
    lines = _py_lines(vod)
    multi_line_movie = len(lines) > 1 and max(lines.values()) == 1   # 多线路单片（幕启星河电影）
    if multi_line_movie or len(eps) <= 8:
        # 电影 / 短片（线路或集数少）：解析全部（封顶 8 条），客户端直接选线路播
        srcs = [_py_media_source(e, i, item_id, base) for i, e in enumerate(eps[:8])]
    else:
        # 真剧集（>8 集）：绝不预解析 20+ 集（那会串行打上游 60s+，爆米花直接超时）。
        # 立即返回 NoMediaError，客户端钻进季/集（pye:）后按单集解析，毫秒级。
        return {"MediaSources": [], "PlaySessionId": "ps", "ErrorCode": "NoMediaError"}
    srcs = [x for x in srcs if x.get("Path")]
    return {"MediaSources": srcs,
            "PlaySessionId": "ps-" + hashlib.md5(vid.encode()).hexdigest()[:12],
            "ErrorCode": "Success" if srcs else "NoMediaError"}

def _py_stream_url(item_id: str, base: str) -> str:
    if item_id.startswith("pye:"):
        name, vid, num = _py_ep_parts(item_id)
    else:
        name, vid, num = item_id.split(":")[1], item_id.split(":")[2], 0
    vod = _py_detail(name, vid)
    if not vod:
        return ""
    eps = _emby_episodes_from_vod(vod)
    if not eps:
        return ""
    idx = num if 0 <= num < len(eps) else 0
    e = eps[idx]
    raw = str(e.get("url") or "")
    if raw.startswith("http"):
        return raw
    sp = _py_spider(name)
    if not sp:
        return ""
    fl = str(vod.get("vod_play_from") or "").split("$$$")[0]
    try:
        pr = sp.playerContent(fl, raw, None) or {}
        return str(pr.get("url") or "")
    except Exception as exc:
        print("[host] py stream %s|%s: %s" % (name, vid, exc))
        return ""

def _py_image(item_id: str, base: str, qs: Dict[str, List[str]]) -> Tuple[str, Any, int]:
    pic = ""
    with _EMBY_PIC_LOCK:
        pic = _EMBY_PIC.get(item_id, "")
        if not pic and item_id.startswith("pye:"):
            pp2 = item_id.split(":")
            if len(pp2) >= 3:
                pic = _EMBY_PIC.get("pyi:%s:%s" % (pp2[1], pp2[2]), "")
    if not pic:
        pp = item_id.split(":")
        vod = _py_detail(pp[1], pp[2], wait=0.4) if len(pp) >= 3 else None
        pic = str((vod or {}).get("vod_pic") or "")
        if pic:
            with _EMBY_PIC_LOCK:
                _EMBY_PIC["pyi:%s:%s" % (pp[1], pp[2])] = pic
    if not pic:
        # 无海报：302 到占位封面（/cover.png?t=名称），避免 404 让客户端判"没数据"
        nm = str(((vod or {}) if isinstance(vod, dict) else {}).get("vod_name") or item_id.split(":")[-1])
        return ("redirect", base + "/cover.png?t=" + urllib.parse.quote(str(nm), safe=""), 302)
    if pic.startswith("{BASE}"):
        pic = pic.replace("{BASE}", base)
    data, ctype = _fetch_image(pic)
    if data:
        return ("bytes", (data, ctype), 200)
    return ("redirect", pic, 302)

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
    }] + _py_site(host_header, proto) + list(bundle.get("sites") or [])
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
        ] + _py_site(host_header, proto),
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
  <li><b>影视仓 py 加载器源（椰子4K / 幕启星河，type:3）：</b><code>__BASE__/py.json</code>（爬虫：<code>__BASE__/py/yezi4k.py</code> · <code>__BASE__/py/muqixinghe.py</code>）</li>
  <li><b>Emby 客户端（爆米花 / SenPlayer / CapyPlayer）：</b>服务器地址 <code>__BASE__</code>，用户名密码随便填（里面含 9 个 MediaHub 库 + 12 个「免扫4K」库 + 10 个「py 源」库：椰子4K / 幕启星河）</li>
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
                try:
                    _EMBY_TRACE.append("EMBY %s %s -> %s %.0fms" % (
                        self.command, _epath[-56:], _status, (time.time() - self._t0) * 1000))
                    del _EMBY_TRACE[:-20]
                except Exception:
                    pass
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
            if path.startswith("/py/"):
                import base64 as _b64m
                raw = urllib.parse.unquote(path[len("/py/"):]).split("?")[0]
                nm = raw[:-3] if raw.endswith(".py") else raw
                data = _py_source_bytes(nm)
                if data:
                    self._send(data, "text/x-python; charset=utf-8", max_age=3600)
                else:
                    self._send_json({"code": 0, "msg": "py source unavailable: %s" % nm}, 404)
                return
            if path == "/py.json":
                host = self.headers.get("Host") or ("127.0.0.1:%d" % PORT)
                proto = self.headers.get("X-Forwarded-Proto") or "http"
                self._send_json(build_py_config(host, proto))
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
                    "emby_recent": list(_EMBY_TRACE[-20:]),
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
    # py 源：先读磁盘上的视图分类（上次跑过的），启动 8s 后后台预热
    try:
        _py_classes_disk_read()
    except Exception:
        pass
    try:
        _emby_det_load()
    except Exception:
        pass
    def _py_boot_warm():
        time.sleep(3)
        try:
            _py_warm()
        except Exception:
            pass
        try:
            _warm_details()
        except Exception:
            pass
    threading.Thread(target=_py_boot_warm, daemon=True).start()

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

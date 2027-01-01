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
    _hide_base = _dav_upstream_dead()   # 上游 123pan CDN 死 → 基础库播不了，先从库列表隐藏（探测恢复后自动放回）
    for c in classes:
        if _hide_base:
            break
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


_SERIES_HINT_RE = re.compile(
    r"(第\s*[0-9一二三四五六七八九十]{1,4}\s*季|第\s*\d+\s*[集话期]|更新至|集全|完结"
    r"|会员看全集|共\s*\d+\s*[集话]|全\s*\d+\s*[集话]|连载)")
_ONE_EP_RE = re.compile(r"全\s*1\s*[集话]")


def _emby_looks_series(vod: Dict[str, Any]) -> bool:
    s = "%s %s" % (str(vod.get("vod_name") or ""), str(vod.get("vod_remarks") or ""))
    if _ONE_EP_RE.search(s):
        return False              # 「全1集」是单片，不是剧集
    return bool(_SERIES_HINT_RE.search(s))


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
    item_id = _emby_canon_item_id(item_id)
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


# ---- 客户端 id 别名：影视仓对 椰子4K 条目发 i4k:<vid>（实测 i4k:62254），桥接回 pyi:yezi4k:<vid> ----
_PY_ID_ALIAS = {"i4k": "pyi:yezi4k"}

def _emby_canon_item_id(item_id: str) -> str:
    item_id = str(item_id or "")
    if ":" in item_id:
        pfx = item_id.split(":", 1)[0]
        alt = _PY_ID_ALIAS.get(pfx)
        if alt:
            return alt + item_id[len(pfx):]
    return item_id

# ---- 上游字节流存活探测（webdav.fucku.top → 123pan CDN）----
# CDN 无下载权限（403 50002）时基础库全线不可播；探测到死就快速失败，别让玩家干等/黑屏
_DAV_PROBE = {"alive": None, "ts": 0.0, "detail": "", "probing": False}
_DAV_ERR_MSG = "MediaHub 上游（webdav.fucku.top → 123pan CDN）暂无下载权限（403 50002），基础库暂不可播；请改用 免扫4K / 椰子4K 库"

def _dav_probe_once() -> bool:
    """取基础库代表文件的 1 字节（自动跟随 302，看最终状态码）。
    候选必须从本地快照（handle_vod）取，不能走 _emby_list_items —— 上游死时它被「隐藏」门禁拦空，
    再回退到写死的 id 会探到免扫4K（okemby）上而误判 alive。"""
    import urllib.request, urllib.error
    vids = []
    for tid in ("2", "5", "1"):
        try:
            data = handle_vod({"ac": ["videolist"], "t": [tid], "pg": ["1"]}, "")
            for vod in (data.get("list") or [])[:4]:
                if isinstance(vod, dict) and vod.get("vod_id"):
                    vids.append(str(vod.get("vod_id")))
        except Exception:
            pass
        if vids:
            break
    urls = []
    for vid in vids[:4]:
        try:
            u = _emby_stream_url(vid, "")
        except Exception:
            u = ""
        if u and ("webdav.fucku.top" in u or u.startswith("/play")):
            urls.append((vid, u))
    if not urls:
        _DAV_PROBE.update(ts=time.time(), detail="probe: no webdav candidate")
        return _DAV_PROBE["alive"] is True     # 取不到基础库候选 → 不改状态
    last = ""
    for vid, u in urls[:3]:
        req = urllib.request.Request(u, headers={"Range": "bytes=0-0", "User-Agent": "MediaHubProbe/1.0"})
        try:
            r = urllib.request.urlopen(req, timeout=25)
            r.read(1)
            _DAV_PROBE.update(alive=True, ts=time.time(), detail="probe %s -> alive" % vid)
            return True
        except urllib.error.HTTPError as ex:
            body = ""
            try:
                body = ex.read(120).decode("utf-8", "replace")
            except Exception:
                pass
            if ex.code in (401, 403, 410):
                # 明确的「无权限/已失效」才算死（123pan CDN 50002 → 403）
                _DAV_PROBE.update(alive=False, ts=time.time(),
                                  detail="probe %s -> HTTP %s %s" % (vid, ex.code, body[:80].replace("\n", " ")))
                return False
            last = "HTTP %s %s" % (ex.code, body[:60].replace("\n", " "))
            continue                 # 其它错误码 → 换下一个候选
        except Exception as exc:
            last = str(exc)[:60]
            continue                 # 超时/网络错 ≠ 上游死：换下一个候选，别把基础库误隐藏
    # 没有明确结论（全超时/网络错）→ 维持上次状态，不改 alive
    _DAV_PROBE.update(ts=time.time(), detail="probe inconclusive: %s" % last)
    return _DAV_PROBE["alive"] is True

_DAV_PROBE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".dav_probe.json")

def _dav_probe_disk_load() -> None:
    try:
        with open(_DAV_PROBE_FILE, "r", encoding="utf-8") as f:
            d = json.load(f)
        if isinstance(d, dict) and d.get("alive") is not None:
            _DAV_PROBE.update(alive=bool(d.get("alive")), ts=float(d.get("ts") or 0),
                              detail=str(d.get("detail") or ""))
    except Exception:
        pass

def _dav_probe_disk_save() -> None:
    try:
        with open(_DAV_PROBE_FILE, "w", encoding="utf-8") as f:
            json.dump({"alive": _DAV_PROBE["alive"], "ts": _DAV_PROBE["ts"],
                       "detail": _DAV_PROBE["detail"]}, f, ensure_ascii=False)
    except Exception:
        pass

def _dav_probe_refresh() -> bool:
    r = _dav_probe_once()
    _dav_probe_disk_save()
    return r

def _dav_probe_kick() -> None:
    if _DAV_PROBE["probing"]:
        return
    _DAV_PROBE["probing"] = True
    def _run():
        try:
            _dav_probe_refresh()
        except Exception as exc:
            _DAV_PROBE.update(alive=False, ts=time.time(), detail="probe error: %s" % str(exc)[:60])
        finally:
            _DAV_PROBE["probing"] = False
    threading.Thread(target=_run, daemon=True).start()

def _dav_upstream_dead() -> bool:
    """已知上游字节流死则 True；未知时乐观 False 并顺手后台探测。"""
    now = time.time()
    if _DAV_PROBE["alive"] is None or now - _DAV_PROBE["ts"] > 300:
        _dav_probe_kick()
        if _DAV_PROBE["alive"] is None:
            return False
    return _DAV_PROBE["alive"] is False

def _dav_probe_loop() -> None:
    """每 5 分钟探一次上游字节流，避免状态长期未知。"""
    while True:
        time.sleep(300)
        if not _DAV_PROBE["probing"]:
            try:
                _dav_probe_refresh()
            except Exception:
                pass

def _emby_playback_info(item_id: str, base: str) -> Dict[str, Any]:
    item_id = _emby_canon_item_id(item_id)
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
            if _dav_upstream_dead():
                return {"MediaSources": [], "PlaySessionId": "ps", "ErrorCode": "NoMediaError",
                        "ErrorMessage": _DAV_ERR_MSG}
            return {"MediaSources": [_emby_media_source(eps[num], num, item_id, base)],
                    "PlaySessionId": "ps-%s" % hashlib.md5(item_id.encode()).hexdigest()[:12],
                    "ErrorCode": "Success"}
        return {"MediaSources": [], "PlaySessionId": "ps", "ErrorCode": "NoMediaError"}
    if len(eps) > 1:
        return {"MediaSources": [], "PlaySessionId": "ps", "ErrorCode": "NoMediaError"}
    srcs = [_emby_media_source(e, i, vid, base) for i, e in enumerate(eps)]
    if srcs and _dav_upstream_dead():
        return {"MediaSources": [], "PlaySessionId": "ps", "ErrorCode": "NoMediaError",
                "ErrorMessage": _DAV_ERR_MSG}
    return {"MediaSources": srcs,
            "PlaySessionId": "ps-%s" % hashlib.md5(vid.encode()).hexdigest()[:12],
            "ErrorCode": "Success" if srcs else "NoMediaError"}


def _emby_filter_items(items: List[Any], extra: Optional[Dict[str, str]]) -> Tuple[List[Any], bool]:
    """按 IncludeItemTypes / ExcludeItemTypes / IsMovie / IsSeries 过滤（客户端「分类」筛选会带这些）。
    返回 (过滤后 items, 是否发生了过滤)。"""
    if not extra:
        return items, False
    inc = [x.strip().lower() for x in (extra.get("IncludeItemTypes") or "").split(",") if x.strip()]
    exc = [x.strip().lower() for x in (extra.get("ExcludeItemTypes") or "").split(",") if x.strip()]
    is_movie = str(extra.get("IsMovie") or "").lower() == "true"
    is_series = str(extra.get("IsSeries") or "").lower() == "true"
    if not inc and not exc and not is_movie and not is_series:
        return items, False
    out = []
    for it in items:
        t = str(it.get("Type") or "").lower()
        if inc and t not in inc:
            continue
        if exc and t in exc:
            continue
        if is_movie and t != "movie":
            continue
        if is_series and t != "series":
            continue
        out.append(it)
    return out, True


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
    if not parent_id and not wd:
        # 不带 ParentId 的"全站"请求（部分客户端首页这么拿）：当「最新资源」处理，别回空
        parent_id = "lib:1"
    if _dav_upstream_dead() and (parent_id.startswith("lib:") or (parent_id == "" and not wd)):
        return [], 0          # 基础库上游死（123pan CDN 403）→ 播不了，先隐藏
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
        if _dav_upstream_dead():
            # 基础库搜索来自 webdav 快照 → 上游死时只回免扫4K 的搜索结果
            try:
                return _okemby_list("", 0, limit, wd)
            except Exception:
                return [], 0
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


_M3U8_CACHE: Dict[str, Tuple[float, bytes]] = {}


def _m3u8_proxy(url: str, base: str) -> Optional[bytes]:
    """http 明文 m3u8 → 由宿主(https)吐出改好的 playlist。
    - 子播放列表 / 分片若是 http 明文 → 改成走本宿主 /emby/m3u8?u=<url>（文本代理，几 KB）
    - https 的分片原样保留（绝大多数分片是 https CDN）"""
    now = time.time()
    hit = _M3U8_CACHE.get(url)
    if hit and (now - hit[0]) < 120:
        return hit[1]
    try:
        req = urllib.request.Request(url, headers={"User-Agent": _DOUBAN_UA})
        with urllib.request.urlopen(req, timeout=8) as r:
            txt = r.read(2 * 1024 * 1024).decode("utf-8", "ignore")
    except Exception as exc:
        print("[host] m3u8 取回失败 %s: %s" % (url[:60], exc))
        if hit:
            return hit[1]
        return None
    if "#EXTM3U" not in txt[:200]:
        print("[host] m3u8 内容异常 %s: %s" % (url[:60], txt[:80].replace("\n", " ")))
        if hit:
            return hit[1]
        return None

    def _wrap(u: str) -> str:
        """http 的改成走本宿主代理；https 原样"""
        if u.startswith("http://"):
            return base.rstrip("/") + "/emby/m3u8?u=" + urllib.parse.quote(u, safe="")
        return u

    out = []
    for ln in txt.splitlines():
        st = ln.strip()
        if not st:
            out.append(ln)
            continue
        if st.startswith("#"):
            def _fix(m):
                u = m.group(1)
                if not u.startswith("http"):
                    u = urllib.parse.urljoin(url, u)
                return 'URI="%s"' % _wrap(u)
            out.append(re.sub(r'URI="([^"]+)"', _fix, ln))
            continue
        if not st.startswith("http"):
            st = urllib.parse.urljoin(url, st)
        out.append(_wrap(st))
    data = ("\n".join(out) + "\n").encode("utf-8")
    if len(_M3U8_CACHE) > 200:
        _M3U8_CACHE.clear()
    _M3U8_CACHE[url] = (now, data)
    return data

def _stream_reply(url: str, base: str = "") -> Tuple[str, Any, int]:
    """统一的 stream 响应：http 明文 m3u8 → 200 文本（https 宿主代理）；其余 → 302。"""
    if not url:
        return ("json", {"error": "no url"}, 404)
    if url.startswith("http://") and "m3u8" in url.lower():
        data = _m3u8_proxy(url, base or "https://mediahub-sg-9jyy.onrender.com")
        if data:
            return ("m3u8", data, 200)
    return ("redirect", url, 302)

def _emby_stream_reply(item_id: str, base: str) -> Tuple[str, Any, int]:
    """Emby stream 统一入口：基础库（webdav）上游死时直接 502 说明，别 302 到死链让客户端干等。"""
    url = _emby_stream_url(item_id, base)
    if url and _dav_upstream_dead() and ("webdav.fucku.top" in url or url.startswith("/play")):
        return ("json", {"error": _DAV_ERR_MSG}, 502)
    return _stream_reply(url, base)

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

    # ---- m3u8 文本代理（http 明文子播放列表 → https）----
    if p == "/m3u8" or p.startswith("/m3u8?"):
        u = _first(qs, "u", default="")
        if not u.startswith("http"):
            return ("json", {"error": "bad u"}, 400)
        data = _m3u8_proxy(u, base)
        if data:
            return ("m3u8", data, 200)
        return ("json", {"error": "m3u8 fetch fail"}, 502)

    # ---- UserViews（部分客户端拿媒体库列表用这个，等价 /Users/{id}/Views）----
    if p == "/UserViews" or p.startswith("/UserViews/") or p == "/Users/UserViews":
        vs = _emby_views()
        return ("json", {"Items": vs, "TotalRecordCount": len(vs)}, 200)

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
            items, _flt = _emby_filter_items(items, extra)
            if _flt:
                total = len(items)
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
        if len(parts) >= 2 and parts[1] in ("Resume", "NextUp"):
            return ("json", {"Items": [], "TotalRecordCount": 0}, 200)
        if len(parts) == 2 and parts[1] == "Latest":
            items, _t = _emby_list_items("lib:1", 0, 24, "", base)
            return ("json", items, 200)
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
            items, total = _emby_list_items(parent, start, limit, wd, base, extra)
            items, _flt = _emby_filter_items(items, extra)
            if _flt:
                total = len(items)
            return ("json", {"Items": items, "TotalRecordCount": total, "StartIndex": start}, 200)
        iid = parts[1]
        rest = "/".join(parts[2:])
        if rest == "PlaybackInfo":
            return ("json", _emby_playback_info(iid, base), 200)
        if rest.startswith("Images/"):
            return _emby_image(iid, qs, base)
        if rest == "stream" or rest.startswith("stream"):
            return _emby_stream_reply(iid, base)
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
            return _emby_stream_reply(iid, base)
        return ("json", {}, 200)

    # ---- 剧集 ----
    if parts and parts[0] == "Shows":
        sid = _emby_canon_item_id(parts[1] if len(parts) > 1 else "")
        rest = "/".join(parts[2:])
        if sid.startswith("pyi:"):
            # py 源剧集：/Shows/{pyi}/Seasons、/Shows/{pyi}/Episodes、/Shows/{pyi}
            ip = sid.split(":")
            if len(ip) >= 3:
                nm, vnum = ip[1], _py_vid_dec(ip[2])
                vnum_e = _py_vid_enc(vnum)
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
                        "Id": "se:%s:%s:%d" % (nm, vnum_e, s),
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
                        it["Id"] = "pye:%s:%s:%d" % (nm, vnum_e, i)
                        it["SeriesId"] = sid
                        it["SeasonId"] = "se:%s:%s:%d" % (nm, vnum_e, int(e.get("season") or 1))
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
    item_id = _emby_canon_item_id(item_id)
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
    item_id = _emby_canon_item_id(item_id)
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
# py 爬虫以 base64 内嵌，伺服在 /py/<name>.py；配置里作为 type:3 站点（api 指向 .py URL）。
# yezi4k   = 椰子4K（纯标准库，影视仓 py 加载器可直接跑）
_PY_SOURCES_B64 = {
    "yezi4k": "IyAtKi0gY29kaW5nOiB1dGYtOCAtKi0KIyDmpLDlrZA0SyBUVkJveCBQeXRob24g5rqQ77yIZ1JQQytwcm90b2J1Zu+8jOe6r+agh+WHhuW6k++8muaJi+WGmSBIVFRQLzLjgIFFZDI1NTE544CBWDI1NTE544CBQUVT77yJCiMgNEvni6zlrrbnur/nva7liY3vvJvml6DmiavnoIHnvZHnm5jot6/nur/jgIIKaW1wb3J0IHNvY2tldCwgc3NsLCBvcyBhcyBfb3MsIGJhc2U2NCBhcyBfYjY0LCBzdHJ1Y3QsIHRpbWUsIGhhc2hsaWIsIGhtYWMsIGJhc2U2NCwganNvbiwgb3MsIHVybGxpYi5yZXF1ZXN0LCB1cmxsaWIucGFyc2UsIGd6aXAsIGlvLCBzZWNyZXRzLCBzdHJpbmcsIHRocmVhZGluZwoKUEtHPSJjb20uYXNqZGhqaGQubWdkLnA0IjsgVkVSPSIxLjAuMyI7IFNBRkU9IkFLZ0NNNEM2RUNHQTRzazBHemVyU3ZxaDJvRjlwX2ZwIgpCT09UPVsiaHR0cDovL29zcy54bi0tdmhxNTA0YTFveHBzaWpreS5jb20veWV6aS50eHQiLCJodHRwczovLzE4NDg0NjMwOTIuY2RuLjEyM2Nsb3VkZGlzay5jb20vMTg0ODQ2MzA5Mi9jY3QveWV6aS50eHQiLCJodHRwczovLzE4NDQyODMyODYuY2RuLjEyM2Nsb3VkZGlzay5jb20vMTg0NDI4MzI4Ni95eWJmeXluYi95ZXppLnR4dCJdCgojIEFFUyBlbmNyeXB0IHB1cmUKZGVmIF9nZl9tdWwoYSxiKToKICAgIHI9MAogICAgd2hpbGUgYjoKICAgICAgICBpZiBiJjE6IHJePWEKICAgICAgICBhPSgoYTw8MSleMHgxYikmMHhmZiBpZiBhJjB4ODAgZWxzZSAoYTw8MSkmMHhmZjsgYj4+PTEKICAgIHJldHVybiByCmRlZiBfZ2ZfaW52KGEpOgogICAgaWYgYT09MDogcmV0dXJuIDAKICAgIHI9MQogICAgZm9yIF8gaW4gcmFuZ2UoMjU0KTogcj1fZ2ZfbXVsKHIsYSkKICAgIHJldHVybiByClNCT1g9W10KZm9yIGkgaW4gcmFuZ2UoMjU2KToKICAgIHg9X2dmX2ludihpKTsgcz14CiAgICBmb3IgXyBpbiByYW5nZSg0KToKICAgICAgICB4PSgoeDw8MSl8KHg+PjcpKSYweGZmOyBzXj14CiAgICBTQk9YLmFwcGVuZCgoc14weDYzKSYweGZmKQphc3NlcnQgU0JPWFswXT09MHg2MyBhbmQgU0JPWFsxXT09MHg3YyBhbmQgU0JPWFsweDUzXT09MHhlZApSQ09OPVsxLDIsNCw4LDE2LDMyLDY0LDEyOCwyNyw1NCwxMDgsMjE2LDE3MSw3N10KZGVmIGFlc19rZXlfZXhwYW5kKGtleSk6CiAgICBOaz1sZW4oa2V5KS8vNDsgTnI9TmsrNjsgdz1bbGlzdChrZXlbaSo0OmkqNCs0XSkgZm9yIGkgaW4gcmFuZ2UoTmspXQogICAgZm9yIGkgaW4gcmFuZ2UoTmssNCooTnIrMSkpOgogICAgICAgIHQ9bGlzdCh3W2ktMV0pCiAgICAgICAgaWYgaSVOaz09MDoKICAgICAgICAgICAgdD1bU0JPWFt0WzFdXV5SQ09OW2kvL05rLTFdLFNCT1hbdFsyXV0sU0JPWFt0WzNdXSxTQk9YW3RbMF1dXQogICAgICAgIGVsaWYgTms+NiBhbmQgaSVOaz09NDoKICAgICAgICAgICAgdD1bU0JPWFtjXSBmb3IgYyBpbiB0XQogICAgICAgIHcuYXBwZW5kKFt3W2ktTmtdW2pdXnRbal0gZm9yIGogaW4gcmFuZ2UoNCldKQogICAgcmV0dXJuIHcsTnIKZGVmIGFlc19lbmNyeXB0X2Jsb2NrKGtleSxibG9jayk6CiAgICB3LE5yPWFlc19rZXlfZXhwYW5kKGtleSkKICAgIHM9W1tibG9ja1tyKzQqY10gZm9yIGMgaW4gcmFuZ2UoNCldIGZvciByIGluIHJhbmdlKDQpXQogICAgZGVmIGFkZChybmQpOgogICAgICAgIGZvciBjIGluIHJhbmdlKDQpOgogICAgICAgICAgICBmb3IgciBpbiByYW5nZSg0KTogc1tyXVtjXV49d1tybmQqNCtjXVtyXQogICAgZGVmIHN1YigpOgogICAgICAgIGZvciByIGluIHJhbmdlKDQpOgogICAgICAgICAgICBmb3IgYyBpbiByYW5nZSg0KTogc1tyXVtjXT1TQk9YW3Nbcl1bY11dCiAgICBkZWYgc2hpZnQoKToKICAgICAgICBmb3IgciBpbiByYW5nZSgxLDQpOiBzW3JdPXNbcl1bcjpdK3Nbcl1bOnJdCiAgICBkZWYgeHRpbWUoYSk6IHJldHVybiAoKGE8PDEpXjB4MWIpJjB4ZmYgaWYgYSYweDgwIGVsc2UgKGE8PDEpJjB4ZmYKICAgIGRlZiBtaXgoKToKICAgICAgICBmb3IgYyBpbiByYW5nZSg0KToKICAgICAgICAgICAgYT1bc1tyXVtjXSBmb3IgciBpbiByYW5nZSg0KV0KICAgICAgICAgICAgc1swXVtjXT14dGltZShhWzBdKV54dGltZShhWzFdKV5hWzFdXmFbMl1eYVszXQogICAgICAgICAgICBzWzFdW2NdPWFbMF1eeHRpbWUoYVsxXSleeHRpbWUoYVsyXSleYVsyXV5hWzNdCiAgICAgICAgICAgIHNbMl1bY109YVswXV5hWzFdXnh0aW1lKGFbMl0pXnh0aW1lKGFbM10pXmFbM10KICAgICAgICAgICAgc1szXVtjXT14dGltZShhWzBdKV5hWzBdXmFbMV1eYVsyXV54dGltZShhWzNdKQogICAgYWRkKDApCiAgICBmb3Igcm5kIGluIHJhbmdlKDEsTnIpOgogICAgICAgIHN1YigpO3NoaWZ0KCk7bWl4KCk7YWRkKHJuZCkKICAgIHN1YigpO3NoaWZ0KCk7YWRkKE5yKQogICAgcmV0dXJuIGJ5dGVzKHNbcl1bY10gZm9yIGMgaW4gcmFuZ2UoNCkgZm9yIHIgaW4gcmFuZ2UoNCkpCmRlZiBhZXNfZWNiX2I2NChrZXlfc3RyLHBsYWluKToKICAgIGtleT1rZXlfc3RyLmVuY29kZSgpOyBkYXRhPXBsYWluLmVuY29kZSgpCiAgICBwYWQ9MTYtbGVuKGRhdGEpJTE2OyBkYXRhKz1ieXRlcyhbcGFkXSkqcGFkCiAgICByZXR1cm4gYmFzZTY0LmI2NGVuY29kZShiJycuam9pbihhZXNfZW5jcnlwdF9ibG9jayhrZXksZGF0YVtpOmkrMTZdKSBmb3IgaSBpbiByYW5nZSgwLGxlbihkYXRhKSwxNikpKS5kZWNvZGUoKQoKIyBFZDI1NTE5IHB1cmUKX2I9MjU2OyBfcT0yKioyNTUtMTk7IF9sPTIqKjI1MisyNzc0MjMxNzc3NzM3MjM1MzUzNTg1MTkzNzc5MDg4MzY0ODQ5MwpfZD0tMTIxNjY1KnBvdygxMjE2NjYsX3EtMixfcSklX3E7IF9JPXBvdygyLChfcS0xKS8vNCxfcSkKX0J5PTQqcG93KDUsX3EtMixfcSklX3E7IF9CeD1wb3coKF9CeSpfQnktMSkqcG93KF9kKl9CeSpfQnkrMSxfcS0yLF9xKSVfcSwoX3ErMykvLzgsX3EpCmlmIChfQngqX0J4LSgoX0J5Kl9CeS0xKSpwb3coX2QqX0J5Kl9CeSsxLF9xLTIsX3EpKSklX3EhPTA6IF9CeD1fQngqX0klX3EKaWYgX0J4JjE6IF9CeD1fcS1fQngKX0I9W19CeCVfcSxfQnklX3FdCmRlZiBfZWRfYWRkKFAsUSk6CiAgICB4MSx5MT1QO3gyLHkyPVE7IHQ9X2QqeDEqeDIqeTEqeTIlX3EKICAgIHJldHVybiBbKHgxKnkyK3gyKnkxKSpwb3coMSt0LF9xLTIsX3EpJV9xLCh5MSp5Mit4MSp4MikqcG93KDEtdCxfcS0yLF9xKSVfcV0KZGVmIF9lZF9tdWwoUCxlKToKICAgIFE9WzAsMV0KICAgIHdoaWxlIGU+MDoKICAgICAgICBpZiBlJjE6IFE9X2VkX2FkZChRLFApCiAgICAgICAgUD1fZWRfYWRkKFAsUCk7IGU+Pj0xCiAgICByZXR1cm4gUQpkZWYgX2VkX2VuY29kZShQKToKICAgIHgseT1QOyBiaXRzPVsoeT4+aSkmMSBmb3IgaSBpbiByYW5nZSgyNTUpXStbeCYxXQogICAgcmV0dXJuIGJ5dGVzKHN1bShiaXRzW2kqOCtqXTw8aiBmb3IgaiBpbiByYW5nZSg4KSkgZm9yIGkgaW4gcmFuZ2UoMzIpKQpkZWYgX2VkX3NjYWxhcihzZWVkKToKICAgIGg9aGFzaGxpYi5zaGE1MTIoc2VlZCkuZGlnZXN0KCk7IGE9aW50LmZyb21fYnl0ZXMoaFs6MzJdLCdsaXR0bGUnKQogICAgYSY9ICgxPDwyNTQpLTg7IGF8PSgxPDwyNTQpOyByZXR1cm4gYSxoCmRlZiBlZF9wdWJsaWMoc2VlZCk6CiAgICBhLF89X2VkX3NjYWxhcihzZWVkKTsgcmV0dXJuIF9lZF9lbmNvZGUoX2VkX211bChfQixhKSkKZGVmIGVkX3NpZ24oc2VlZCxtc2cpOgogICAgYSxoPV9lZF9zY2FsYXIoc2VlZCk7IHBrPV9lZF9lbmNvZGUoX2VkX211bChfQixhKSkKICAgIHI9aW50LmZyb21fYnl0ZXMoaGFzaGxpYi5zaGE1MTIoaFszMjpdK21zZykuZGlnZXN0KCksJ2xpdHRsZScpJV9sCiAgICBSPV9lZF9lbmNvZGUoX2VkX211bChfQixyKSkKICAgIGs9aW50LmZyb21fYnl0ZXMoaGFzaGxpYi5zaGE1MTIoUitwayttc2cpLmRpZ2VzdCgpLCdsaXR0bGUnKSVfbAogICAgUz0ocitrKmEpJV9sCiAgICByZXR1cm4gUitTLnRvX2J5dGVzKDMyLCdsaXR0bGUnKQoKZGVmIHgyNTUxOShzY2FsYXIsdV9ieXRlcyk6CiAgICBwPTIqKjI1NS0xOTsgYTI0PTEyMTY2NQogICAgaz1ieXRlYXJyYXkoc2NhbGFyKTsga1swXSY9MjQ4OyBrWzMxXSY9MTI3OyBrWzMxXXw9NjQKICAgIG49aW50LmZyb21fYnl0ZXMoaywnbGl0dGxlJyk7IHU9aW50LmZyb21fYnl0ZXModV9ieXRlcywnbGl0dGxlJykmKCgxPDwyNTUpLTEpCiAgICB4MT11OyB4Mj0xOyB6Mj0wOyB4Mz11OyB6Mz0xOyBzd2FwPTAKICAgIGZvciB0IGluIHJhbmdlKDI1NCwtMSwtMSk6CiAgICAgICAgYml0PShuPj50KSYxOyBzd2FwXj1iaXQKICAgICAgICBpZiBzd2FwOiB4Mix4Mz14Myx4MjsgejIsejM9ejMsejIKICAgICAgICBzd2FwPWJpdAogICAgICAgIEE9KHgyK3oyKSVwOyBBQT1BKkElcDsgQj0oeDItejIpJXA7IEJCPUIqQiVwOyBFPShBQS1CQiklcAogICAgICAgIEM9KHgzK3ozKSVwOyBEPSh4My16MyklcDsgREE9RCpBJXA7IENCPUMqQiVwCiAgICAgICAgeDM9KERBK0NCKSoqMiVwOyB6Mz14MSooREEtQ0IpKioyJXA7IHgyPUFBKkJCJXA7IHoyPUUqKEFBK2EyNCpFKSVwCiAgICBpZiBzd2FwOiB4Mix4Mz14Myx4MjsgejIsejM9ejMsejIKICAgIHJldHVybiAoeDIqcG93KHoyLHAtMixwKSVwKS50b19ieXRlcygzMiwnbGl0dGxlJykKZGVmIHgyNTUxOV9wdWJsaWMoc2NhbGFyKTogcmV0dXJuIHgyNTUxOShzY2FsYXIsKDkpLnRvX2J5dGVzKDMyLCdsaXR0bGUnKSkKCmRlZiBoa2RmKGlrbSxpbmZvLG49MzIpOgogICAgcHJrPWhtYWMubmV3KGJ5dGVzKDMyKSxpa20saGFzaGxpYi5zaGEyNTYpLmRpZ2VzdCgpOyBvdXQ9YicnOyB0PWInJzsgaT0xCiAgICB3aGlsZSBsZW4ob3V0KTxuOgogICAgICAgIHQ9aG1hYy5uZXcocHJrLHQraW5mbytieXRlcyhbaV0pLGhhc2hsaWIuc2hhMjU2KS5kaWdlc3QoKTsgb3V0Kz10OyBpKz0xCiAgICByZXR1cm4gb3V0WzpuXQpkZWYgbm9uY2UoKToKICAgIGFscGhhPSIxMjM0NTY3ODkwQUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVphYmNkZWZnaGlqa2xtbm9wcXJzdHV2d3h5eiIKICAgIHJldHVybiAnJy5qb2luKHNlY3JldHMuY2hvaWNlKGFscGhhKSBmb3IgXyBpbiByYW5nZSgxNikpCgojIHByb3RvYnVmCmRlZiBwYl92YXJpbnQodik6CiAgICB2Jj0gKDE8PDY0KS0xOyBvdXQ9Ynl0ZWFycmF5KCkKICAgIHdoaWxlIFRydWU6CiAgICAgICAgYj12JjB4N2Y7IHY+Pj03CiAgICAgICAgaWYgdjogb3V0LmFwcGVuZChifDB4ODApCiAgICAgICAgZWxzZTogb3V0LmFwcGVuZChiKTsgYnJlYWsKICAgIHJldHVybiBieXRlcyhvdXQpCmNsYXNzIFBiOgogICAgZGVmIF9faW5pdF9fKHNlbGYpOiBzZWxmLmI9Ynl0ZWFycmF5KCkKICAgIGRlZiB2KHNlbGYsZix2YWwpOgogICAgICAgIHNlbGYuYis9cGJfdmFyaW50KGY8PDMpOyBzZWxmLmIrPXBiX3ZhcmludCh2YWwpOyByZXR1cm4gc2VsZgogICAgZGVmIHMoc2VsZixmLHZhbCk6CiAgICAgICAgaWYgdmFsIGlzIE5vbmUgb3IgdmFsPT0nJzogcmV0dXJuIHNlbGYKICAgICAgICBkPXZhbC5lbmNvZGUoKSBpZiBpc2luc3RhbmNlKHZhbCxzdHIpIGVsc2UgdmFsCiAgICAgICAgc2VsZi5iKz1wYl92YXJpbnQoKGY8PDMpfDIpOyBzZWxmLmIrPXBiX3ZhcmludChsZW4oZCkpOyBzZWxmLmIrPWQ7IHJldHVybiBzZWxmCiAgICBkZWYgZG9uZShzZWxmKTogcmV0dXJuIGJ5dGVzKHNlbGYuYikKZGVmIHBiX3JhdyhkYXRhKToKICAgIGZpZWxkcz17fTsgaT0wCiAgICBkZWYgcmVhZF92YXJpbnQoaSk6CiAgICAgICAgc2hpZnQ9MDsgcmVzdWx0PTAKICAgICAgICB3aGlsZSBUcnVlOgogICAgICAgICAgICBiPWRhdGFbaV07IGkrPTE7IHJlc3VsdHw9KGImMHg3Zik8PHNoaWZ0CiAgICAgICAgICAgIGlmIG5vdCBiJjB4ODA6IGJyZWFrCiAgICAgICAgICAgIHNoaWZ0Kz03CiAgICAgICAgcmV0dXJuIHJlc3VsdCxpCiAgICB3aGlsZSBpPGxlbihkYXRhKToKICAgICAgICB0YWcsaT1yZWFkX3ZhcmludChpKTsgZj10YWc+PjM7IHd0PXRhZyY3CiAgICAgICAgaWYgd3Q9PTA6IHZhbCxpPXJlYWRfdmFyaW50KGkpOyBmaWVsZHMuc2V0ZGVmYXVsdChmLFtdKS5hcHBlbmQoKHd0LHZhbCkpCiAgICAgICAgZWxpZiB3dD09MjoKICAgICAgICAgICAgbG4saT1yZWFkX3ZhcmludChpKTsgdmFsPWRhdGFbaTppK2xuXTsgaSs9bG47IGZpZWxkcy5zZXRkZWZhdWx0KGYsW10pLmFwcGVuZCgod3QsdmFsKSkKICAgICAgICBlbGlmIHd0PT0xOiB2YWw9ZGF0YVtpOmkrOF07IGkrPTg7IGZpZWxkcy5zZXRkZWZhdWx0KGYsW10pLmFwcGVuZCgod3QsdmFsKSkKICAgICAgICBlbGlmIHd0PT01OiB2YWw9ZGF0YVtpOmkrNF07IGkrPTQ7IGZpZWxkcy5zZXRkZWZhdWx0KGYsW10pLmFwcGVuZCgod3QsdmFsKSkKICAgICAgICBlbHNlOiBicmVhawogICAgcmV0dXJuIGZpZWxkcwpkZWYgZGVjb2RlX21zZyhkYXRhLHNjaGVtYSk6CiAgICBvdXQ9e30KICAgIGZvciBmLHZhbHMgaW4gcGJfcmF3KGRhdGEpLml0ZW1zKCk6CiAgICAgICAgc2NoPXNjaGVtYS5nZXQoZikKICAgICAgICBpZiBub3Qgc2NoOiBjb250aW51ZQogICAgICAgIG5hbWUsdHlwPXNjaFswXSxzY2hbMV07IHN1Yj1zY2hbMl0gaWYgbGVuKHNjaCk+MiBlbHNlIE5vbmUKICAgICAgICBkZWYgY29udih3dCx2YWwpOgogICAgICAgICAgICBpZiB0eXA9PSdzJzogcmV0dXJuIHZhbC5kZWNvZGUoJ3V0Zi04JywncmVwbGFjZScpIGlmIGlzaW5zdGFuY2UodmFsLGJ5dGVzKSBlbHNlIHN0cih2YWwpCiAgICAgICAgICAgIGlmIHR5cD09J2knOiByZXR1cm4gdmFsIGlmIGlzaW5zdGFuY2UodmFsLGludCkgZWxzZSBpbnQuZnJvbV9ieXRlcyh2YWwsJ2xpdHRsZScpCiAgICAgICAgICAgIGlmIHR5cD09J2InOiByZXR1cm4gYm9vbCh2YWwpCiAgICAgICAgICAgIGlmIHR5cD09J2QnOgogICAgICAgICAgICAgICAgaW1wb3J0IHN0cnVjdCBhcyBzdAogICAgICAgICAgICAgICAgaWYgd3Q9PTE6IHJldHVybiBzdC51bnBhY2soJzxkJyx2YWwpWzBdCiAgICAgICAgICAgICAgICBpZiB3dD09NTogcmV0dXJuIHN0LnVucGFjaygnPGYnLHZhbClbMF0KICAgICAgICAgICAgICAgIHJldHVybiBmbG9hdCh2YWwpCiAgICAgICAgICAgIGlmIHR5cCBpbiAoJ20nLCdybScpOiByZXR1cm4gZGVjb2RlX21zZyh2YWwsc3ViIG9yIHt9KQogICAgICAgICAgICBpZiB0eXA9PSdycyc6IHJldHVybiB2YWwuZGVjb2RlKCd1dGYtOCcsJ3JlcGxhY2UnKQogICAgICAgICAgICBpZiB0eXA9PSdtYXAnOgogICAgICAgICAgICAgICAgIyBtYXA8c3RyaW5nLHN0cmluZz4gZW50cnk6IDE9a2V5IDI9dmFsdWUKICAgICAgICAgICAgICAgIGU9cGJfcmF3KHZhbCk7IGs9ZS5nZXQoMSxbKDIsYicnKV0pWzBdWzFdLmRlY29kZSgndXRmLTgnLCdyZXBsYWNlJyk7IHY9ZS5nZXQoMixbKDIsYicnKV0pWzBdWzFdCiAgICAgICAgICAgICAgICByZXR1cm4gKGssIHYuZGVjb2RlKCd1dGYtOCcsJ3JlcGxhY2UnKSBpZiBpc2luc3RhbmNlKHYsYnl0ZXMpIGVsc2Ugc3RyKHYpKQogICAgICAgICAgICByZXR1cm4gdmFsCiAgICAgICAgaWYgdHlwPT0ncm0nOgogICAgICAgICAgICBvdXQuc2V0ZGVmYXVsdChuYW1lLFtdKS5hcHBlbmQoY29udigqdmFsc1swXSkgaWYgRmFsc2UgZWxzZSBkZWNvZGVfbXNnKHZhbHNbMF1bMV0sc3ViIG9yIHt9KSkgaWYgRmFsc2UgZWxzZSBOb25lCiAgICAgICAgICAgIG91dFtuYW1lXT1bZGVjb2RlX21zZyh2WzFdLHN1YiBvciB7fSkgZm9yIHYgaW4gdmFsc10KICAgICAgICBlbGlmIHR5cD09J3JzJzoKICAgICAgICAgICAgb3V0W25hbWVdPVt2WzFdLmRlY29kZSgndXRmLTgnLCdyZXBsYWNlJykgZm9yIHYgaW4gdmFsc10KICAgICAgICBlbGlmIHR5cD09J21hcCc6CiAgICAgICAgICAgIGQ9e30KICAgICAgICAgICAgZm9yIHd0LHZhbCBpbiB2YWxzOgogICAgICAgICAgICAgICAgayx2PWNvbnYod3QsdmFsKTsgZFtrXT12CiAgICAgICAgICAgIG91dFtuYW1lXT1kCiAgICAgICAgZWxzZToKICAgICAgICAgICAgb3V0W25hbWVdPWNvbnYoKnZhbHNbLTFdKQogICAgcmV0dXJuIG91dAoKIyBIVFRQMiBtaW5pbWFsClNUQVRJQz17JzphdXRob3JpdHknOjEsJzptZXRob2QnOjIsJzpwYXRoJzo0LCc6c2NoZW1lJzo2LCdhY2NlcHQtY2hhcnNldCc6MTUsJ2FjY2VwdC1lbmNvZGluZyc6MTYsJ2FjY2VwdC1sYW5ndWFnZSc6MTcsJ2FjY2VwdC1yYW5nZXMnOjE4LCdhY2NlcHQnOjE5LCdhY2Nlc3MtY29udHJvbC1hbGxvdy1vcmlnaW4nOjIwLCdhZ2UnOjIxLCdhbGxvdyc6MjIsJ2F1dGhvcml6YXRpb24nOjIzLCdjYWNoZS1jb250cm9sJzoyNCwnY29udGVudC1kaXNwb3NpdGlvbic6MjUsJ2NvbnRlbnQtZW5jb2RpbmcnOjI2LCdjb250ZW50LWxhbmd1YWdlJzoyNywnY29udGVudC1sZW5ndGgnOjI4LCdjb250ZW50LWxvY2F0aW9uJzoyOSwnY29udGVudC1yYW5nZSc6MzAsJ2NvbnRlbnQtdHlwZSc6MzEsJ2Nvb2tpZSc6MzIsJ2RhdGUnOjMzLCdldGFnJzozNCwnZXhwZWN0JzozNSwnZXhwaXJlcyc6MzYsJ2Zyb20nOjM3LCdob3N0JzozOCwnaWYtbWF0Y2gnOjM5LCdpZi1tb2RpZmllZC1zaW5jZSc6NDAsJ2lmLW5vbmUtbWF0Y2gnOjQxLCdpZi1yYW5nZSc6NDIsJ2lmLXVubW9kaWZpZWQtc2luY2UnOjQzLCdsYXN0LW1vZGlmaWVkJzo0NCwnbGluayc6NDUsJ2xvY2F0aW9uJzo0NiwnbWF4LWZvcndhcmRzJzo0NywncHJveHktYXV0aGVudGljYXRlJzo0OCwncHJveHktYXV0aG9yaXphdGlvbic6NDksJ3JhbmdlJzo1MCwncmVmZXJlcic6NTEsJ3JlZnJlc2gnOjUyLCdyZXRyeS1hZnRlcic6NTMsJ3NlcnZlcic6NTQsJ3NldC1jb29raWUnOjU1LCdzdHJpY3QtdHJhbnNwb3J0LXNlY3VyaXR5Jzo1NiwndHJhbnNmZXItZW5jb2RpbmcnOjU3LCd1c2VyLWFnZW50Jzo1OCwndmFyeSc6NTksJ3ZpYSc6NjAsJ3d3dy1hdXRoZW50aWNhdGUnOjYxfQpkZWYgaHBhY2tfaW50KHZhbCxwcmVmaXgsZmlyc3QpOgogICAgbWF4dj0oMTw8cHJlZml4KS0xCiAgICBpZiB2YWw8bWF4djogcmV0dXJuIGJ5dGVzKFtmaXJzdHx2YWxdKQogICAgb3V0PWJ5dGVhcnJheShbZmlyc3R8bWF4dl0pOyB2YWwtPW1heHYKICAgIHdoaWxlIHZhbD49MTI4OgogICAgICAgIG91dC5hcHBlbmQoKHZhbCYweDdmKXwweDgwKTsgdmFsPj49NwogICAgb3V0LmFwcGVuZCh2YWwpOyByZXR1cm4gYnl0ZXMob3V0KQpkZWYgaHBhY2tfc3RyKHMpOgogICAgZD1zLmVuY29kZSgpOyByZXR1cm4gaHBhY2tfaW50KGxlbihkKSw3LDApK2QKZGVmIGVuY29kZV9oZWFkZXJzKGhlYWRlcnMpOgogICAgb3V0PWJ5dGVhcnJheSgpCiAgICBmb3IgbmFtZSx2YWwgaW4gaGVhZGVyczoKICAgICAgICBpZHg9U1RBVElDLmdldChuYW1lLDApCiAgICAgICAgaWYgaWR4OgogICAgICAgICAgICBvdXQrPWhwYWNrX2ludChpZHgsNCwweDAwKQogICAgICAgIGVsc2U6CiAgICAgICAgICAgIG91dCs9aHBhY2tfaW50KDAsNCwweDAwKTsgb3V0Kz1ocGFja19zdHIobmFtZSkKICAgICAgICBvdXQrPWhwYWNrX3N0cih2YWwpCiAgICByZXR1cm4gYnl0ZXMob3V0KQpkZWYgaDJfZnJhbWUodHlwLGZsYWdzLHNpZCxwYXlsb2FkKToKICAgIHJldHVybiBsZW4ocGF5bG9hZCkudG9fYnl0ZXMoMywnYmlnJykrYnl0ZXMoW3R5cCxmbGFnc10pK3NpZC50b19ieXRlcyg0LCdiaWcnKStwYXlsb2FkCmNsYXNzIEgyOgogICAgZGVmIF9faW5pdF9fKHNlbGYsaG9zdCxwb3J0PTQ0Myx0aW1lb3V0PTE1KToKICAgICAgICBjdHg9c3NsLmNyZWF0ZV9kZWZhdWx0X2NvbnRleHQoKTsgY3R4LnNldF9hbHBuX3Byb3RvY29scyhbJ2gyJ10pCiAgICAgICAgcHJveHk9X29zLmVudmlyb24uZ2V0KCdodHRwc19wcm94eScpIG9yIF9vcy5lbnZpcm9uLmdldCgnSFRUUFNfUFJPWFknKSBvciAnJwogICAgICAgIGlmIHByb3h5OgogICAgICAgICAgICBwdT11cmxsaWIucGFyc2UudXJscGFyc2UocHJveHkpCiAgICAgICAgICAgIHJhdz1zb2NrZXQuY3JlYXRlX2Nvbm5lY3Rpb24oKHB1Lmhvc3RuYW1lLHB1LnBvcnQgb3IgMzEyOCksdGltZW91dD10aW1lb3V0KQogICAgICAgICAgICBhdXRoPScnCiAgICAgICAgICAgIGlmIHB1LnVzZXJuYW1lOgogICAgICAgICAgICAgICAgYXV0aD0nUHJveHktQXV0aG9yaXphdGlvbjogQmFzaWMgJytfYjY0LmI2NGVuY29kZShmInt1cmxsaWIucGFyc2UudW5xdW90ZShwdS51c2VybmFtZSl9Ont1cmxsaWIucGFyc2UudW5xdW90ZShwdS5wYXNzd29yZCBvciAnJyl9Ii5lbmNvZGUoKSkuZGVjb2RlKCkrJ1xyXG4nCiAgICAgICAgICAgIHJhdy5zZW5kYWxsKGYiQ09OTkVDVCB7aG9zdH06e3BvcnR9IEhUVFAvMS4xXHJcbkhvc3Q6IHtob3N0fTp7cG9ydH1cclxue2F1dGh9UHJveHktQ29ubmVjdGlvbjogS2VlcC1BbGl2ZVxyXG5cclxuIi5lbmNvZGUoKSkKICAgICAgICAgICAgcmVzcD1iJycKICAgICAgICAgICAgd2hpbGUgYidcclxuXHJcbicgbm90IGluIHJlc3A6CiAgICAgICAgICAgICAgICBjaHVuaz1yYXcucmVjdig0MDk2KQogICAgICAgICAgICAgICAgaWYgbm90IGNodW5rOiByYWlzZSBJT0Vycm9yKCdwcm94eSBjbG9zZWQnKQogICAgICAgICAgICAgICAgcmVzcCs9Y2h1bmsKICAgICAgICAgICAgaWYgYicgMjAwICcgbm90IGluIHJlc3Auc3BsaXQoYidcclxuJylbMF06IHJhaXNlIElPRXJyb3IoJ3Byb3h5ICcrcmVzcFs6MTAwXS5kZWNvZGUoJ3V0Zi04JywncmVwbGFjZScpKQogICAgICAgIGVsc2U6CiAgICAgICAgICAgIHJhdz1zb2NrZXQuY3JlYXRlX2Nvbm5lY3Rpb24oKGhvc3QscG9ydCksdGltZW91dD10aW1lb3V0KQogICAgICAgIHNlbGYuc29jaz1jdHgud3JhcF9zb2NrZXQocmF3LHNlcnZlcl9ob3N0bmFtZT1ob3N0KQogICAgICAgIHRyeToKICAgICAgICAgICAgX2FscG49c2VsZi5zb2NrLnNlbGVjdGVkX2FscG5fcHJvdG9jb2woKQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIF9hbHBuPU5vbmUKICAgICAgICBpZiBfYWxwbiBhbmQgX2FscG4hPSdoMic6CiAgICAgICAgICAgIHRyeTogc2VsZi5zb2NrLmNsb3NlKCkKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjogcGFzcwogICAgICAgICAgICByYWlzZSBJT0Vycm9yKCdBTFBOIOS4jeaYryBoMu+8iOacjeWKoeerr+WbnuiQvSBodHRwLzEuMe+8ie+8miVzJyAlIF9hbHBuKQogICAgICAgIHNlbGYuc29jay5zZXR0aW1lb3V0KHRpbWVvdXQpOyBzZWxmLmJ1Zj1iJycKICAgICAgICBzZWxmLnNvY2suc2VuZGFsbChiJ1BSSSAqIEhUVFAvMi4wXHJcblxyXG5TTVxyXG5cclxuJykKICAgICAgICBzZXR0aW5ncz1iJycuam9pbihzdHJ1Y3QucGFjaygnPkhJJyxrLHYpIGZvciBrLHYgaW4gWygxLDQwOTYpLCgyLDApLCgzLDApLCg0LDE2Nzc3MjE2KSwoNSwxNjM4NCksKDYsMTYzODQpXSkKICAgICAgICAjIGphdmEgc2VuZHMgd2VpcmQgc2V0dGluZ3M7IHVzZSBzdGFuZGFyZAogICAgICAgIHNlbGYuc29jay5zZW5kYWxsKGgyX2ZyYW1lKDQsMCwwLHNldHRpbmdzKSkKICAgIGRlZiByZWFkbihzZWxmLG4pOgogICAgICAgIHdoaWxlIGxlbihzZWxmLmJ1Zik8bjoKICAgICAgICAgICAgY2h1bms9c2VsZi5zb2NrLnJlY3YoNjU1MzYpCiAgICAgICAgICAgIGlmIG5vdCBjaHVuazogcmFpc2UgSU9FcnJvcignY2xvc2VkJykKICAgICAgICAgICAgc2VsZi5idWYrPWNodW5rCiAgICAgICAgb3V0LHNlbGYuYnVmPXNlbGYuYnVmWzpuXSxzZWxmLmJ1ZltuOl07IHJldHVybiBvdXQKICAgIGRlZiByZWFkX2ZyYW1lKHNlbGYpOgogICAgICAgIGg9c2VsZi5yZWFkbig5KTsgbG49aW50LmZyb21fYnl0ZXMoaFs6M10sJ2JpZycpOyB0eXA9aFszXTsgZmxhZ3M9aFs0XTsgc2lkPWludC5mcm9tX2J5dGVzKGhbNTpdLCdiaWcnKSYweDdmZmZmZmZmCiAgICAgICAgcGF5bG9hZD1zZWxmLnJlYWRuKGxuKSBpZiBsbiBlbHNlIGInJwogICAgICAgIHJldHVybiB0eXAsZmxhZ3Msc2lkLHBheWxvYWQKICAgIGRlZiBwb3N0KHNlbGYscGF0aCxob3N0LGhlYWRlcnMsYm9keSk6CiAgICAgICAgaGRycz1bKCc6bWV0aG9kJywnUE9TVCcpLCgnOnNjaGVtZScsJ2h0dHBzJyksKCc6YXV0aG9yaXR5Jyxob3N0KSwoJzpwYXRoJyxwYXRoKV0raGVhZGVycwogICAgICAgIHNlbGYuc29jay5zZW5kYWxsKGgyX2ZyYW1lKDEsMHg0LDEsZW5jb2RlX2hlYWRlcnMoaGRycykpKQogICAgICAgIGk9MAogICAgICAgIHdoaWxlIGk8bGVuKGJvZHkpOgogICAgICAgICAgICBjaHVuaz1ib2R5W2k6aSsxNjM4NF07IGkrPWxlbihjaHVuaykKICAgICAgICAgICAgc2VsZi5zb2NrLnNlbmRhbGwoaDJfZnJhbWUoMCwxIGlmIGk+PWxlbihib2R5KSBlbHNlIDAsMSxjaHVuaykpCiAgICAgICAgaWYgbm90IGJvZHk6IHNlbGYuc29jay5zZW5kYWxsKGgyX2ZyYW1lKDAsMSwxLGInJykpCiAgICAgICAgc2VsZi5zb2NrLnNlbmRhbGwoaDJfZnJhbWUoOCwwLDAsc3RydWN0LnBhY2soJz5JJyw4Mzg4NjA4KSkpCiAgICAgICAgc2VsZi5zb2NrLnNlbmRhbGwoaDJfZnJhbWUoOCwwLDEsc3RydWN0LnBhY2soJz5JJyw4Mzg4NjA4KSkpCiAgICAgICAgZGF0YT1ieXRlYXJyYXkoKTsgZG9uZT1GYWxzZTsgbGVuZ3RoPTAKICAgICAgICB3aGlsZSBub3QgZG9uZToKICAgICAgICAgICAgdHJ5OiB0eXAsZmxhZ3Msc2lkLHBheWxvYWQ9c2VsZi5yZWFkX2ZyYW1lKCkKICAgICAgICAgICAgZXhjZXB0IHNvY2tldC50aW1lb3V0OiBicmVhawogICAgICAgICAgICBpZiBzaWQgbm90IGluICgwLDEpOiBjb250aW51ZQogICAgICAgICAgICBpZiB0eXA9PTA6CiAgICAgICAgICAgICAgICBkYXRhKz1wYXlsb2FkOyBsZW5ndGgrPWxlbihwYXlsb2FkKQogICAgICAgICAgICAgICAgaWYgbGVuZ3RoPj0zMjc2ODoKICAgICAgICAgICAgICAgICAgICBzZWxmLnNvY2suc2VuZGFsbChoMl9mcmFtZSg4LDAsMSxzdHJ1Y3QucGFjaygnPkknLGxlbmd0aCkpKTsgbGVuZ3RoPTAKICAgICAgICAgICAgICAgIGlmIGZsYWdzJjE6IGRvbmU9VHJ1ZQogICAgICAgICAgICBlbGlmIHR5cD09MToKICAgICAgICAgICAgICAgIGlmIGZsYWdzJjE6IGRvbmU9VHJ1ZQogICAgICAgICAgICBlbGlmIHR5cD09MzoKICAgICAgICAgICAgICAgIHJhaXNlIElPRXJyb3IoJ1JTVF9TVFJFQU0gJytwYXlsb2FkLmhleCgpKQogICAgICAgICAgICBlbGlmIHR5cD09NCBhbmQgbm90IGZsYWdzJjE6CiAgICAgICAgICAgICAgICBzZWxmLnNvY2suc2VuZGFsbChoMl9mcmFtZSg0LDEsMCxiJycpKQogICAgICAgICAgICBlbGlmIHR5cD09NzoKICAgICAgICAgICAgICAgIGJyZWFrCiAgICAgICAgICAgIGVsaWYgdHlwPT02IGFuZCBub3QgZmxhZ3MmMToKICAgICAgICAgICAgICAgIHNlbGYuc29jay5zZW5kYWxsKGgyX2ZyYW1lKDYsMSwwLHBheWxvYWQpKQogICAgICAgIHJldHVybiBieXRlcyhkYXRhKQogICAgZGVmIGNsb3NlKHNlbGYpOgogICAgICAgIHRyeTogc2VsZi5zb2NrLmNsb3NlKCkKICAgICAgICBleGNlcHQ6IHBhc3MKCmNsYXNzIENsaWVudDoKICAgIGRlZiBfX2luaXRfXyhzZWxmKToKICAgICAgICBzZWxmLmRvbWFpbj0nJzsgc2VsZi5zZWFyY2hfZG9tYWluPScnOyBzZWxmLndhdGNoX2RvbWFpbj0nJwogICAgICAgIHNlbGYuZXBvY2g9MDsgc2VsZi5zZXNzaW9uX2tleT1Ob25lOyBzZWxmLnNlc3Npb25fZXhwaXJlPTAKICAgICAgICB1aWQ9c3RyKF9faW1wb3J0X18oJ3V1aWQnKS51dWlkNCgpKQogICAgICAgIHNlbGYuZGV2aWNlX2lkPWhhc2hsaWIuc2hhMjU2KGYianV6aS1kZXZpY2UtdjF8e3VpZH0iLmVuY29kZSgpKS5oZXhkaWdlc3QoKQogICAgICAgIHNlbGYuc2VlZD1vcy51cmFuZG9tKDMyKTsgc2VsZi5yZWFkeT1GYWxzZQogICAgICAgIHNlbGYuX2xvY2s9dGhyZWFkaW5nLlJMb2NrKCkKICAgIGRlZiBlbnN1cmVfZG9tYWluKHNlbGYpOgogICAgICAgIGlmIHNlbGYuZG9tYWluOiByZXR1cm4gc2VsZi5kb21haW4KICAgICAgICBmb3IgdSBpbiBCT09UOgogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICB0eHQ9dXJsbGliLnJlcXVlc3QudXJsb3Blbih1LHRpbWVvdXQ9NSkucmVhZCgpLmRlY29kZSgpCiAgICAgICAgICAgICAgICBjZmc9anNvbi5sb2Fkcyh0eHQpCiAgICAgICAgICAgICAgICBpZiBjZmcuZ2V0KCdkb21haW4nKToKICAgICAgICAgICAgICAgICAgICBzZWxmLmRvbWFpbj1jZmdbJ2RvbWFpbiddLnJzdHJpcCgnLycpOyBzZWxmLnNlYXJjaF9kb21haW49KGNmZy5nZXQoJ3NlYXJjaF9kb21haW4nKSBvciBzZWxmLmRvbWFpbikucnN0cmlwKCcvJyk7IHNlbGYud2F0Y2hfZG9tYWluPShjZmcuZ2V0KCd3YXRjaF9kb21haW4nKSBvciBzZWxmLmRvbWFpbikucnN0cmlwKCcvJykKICAgICAgICAgICAgICAgICAgICByZXR1cm4gc2VsZi5kb21haW4KICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjogcGFzcwogICAgICAgIHJhaXNlIElPRXJyb3IoJ2Jvb3RzdHJhcCBmYWlsJykKICAgIGRlZiBhcHBfYXV0aChzZWxmKToKICAgICAgICB0cz1pbnQodGltZS50aW1lKCkqMTAwMCkKICAgICAgICBwbGFpbj1mInBrZz17dXJsbGliLnBhcnNlLnF1b3RlX3BsdXMoUEtHKX0mdmVyPXt1cmxsaWIucGFyc2UucXVvdGVfcGx1cyhWRVIpfSZ0cz17dHN9IgogICAgICAgIHJldHVybiBbKCd4LXBrZycsUEtHKSwoJ3gtdmVyJyxWRVIpLCgneC1hcHAtYXV0aCcsYWVzX2VjYl9iNjQoU0FGRSxwbGFpbikpXQogICAgZGVmIGRldmljZV9zaWduKHNlbGYscGF0aCxleHRyYSk6CiAgICAgICAgaWYgbm90IHNlbGYuc2Vzc2lvbl9rZXk6IHNlbGYuaGFuZHNoYWtlKCkKICAgICAgICB0cz1pbnQodGltZS50aW1lKCkqMTAwMCk7IG5jPW5vbmNlKCkKICAgICAgICBtc2c9ZiJ7c2VsZi5kZXZpY2VfaWR9XG57c2VsZi5lcG9jaH1cbntwYXRofVxue3RzfVxue25jfVxue2V4dHJhIG9yICcnfSIKICAgICAgICBzaWduPWhtYWMubmV3KHNlbGYuc2Vzc2lvbl9rZXksbXNnLmVuY29kZSgpLGhhc2hsaWIuc2hhMjU2KS5oZXhkaWdlc3QoKQogICAgICAgIHJldHVybiBbKCd4LWRldmljZS1pZCcsc2VsZi5kZXZpY2VfaWQpLCgneC1kZXZpY2UtZXBvY2gnLHN0cihzZWxmLmVwb2NoKSksKCd4LXNpZ24tdHMnLHN0cih0cykpLCgneC1zaWduLW5vbmNlJyxuYyksKCd4LXNpZ24nLHNpZ24pXQogICAgZGVmIGdycGMoc2VsZixwYXRoLGJvZHksc2lnbmVkPUZhbHNlLGV4dHJhPScnKToKICAgICAgICBzZWxmLmVuc3VyZV9kb21haW4oKQogICAgICAgIGJhc2U9c2VsZi5zZWFyY2hfZG9tYWluIGlmIHBhdGguc3RhcnRzd2l0aCgnL2FwaS52MS5TZWFyY2hTZXJ2aWNlLycpIGFuZCBzZWxmLnNlYXJjaF9kb21haW4gZWxzZSBzZWxmLmRvbWFpbgogICAgICAgIGhvc3Q9dXJsbGliLnBhcnNlLnVybHBhcnNlKGJhc2UpLmhvc3RuYW1lOyBwb3J0PXVybGxpYi5wYXJzZS51cmxwYXJzZShiYXNlKS5wb3J0IG9yIDQ0MwogICAgICAgIGhlYWRlcnM9WygndGUnLCd0cmFpbGVycycpLCgnY29udGVudC10eXBlJywnYXBwbGljYXRpb24vZ3JwYycpLCgndXNlci1hZ2VudCcsJ2dycGMtZGFydC81LjIuMCAoZGFydC8zLjExLjUpJyksKCdncnBjLXRpbWVvdXQnLCc4MDAwbScpLCgnZ3JwYy1hY2NlcHQtZW5jb2RpbmcnLCdpZGVudGl0eSxnemlwJyksKCdhY2NlcHQtZW5jb2RpbmcnLCdpZGVudGl0eScpXQogICAgICAgIGhlYWRlcnMrPXNlbGYuYXBwX2F1dGgoKQogICAgICAgIGlmIHNpZ25lZDogaGVhZGVycys9c2VsZi5kZXZpY2Vfc2lnbihwYXRoLGV4dHJhKQogICAgICAgIGZyYW1lZD1iJ1x4MDAnK2xlbihib2R5KS50b19ieXRlcyg0LCdiaWcnKStib2R5CiAgICAgICAgbGFzdD1Ob25lCiAgICAgICAgZm9yIF8gaW4gcmFuZ2UoMik6CiAgICAgICAgICAgIGgyPU5vbmUKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgaDI9SDIoaG9zdCxwb3J0LDEwKQogICAgICAgICAgICAgICAgcmVzcD1oMi5wb3N0KHBhdGgsaG9zdCxoZWFkZXJzLGZyYW1lZCk7IGgyLmNsb3NlKCkKICAgICAgICAgICAgICAgIGlmIHJlc3A6IHJldHVybiBzZWxmLnVuZnJhbWUocmVzcCkKICAgICAgICAgICAgICAgIHJhaXNlIElPRXJyb3IoJ2VtcHR5IHJlc3AnKQogICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uIGFzIGU6CiAgICAgICAgICAgICAgICBsYXN0PWUKICAgICAgICAgICAgICAgIGlmIGgyOiBoMi5jbG9zZSgpCiAgICAgICAgcmFpc2UgbGFzdAogICAgZGVmIHVuZnJhbWUoc2VsZixkYXRhKToKICAgICAgICBvdXQ9Ynl0ZWFycmF5KCk7IGk9MAogICAgICAgIHdoaWxlIGkrNTw9bGVuKGRhdGEpOgogICAgICAgICAgICBmbGFnPWRhdGFbaV07IGxuPWludC5mcm9tX2J5dGVzKGRhdGFbaSsxOmkrNV0sJ2JpZycpOyBpKz01CiAgICAgICAgICAgIGNodW5rPWRhdGFbaTppK2xuXTsgaSs9bG4KICAgICAgICAgICAgaWYgZmxhZyYxOiBjaHVuaz1nemlwLmRlY29tcHJlc3MoY2h1bmspCiAgICAgICAgICAgIG91dCs9Y2h1bmsKICAgICAgICByZXR1cm4gYnl0ZXMob3V0KQogICAgZGVmIGFwaShzZWxmLHBhdGgscGIsc2NoZW1hLHNpZ25lZD1GYWxzZSxleHRyYT0nJyk6CiAgICAgICAgcmVzcD1kZWNvZGVfbXNnKHNlbGYuZ3JwYyhwYXRoLHBiLmRvbmUoKSxzaWduZWQsZXh0cmEpLHNjaGVtYSkKICAgICAgICBpZiByZXNwLmdldCgnY29kZScsMCkgbm90IGluICgwLDIwMCk6IHJhaXNlIElPRXJyb3IoZiJ7cGF0aH0gY29kZT17cmVzcC5nZXQoJ2NvZGUnKX0gbXNnPXtyZXNwLmdldCgnbXNnJyl9IikKICAgICAgICByZXR1cm4gcmVzcAogICAgZGVmIGVucm9sbChzZWxmKToKICAgICAgICB0cz1pbnQodGltZS50aW1lKCkqMTAwMCk7IHB1Yj1lZF9wdWJsaWMoc2VsZi5zZWVkKS5oZXgoKQogICAgICAgIG1zZz1mImp1emktZW5yb2xsLXYxXG57c2VsZi5kZXZpY2VfaWR9XG57cHVifVxue3RzfSIKICAgICAgICBzaWc9YmFzZTY0LmI2NGVuY29kZShlZF9zaWduKHNlbGYuc2VlZCxtc2cuZW5jb2RlKCkpKS5kZWNvZGUoKQogICAgICAgIHBiPVBiKCkucygxLHNlbGYuZGV2aWNlX2lkKS5zKDIscHViKS5zKDMsZiJhbmRyb2lkL3tWRVJ9Iikucyg0LFZFUikudig1LHRzKS5zKDYsbm9uY2UoKSkucyg3LHNpZykKICAgICAgICBzY2hlbWE9ezE6KCdjb2RlJywnaScpLDI6KCdtc2cnLCdzJyksMzooJ2RldmljZUVwb2NoJywnaScpLDQ6KCdzZXNzaW9uVHRsU2VjJywnaScpfQogICAgICAgIHJlc3A9ZGVjb2RlX21zZyhzZWxmLmdycGMoJy9hcGkudjEuQXBwQ29uZmlnU2VydmljZS9EZXZpY2VFbnJvbGwnLHBiLmRvbmUoKSksc2NoZW1hKQogICAgICAgIGlmIHJlc3AuZ2V0KCdjb2RlJywwKSBub3QgaW4gKDAsMjAwKTogcmFpc2UgSU9FcnJvcihmImVucm9sbCB7cmVzcH0iKQogICAgICAgIHNlbGYuZXBvY2g9cmVzcC5nZXQoJ2RldmljZUVwb2NoJywwKTsgcmV0dXJuIHNlbGYuZXBvY2gKICAgIGRlZiBzZXNzaW9uX2hhbmRzaGFrZShzZWxmKToKICAgICAgICBwcml2PW9zLnVyYW5kb20oMzIpOyBwdWI9eDI1NTE5X3B1YmxpYyhwcml2KS5oZXgoKTsgdHM9aW50KHRpbWUudGltZSgpKjEwMDApOyBuYz1ub25jZSgpCiAgICAgICAgbXNnPWYianV6aS1zZXNzaW9uLXYxXG57c2VsZi5kZXZpY2VfaWR9XG57c2VsZi5lcG9jaH1cbntwdWJ9XG57bmN9XG57dHN9IgogICAgICAgIHNpZz1iYXNlNjQuYjY0ZW5jb2RlKGVkX3NpZ24oc2VsZi5zZWVkLG1zZy5lbmNvZGUoKSkpLmRlY29kZSgpCiAgICAgICAgcGI9UGIoKS5zKDEsc2VsZi5kZXZpY2VfaWQpLnYoMixzZWxmLmVwb2NoKS5zKDMscHViKS5zKDQsbmMpLnYoNSx0cykucyg2LHNpZykKICAgICAgICBzY2hlbWE9ezE6KCdjb2RlJywnaScpLDI6KCdtc2cnLCdzJyksMzooJ3NydlNlc3Npb25QdWJLZXknLCdzJyksNDooJ3R0bFNlYycsJ2knKX0KICAgICAgICByZXNwPWRlY29kZV9tc2coc2VsZi5ncnBjKCcvYXBpLnYxLkFwcENvbmZpZ1NlcnZpY2UvU2Vzc2lvbkhhbmRzaGFrZScscGIuZG9uZSgpKSxzY2hlbWEpCiAgICAgICAgaWYgcmVzcC5nZXQoJ2NvZGUnLDApIG5vdCBpbiAoMCwyMDApOiByYWlzZSBJT0Vycm9yKGYic2Vzc2lvbiB7cmVzcH0iKQogICAgICAgIHNydj1ieXRlcy5mcm9taGV4KHJlc3BbJ3NydlNlc3Npb25QdWJLZXknXSkKICAgICAgICBzaGFyZWQ9eDI1NTE5KHByaXYsc3J2KQogICAgICAgIHNlbGYuc2Vzc2lvbl9rZXk9aGtkZihzaGFyZWQsYidqdXppLXNlc3Npb24tdjEnLDMyKQogICAgICAgIHR0bD1yZXNwLmdldCgndHRsU2VjJykgb3IgMTgwMAogICAgICAgIHNlbGYuc2Vzc2lvbl9leHBpcmU9aW50KHRpbWUudGltZSgpKjEwMDApK3R0bCoxMDAwCiAgICAgICAgcmV0dXJuIFRydWUKICAgIGRlZiBoYW5kc2hha2Uoc2VsZik6CiAgICAgICAgc2VsZi5lbnN1cmVfZG9tYWluKCkKICAgICAgICBpZiBub3Qgc2VsZi5lcG9jaDogc2VsZi5lbnJvbGwoKQogICAgICAgIHJldHVybiBzZWxmLnNlc3Npb25faGFuZHNoYWtlKCkKICAgIGRlZiBlbnN1cmVfcmVhZHkoc2VsZik6CiAgICAgICAgIiIi4piFIOS4ieS4quS/ruato++8mgogICAgICAgICAg4pGgIOS8muivnSBUVEwg6L+H5pyf6KaB6YeN5o+h5omLIOKAlOKAlCDljp/mnaUgc2Vzc2lvbl9leHBpcmUg5a2Y5LqG5Y205LuO5LiN55So77yMMzAg5YiG6ZKf5ZCO562+5ZCN5YWo5bqfCiAgICAgICAgICDikaEg5Yqg6ZSBIOKAlOKAlCDlvbHop4bku5PkvJrlubblj5HosIMgaG9tZUNvbnRlbnQvY2F0ZWdvcnlDb250ZW50L+aQnOe0ou+8jOWOn+adpeS8mumHjeWkjSBlbnJvbGwKICAgICAgICAgIOKRoiDku7vkvZXkuIDmraXlpLHotKXpg73mioogcmVhZHkg5aSN5L2N77yM5LiL5qyh6LCD55So6IO96YeN6K+VIiIiCiAgICAgICAgd2l0aCBzZWxmLl9sb2NrOgogICAgICAgICAgICBpZiBzZWxmLnJlYWR5OgogICAgICAgICAgICAgICAgZXhwID0gc2VsZi5zZXNzaW9uX2V4cGlyZSBvciAwCiAgICAgICAgICAgICAgICBpZiBleHAgYW5kIGludCh0aW1lLnRpbWUoKSoxMDAwKSA8IGV4cCAtIDYwMDAwOgogICAgICAgICAgICAgICAgICAgIHJldHVybiBUcnVlCiAgICAgICAgICAgICAgICBzZWxmLnJlYWR5ID0gRmFsc2UKICAgICAgICAgICAgc2VsZi5oYW5kc2hha2UoKQogICAgICAgICAgICBzZWxmLnJlYWR5ID0gVHJ1ZQogICAgICAgICAgICByZXR1cm4gVHJ1ZQoKICAgIGRlZiBjbG9zZShzZWxmKToKICAgICAgICB0cnk6CiAgICAgICAgICAgIHNlbGYucmVhZHkgPSBGYWxzZQogICAgICAgICAgICBzZWxmLnNlc3Npb25fa2V5ID0gTm9uZQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHBhc3MKCgojIC0tLS0tLS0tLS0tLS0tLS0gVFZCb3ggc3BpZGVyIC0tLS0tLS0tLS0tLS0tLS0KdHJ5OgogICAgZnJvbSBiYXNlLnNwaWRlciBpbXBvcnQgU3BpZGVyIGFzIF9CYXNlU3BpZGVyCmV4Y2VwdCBFeGNlcHRpb246CiAgICBjbGFzcyBfQmFzZVNwaWRlcihvYmplY3QpOgogICAgICAgIHBhc3MKCkxJTkVfU0NPUkUgPSB7IjRL54us5a62LTQiOjEwMCwiNEvni6zlrrYtMiI6OTUsIjRL54us5a62LTUiOjkwLCLni6zlrrYtMSI6ODAsIueLrOWuti04Ijo3MCwi54us5a62LTExIjo3MCwiTUciOjcwLCLni6zlrrYtNyI6NTAsIueLrOWuti05Ijo1MCwi54us5a62LTEyIjo1MCwiUVEiOjUwLCLlpIfnlKgiOjB9ClNDSF9JVEVNPXsxOigndm9kSWQnLCdpJyksMjooJ3ZvZE5hbWUnLCdzJyksMzooJ3ZvZFBpYycsJ3MnKSw0Oigndm9kUmVtYXJrcycsJ3MnKSw1Oigndm9kU2NvcmUnLCdkJyksNjooJ3ZvZFllYXInLCdzJyksNzooJ3ZvZEFyZWEnLCdzJyksODooJ3ZvZENsYXNzJywncycpLDk6KCd2b2RMZXZlbCcsJ2knKSwxMDooJ3R5cGVJZCcsJ2knKSwxMTooJ3ZvZEJsdXJiJywncycpLDEzOigndm9kQWN0b3InLCdzJyl9ClNDSF9IT01FX1ZJREVPPXsxOigndm9kSWQnLCdpJyksMjooJ3ZvZE5hbWUnLCdzJyksMzooJ3ZvZFBpYycsJ3MnKSw0Oigndm9kUmVtYXJrcycsJ3MnKSw1Oigndm9kU2NvcmUnLCdkJyksNjooJ3ZvZFllYXInLCdzJyksNzooJ3ZvZEFyZWEnLCdzJyksMTA6KCd0eXBlSWQnLCdpJyksMTE6KCd0eXBlTmFtZScsJ3MnKX0KU0NIX1RBQj17MTooJ3RhYklkJywnaScpLDI6KCd0YWJOYW1lJywncycpLDM6KCd0YWJUeXBlJywncycpLDQ6KCdtb2RlJywnaScpLAogICAgICAgICA1OignYmFubmVycycsJ3JtJyx7MjooJ25hbWUnLCdzJyksMzooJ2ltYWdlJywncycpLDY6KCd0YXJnZXRJZCcsJ2knKSw3OigndGl0bGUnLCdzJyl9KSwKICAgICAgICAgNjooJ2Jsb2NrcycsJ3JtJyx7MTooJ2Jsb2NrSWQnLCdpJyksMzooJ25hbWUnLCdzJyksNDooJ3ZpZGVvcycsJ3JtJyxTQ0hfSE9NRV9WSURFTyl9KSwKICAgICAgICAgNzooJ3R5cGVJZCcsJ2knKX0KU0NIX0hPTUU9ezE6KCdjb2RlJywnaScpLDI6KCdtc2cnLCdzJyksMzooJ2RhdGEnLCdybScsU0NIX1RBQiksNDooJ3JldmlzaW9uJywnaScpLDU6KCdub3RNb2RpZmllZCcsJ2InKX0KU0NIX0xJU1Q9ezE6KCdjb2RlJywnaScpLDI6KCdtc2cnLCdzJyksMzooJ2RhdGEnLCdybScsU0NIX0hPTUVfVklERU8pLDQ6KCd0b3RhbCcsJ2knKSw1OignaGFzTW9yZScsJ2InKSw2OigncmVkaXJlY3QnLCdiJyl9ClNDSF9TRUFSQ0g9ezE6KCdjb2RlJywnaScpLDI6KCdtc2cnLCdzJyksMzooJ2RhdGEnLCdybScsU0NIX0lURU0pLDQ6KCd0b3RhbCcsJ2knKSw1OignaGFzTmV4dCcsJ2InKX0KU0NIX0VQPXsxOignZXBpc29kZScsJ2knKSwyOigndGl0bGUnLCdzJyksMzooJ3BhdGgnLCdzJyl9ClNDSF9TUkM9ezE6KCdzb3VyY2UnLCdzJyksMjooJ3NvdXJjZUNuJywncycpLDM6KCdlcGlzb2RlcycsJ3JtJyxTQ0hfRVApLDQ6KCdlcGlzb2RlQ291bnQnLCdpJyksNTooJ3BhcnNlRW5hYmxlZCcsJ2InKX0KU0NIX0RFVEFJTD17MTooJ2NvZGUnLCdpJyksMjooJ21zZycsJ3MnKSwzOignZGF0YScsJ20nLHsKICAgIDE6KCd2b2RJZCcsJ2knKSwyOigndm9kTmFtZScsJ3MnKSwzOigndm9kUGljJywncycpLDQ6KCd2b2RSZW1hcmtzJywncycpLDU6KCd2b2RMZXZlbCcsJ2knKSwKICAgIDY6KCd2b2RTY29yZScsJ2QnKSw3Oigndm9kSGl0cycsJ2knKSw4Oigndm9kWWVhcicsJ3MnKSw5Oigndm9kQXJlYScsJ3MnKSwxMDooJ3ZvZExhbmcnLCdzJyksCiAgICAxMTooJ3ZvZENsYXNzJywncycpLDEyOigndm9kRGlyZWN0b3InLCdzJyksMTM6KCd2b2RBY3RvcicsJ3MnKSwxNDooJ3ZvZENvbnRlbnQnLCdzJyksCiAgICAxNTooJ3ZvZFBsYXlGcm9tJywncycpLDE2Oigndm9kUGxheVVybCcsJ3MnKSwxNzooJ3R5cGVJZCcsJ2knKSwxODooJ3R5cGVOYW1lJywncycpLAogICAgMTk6KCdwbGF5U291cmNlcycsJ3JtJyxTQ0hfU1JDKX0pLDQ6KCdub3RNb2RpZmllZCcsJ2InKX0KU0NIX1BBUlNFPXsxOignY29kZScsJ2knKSwyOignbXNnJywncycpLDM6KCdkYXRhJywnbScsezE6KCd1cmwnLCdzJyksMzooJ3BhcnNlZEJ5JywncycpLDQ6KCdmcm9tQ2FjaGUnLCdiJyksMTU6KCdoZWFkZXJzJywnbWFwJyl9KX0KCmRlZiBfcGljKHUpOgogICAgdT0odSBvciAnJykuc3RyaXAoKQogICAgaWYgbm90IHU6IHJldHVybiAnJwogICAgaWYgdS5sb3dlcigpLnN0YXJ0c3dpdGgoJ2h0dHA6Ly8nKTogdT0naHR0cHM6Ly8nK3VbNzpdCiAgICByZXR1cm4gdQoKZGVmIF92b2QoaXQpOgogICAgcmV0dXJuIHsKICAgICAgICAndm9kX2lkJzogc3RyKGl0LmdldCgndm9kSWQnKSBvciAnJyksCiAgICAgICAgJ3ZvZF9uYW1lJzogaXQuZ2V0KCd2b2ROYW1lJykgb3IgJycsCiAgICAgICAgJ3ZvZF9waWMnOiBfcGljKGl0LmdldCgndm9kUGljJykpLAogICAgICAgICd2b2RfcmVtYXJrcyc6IGl0LmdldCgndm9kUmVtYXJrcycpIG9yICgoJyUuMWYnICUgaXRbJ3ZvZFNjb3JlJ10pIGlmIGl0LmdldCgndm9kU2NvcmUnKSBlbHNlICcnKSwKICAgICAgICAndm9kX3llYXInOiBpdC5nZXQoJ3ZvZFllYXInKSBvciAnJywKICAgICAgICAndm9kX2FyZWEnOiBpdC5nZXQoJ3ZvZEFyZWEnKSBvciAnJywKICAgICAgICAndHlwZV9uYW1lJzogaXQuZ2V0KCd0eXBlTmFtZScpIG9yICcnLAogICAgfQoKY2xhc3MgU3BpZGVyKF9CYXNlU3BpZGVyKToKICAgIF9jbGllbnQgPSBOb25lCiAgICBfdGFicyA9IE5vbmUKICAgIF9sb2NrID0gTm9uZQoKICAgIGRlZiBnZXROYW1lKHNlbGYpOgogICAgICAgIHJldHVybiAn5qSw5a2QNEsnCgogICAgZGVmIGdldERlcGVuZGVuY2Uoc2VsZik6CiAgICAgICAgIiIi4piFIOW9seinhuS7ky9UdkJveCDnmoQgcHkg5Yqg6L295Zmo5Lya5Y+N5bCE6LCD55So6L+Z5Liq5pa55rOV77yb44CQ57y65aSxID0g5pW05Liq5rqQ5Yqg6L295LiN5Ye65p2l44CR44CCCiAgICAgICAg5pys5rqQ57qv5qCH5YeG5bqT5a6e546w77yM5LiN5L6d6LWW5Lu75L2V56ys5LiJ5pa55YyFIOKHkiDov5Tlm57nqbrliJfooajljbPlj6/jgIIiIiIKICAgICAgICByZXR1cm4gW10KCiAgICBkZWYgZGVzdHJveShzZWxmKToKICAgICAgICB0cnk6CiAgICAgICAgICAgIGlmIFNwaWRlci5fY2xpZW50IGlzIG5vdCBOb25lOgogICAgICAgICAgICAgICAgU3BpZGVyLl9jbGllbnQuY2xvc2UoKQogICAgICAgICAgICBTcGlkZXIuX2NsaWVudCA9IE5vbmUKICAgICAgICAgICAgU3BpZGVyLl90YWJzID0gTm9uZQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHBhc3MKCiAgICBkZWYgaXNWaWRlb0Zvcm1hdChzZWxmLCB1cmwpOgogICAgICAgIHJldHVybiBUcnVlCgogICAgZGVmIG1hbnVhbFZpZGVvQ2hlY2soc2VsZik6CiAgICAgICAgcmV0dXJuIEZhbHNlCgogICAgZGVmIGluaXQoc2VsZiwgZXh0ZW5kPScnKToKICAgICAgICBpbXBvcnQgdGhyZWFkaW5nCiAgICAgICAgaWYgU3BpZGVyLl9sb2NrIGlzIE5vbmU6CiAgICAgICAgICAgIFNwaWRlci5fbG9jayA9IHRocmVhZGluZy5STG9jaygpCiAgICAgICAgdHJ5OgogICAgICAgICAgICBleHQgPSBqc29uLmxvYWRzKGV4dGVuZCkgaWYgaXNpbnN0YW5jZShleHRlbmQsIHN0cikgYW5kIGV4dGVuZCBlbHNlIChleHRlbmQgb3Ige30pCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgZXh0ID0ge30KICAgICAgICBzZWxmLmV4dCA9IGV4dCBvciB7fQogICAgICAgIHJldHVybiBOb25lCgogICAgZGVmIF9jKHNlbGYpOgogICAgICAgIGlmIFNwaWRlci5fY2xpZW50IGlzIE5vbmU6CiAgICAgICAgICAgIFNwaWRlci5fY2xpZW50ID0gQ2xpZW50KCkKICAgICAgICBjID0gU3BpZGVyLl9jbGllbnQKICAgICAgICBjLmVuc3VyZV9yZWFkeSgpCiAgICAgICAgcmV0dXJuIGMKCiAgICBkZWYgX2hvbWVfdGFicyhzZWxmKToKICAgICAgICBpZiBTcGlkZXIuX3RhYnMgaXMgTm9uZToKICAgICAgICAgICAgciA9IHNlbGYuX2MoKS5hcGkoJy9hcGkudjEuSG9tZVNlcnZpY2UvR2V0SG9tZVRhYnMnLCBQYigpLCBTQ0hfSE9NRSkKICAgICAgICAgICAgU3BpZGVyLl90YWJzID0gci5nZXQoJ2RhdGEnKSBvciBbXQogICAgICAgIHJldHVybiBTcGlkZXIuX3RhYnMKCiAgICBkZWYgaG9tZUNvbnRlbnQoc2VsZiwgZmlsdGVyPUZhbHNlKToKICAgICAgICBjbGFzc2VzID0gW10KICAgICAgICB0cnk6CiAgICAgICAgICAgIGZvciB0IGluIHNlbGYuX2hvbWVfdGFicygpOgogICAgICAgICAgICAgICAgbmFtZSA9IHQuZ2V0KCd0YWJOYW1lJykgb3IgJycKICAgICAgICAgICAgICAgIGlmIG5hbWUgaW4gKCfpppbpobUnLCAnTmV0ZmxpeCcpIG9yIG5vdCB0LmdldCgndHlwZUlkJyk6CiAgICAgICAgICAgICAgICAgICAgY29udGludWUKICAgICAgICAgICAgICAgIGNsYXNzZXMuYXBwZW5kKHsndHlwZV9pZCc6ICclc18lcycgJSAodC5nZXQoJ3RhYklkJyksIHQuZ2V0KCd0eXBlSWQnKSksICd0eXBlX25hbWUnOiBuYW1lfSkKICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICBwYXNzCiAgICAgICAgcmV0dXJuIHsnY2xhc3MnOiBjbGFzc2VzLCAnbGlzdCc6IHNlbGYuaG9tZVZpZGVvQ29udGVudCgpLmdldCgnbGlzdCcsIFtdKX0KCiAgICBkZWYgaG9tZVZpZGVvQ29udGVudChzZWxmKToKICAgICAgICB2aWRlb3MgPSBbXQogICAgICAgIHRyeToKICAgICAgICAgICAgdGFicyA9IHNlbGYuX2hvbWVfdGFicygpCiAgICAgICAgICAgIHNlZW4gPSBzZXQoKQogICAgICAgICAgICBmb3IgdCBpbiB0YWJzOgogICAgICAgICAgICAgICAgZm9yIGIgaW4gdC5nZXQoJ2Jsb2NrcycpIG9yIFtdOgogICAgICAgICAgICAgICAgICAgIGZvciB2IGluIGIuZ2V0KCd2aWRlb3MnKSBvciBbXToKICAgICAgICAgICAgICAgICAgICAgICAgdmlkID0gdi5nZXQoJ3ZvZElkJykKICAgICAgICAgICAgICAgICAgICAgICAgaWYgdmlkIGFuZCB2aWQgbm90IGluIHNlZW46CiAgICAgICAgICAgICAgICAgICAgICAgICAgICBzZWVuLmFkZCh2aWQpOyB2aWRlb3MuYXBwZW5kKF92b2QodikpCiAgICAgICAgICAgICAgICBpZiB2aWRlb3M6CiAgICAgICAgICAgICAgICAgICAgYnJlYWsKICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICBwYXNzCiAgICAgICAgcmV0dXJuIHsnbGlzdCc6IHZpZGVvc1s6NjBdfQoKICAgIGRlZiBjYXRlZ29yeUNvbnRlbnQoc2VsZiwgdGlkLCBwZywgZmlsdGVyPUZhbHNlLCBleHRlbmQ9Tm9uZSk6CiAgICAgICAgcGFnZSA9IGludChwZyBvciAxKQogICAgICAgIHRyeToKICAgICAgICAgICAgdGFiLCBfLCB0eXBlaWQgPSBzdHIodGlkKS5wYXJ0aXRpb24oJ18nKQogICAgICAgICAgICBwYiA9IFBiKCkudigxLCBpbnQodGFiIG9yIDApKS52KDIsIHBhZ2UpLnYoMywgMzApCiAgICAgICAgICAgIGlmIHR5cGVpZDoKICAgICAgICAgICAgICAgIHBiLnYoOSwgaW50KHR5cGVpZCkpCiAgICAgICAgICAgIHIgPSBzZWxmLl9jKCkuYXBpKCcvYXBpLnYxLkhvbWVTZXJ2aWNlL0dldENhdGVnb3J5VmlkZW9zJywgcGIsIFNDSF9MSVNUKQogICAgICAgICAgICBsc3QgPSBbX3ZvZCh4KSBmb3IgeCBpbiByLmdldCgnZGF0YScpIG9yIFtdXQogICAgICAgICAgICB0b3RhbCA9IHIuZ2V0KCd0b3RhbCcpIG9yIGxlbihsc3QpCiAgICAgICAgICAgIHJldHVybiB7J3BhZ2UnOiBwYWdlLCAncGFnZWNvdW50JzogbWF4KHBhZ2UsICh0b3RhbCArIDI5KSAvLyAzMCksICdsaW1pdCc6IDMwLCAndG90YWwnOiB0b3RhbCwgJ2xpc3QnOiBsc3R9CiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgcmV0dXJuIHsncGFnZSc6IHBhZ2UsICdwYWdlY291bnQnOiBwYWdlLCAnbGltaXQnOiAzMCwgJ3RvdGFsJzogMCwgJ2xpc3QnOiBbXX0KCiAgICBkZWYgZGV0YWlsQ29udGVudChzZWxmLCBpZHMpOgogICAgICAgIG91dCA9IFtdCiAgICAgICAgZm9yIHZpZCBpbiBpZHMgb3IgW106CiAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgIHIgPSBzZWxmLl9jKCkuYXBpKCcvYXBpLnYxLlZpZGVvU2VydmljZS9HZXRWaWRlb0RldGFpbCcsIFBiKCkudigxLCBpbnQodmlkKSksIFNDSF9ERVRBSUwpCiAgICAgICAgICAgICAgICBkID0gci5nZXQoJ2RhdGEnKSBvciB7fQogICAgICAgICAgICAgICAgc291cmNlcyA9IGQuZ2V0KCdwbGF5U291cmNlcycpIG9yIFtdCiAgICAgICAgICAgICAgICBkZWYgc2NvcmUocyk6CiAgICAgICAgICAgICAgICAgICAgbmFtZSA9IHMuZ2V0KCdzb3VyY2VDbicpIG9yICcnCiAgICAgICAgICAgICAgICAgICAgaWYgbmFtZSBpbiBMSU5FX1NDT1JFOgogICAgICAgICAgICAgICAgICAgICAgICByZXR1cm4gTElORV9TQ09SRVtuYW1lXQogICAgICAgICAgICAgICAgICAgIGlmICc0SycgaW4gbmFtZS51cHBlcigpOgogICAgICAgICAgICAgICAgICAgICAgICByZXR1cm4gODUKICAgICAgICAgICAgICAgICAgICByZXR1cm4gNjAKICAgICAgICAgICAgICAgIHNvdXJjZXMgPSBzb3J0ZWQoc291cmNlcywga2V5PXNjb3JlLCByZXZlcnNlPVRydWUpCiAgICAgICAgICAgICAgICBmcm9tcywgdXJscyA9IFtdLCBbXQogICAgICAgICAgICAgICAgZm9yIHMgaW4gc291cmNlczoKICAgICAgICAgICAgICAgICAgICBlcHMgPSBzLmdldCgnZXBpc29kZXMnKSBvciBbXQogICAgICAgICAgICAgICAgICAgIGlmIG5vdCBlcHM6CiAgICAgICAgICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgICAgICAgICAgICAgZnJvbXMuYXBwZW5kKHMuZ2V0KCdzb3VyY2VDbicpIG9yIHMuZ2V0KCdzb3VyY2UnKSBvciAn57q/6LevJykKICAgICAgICAgICAgICAgICAgICBwYXJ0cyA9IFtdCiAgICAgICAgICAgICAgICAgICAgZm9yIGUgaW4gZXBzOgogICAgICAgICAgICAgICAgICAgICAgICB0b2tlbiA9IGJhc2U2NC51cmxzYWZlX2I2NGVuY29kZSgoJyVzfCVzfCVzfCVzJyAlICgKICAgICAgICAgICAgICAgICAgICAgICAgICAgIHMuZ2V0KCdzb3VyY2UnKSBvciAnJywgZS5nZXQoJ3BhdGgnKSBvciAnJywgdmlkLCBlLmdldCgnZXBpc29kZScpIG9yIDEpKS5lbmNvZGUoKSkuZGVjb2RlKCkKICAgICAgICAgICAgICAgICAgICAgICAgdGl0bGUgPSAoZS5nZXQoJ3RpdGxlJykgb3IgKCfnrKwlc+mbhicgJSBlLmdldCgnZXBpc29kZScpKSkucmVwbGFjZSgnJCcsICcnKS5yZXBsYWNlKCcjJywgJycpCiAgICAgICAgICAgICAgICAgICAgICAgIHBhcnRzLmFwcGVuZCgnJXMkeWV6aTovLyVzJyAlICh0aXRsZSwgdG9rZW4pKQogICAgICAgICAgICAgICAgICAgIHVybHMuYXBwZW5kKCcjJy5qb2luKHBhcnRzKSkKICAgICAgICAgICAgICAgIG91dC5hcHBlbmQoewogICAgICAgICAgICAgICAgICAgICd2b2RfaWQnOiBzdHIoZC5nZXQoJ3ZvZElkJykgb3IgdmlkKSwKICAgICAgICAgICAgICAgICAgICAndm9kX25hbWUnOiBkLmdldCgndm9kTmFtZScpIG9yICcnLAogICAgICAgICAgICAgICAgICAgICd2b2RfcGljJzogX3BpYyhkLmdldCgndm9kUGljJykpLAogICAgICAgICAgICAgICAgICAgICd2b2RfcmVtYXJrcyc6IGQuZ2V0KCd2b2RSZW1hcmtzJykgb3IgJycsCiAgICAgICAgICAgICAgICAgICAgJ3ZvZF95ZWFyJzogZC5nZXQoJ3ZvZFllYXInKSBvciAnJywKICAgICAgICAgICAgICAgICAgICAndm9kX2FyZWEnOiBkLmdldCgndm9kQXJlYScpIG9yICcnLAogICAgICAgICAgICAgICAgICAgICd2b2RfbGFuZyc6IGQuZ2V0KCd2b2RMYW5nJykgb3IgJycsCiAgICAgICAgICAgICAgICAgICAgJ3ZvZF9hY3Rvcic6IGQuZ2V0KCd2b2RBY3RvcicpIG9yICcnLAogICAgICAgICAgICAgICAgICAgICd2b2RfZGlyZWN0b3InOiBkLmdldCgndm9kRGlyZWN0b3InKSBvciAnJywKICAgICAgICAgICAgICAgICAgICAndm9kX2NvbnRlbnQnOiBkLmdldCgndm9kQ29udGVudCcpIG9yICcnLAogICAgICAgICAgICAgICAgICAgICd0eXBlX25hbWUnOiBkLmdldCgndHlwZU5hbWUnKSBvciAnJywKICAgICAgICAgICAgICAgICAgICAndm9kX3BsYXlfZnJvbSc6ICckJCQnLmpvaW4oZnJvbXMpLAogICAgICAgICAgICAgICAgICAgICd2b2RfcGxheV91cmwnOiAnJCQkJy5qb2luKHVybHMpLAogICAgICAgICAgICAgICAgfSkKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgcmV0dXJuIHsnbGlzdCc6IG91dH0KCiAgICBkZWYgc2VhcmNoQ29udGVudChzZWxmLCBrZXksIHF1aWNrPUZhbHNlLCBwZz0nMScpOgogICAgICAgIHBhZ2UgPSBpbnQocGcgb3IgMSkKICAgICAgICB0cnk6CiAgICAgICAgICAgIHIgPSBzZWxmLl9jKCkuYXBpKCcvYXBpLnYxLlNlYXJjaFNlcnZpY2UvU2VhcmNoVm9kJywKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgUGIoKS5zKDEsIGtleSkudigyLCBwYWdlKS52KDMsIDMwKSwgU0NIX1NFQVJDSCkKICAgICAgICAgICAgbHN0ID0gW192b2QoeCkgZm9yIHggaW4gci5nZXQoJ2RhdGEnKSBvciBbXV0KICAgICAgICAgICAgcmV0dXJuIHsncGFnZSc6IHBhZ2UsICdwYWdlY291bnQnOiBwYWdlICsgKDEgaWYgci5nZXQoJ2hhc05leHQnKSBlbHNlIDApLAogICAgICAgICAgICAgICAgICAgICdsaW1pdCc6IDMwLCAndG90YWwnOiByLmdldCgndG90YWwnKSBvciBsZW4obHN0KSwgJ2xpc3QnOiBsc3R9CiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgcmV0dXJuIHsncGFnZSc6IHBhZ2UsICdwYWdlY291bnQnOiBwYWdlLCAnbGltaXQnOiAzMCwgJ3RvdGFsJzogMCwgJ2xpc3QnOiBbXX0KCiAgICBkZWYgcGxheWVyQ29udGVudChzZWxmLCBmbGFnLCBpZCwgdmlwRmxhZ3M9Tm9uZSk6CiAgICAgICAgdHJ5OgogICAgICAgICAgICB0b2tlbiA9IGlkWzc6XSBpZiBzdHIoaWQpLnN0YXJ0c3dpdGgoJ3llemk6Ly8nKSBlbHNlIGlkCiAgICAgICAgICAgIHJhdyA9IGJhc2U2NC51cmxzYWZlX2I2NGRlY29kZSh0b2tlbiArICc9JyAqICgtbGVuKHRva2VuKSAlIDQpKS5kZWNvZGUoKQogICAgICAgICAgICBzb3VyY2UsIHBhdGgsIHZpZCwgZXBpc29kZSA9IHJhdy5zcGxpdCgnfCcsIDMpCiAgICAgICAgICAgIGlmIHBhdGguc3RhcnRzd2l0aCgnaHR0cCcpOgogICAgICAgICAgICAgICAgcmV0dXJuIHsncGFyc2UnOiAxIGlmICgneW91a3UuY29tJyBpbiBwYXRoIG9yICdxcS5jb20nIGluIHBhdGggb3IgJ2lxaXlpJyBpbiBwYXRoIG9yICdtZ3R2JyBpbiBwYXRoKSBlbHNlIDAsCiAgICAgICAgICAgICAgICAgICAgICAgICdwbGF5VXJsJzogJycsICd1cmwnOiBwYXRoLCAnaGVhZGVyJzogeydVc2VyLUFnZW50JzogJ01vemlsbGEvNS4wJ319CiAgICAgICAgICAgIGV4dHJhID0gJyVzXG4lc1xuJXNcbiVzJyAlIChzb3VyY2UsIHBhdGgsIHZpZCwgZXBpc29kZSkKICAgICAgICAgICAgcGIgPSBQYigpLnMoMSwgc291cmNlKS5zKDIsIHBhdGgpLnYoMywgaW50KHZpZCkpLnYoNCwgaW50KGVwaXNvZGUpKQogICAgICAgICAgICByID0gc2VsZi5fYygpLmFwaSgnL2FwaS52MS5QYXJzZVNlcnZpY2UvUGFyc2VQbGF5VXJsJywgcGIsIFNDSF9QQVJTRSwgc2lnbmVkPVRydWUsIGV4dHJhPWV4dHJhKQogICAgICAgICAgICBkYXRhID0gci5nZXQoJ2RhdGEnKSBvciB7fQogICAgICAgICAgICB1cmwgPSBkYXRhLmdldCgndXJsJykgb3IgJycKICAgICAgICAgICAgaWYgdXJsLnN0YXJ0c3dpdGgoJ2h0dHAnKToKICAgICAgICAgICAgICAgIGhlYWRlciA9IHsnVXNlci1BZ2VudCc6ICdNb3ppbGxhLzUuMCd9CiAgICAgICAgICAgICAgICBpZiBpc2luc3RhbmNlKGRhdGEuZ2V0KCdoZWFkZXJzJyksIGRpY3QpOgogICAgICAgICAgICAgICAgICAgIGhlYWRlci51cGRhdGUoZGF0YVsnaGVhZGVycyddKQogICAgICAgICAgICAgICAgcmV0dXJuIHsncGFyc2UnOiAwLCAncGxheVVybCc6ICcnLCAndXJsJzogdXJsLCAnaGVhZGVyJzogaGVhZGVyfQogICAgICAgICAgICByZXR1cm4geydwYXJzZSc6IDEsICdwbGF5VXJsJzogJycsICd1cmwnOiBwYXRoLCAnaGVhZGVyJzogeydVc2VyLUFnZW50JzogJ01vemlsbGEvNS4wJ319CiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbiBhcyBlOgogICAgICAgICAgICAjIOKYhSDljp/mnaXmioogaWTvvIjlvaLlpoIgeWV6aTovL2Jhc2U2NO+8ieW9k+aSreaUvuWcsOWdgOi/lOWbniDih5Ig5pKt5pS+5Zmo5b+F54S26buR5bGP44CCCiAgICAgICAgICAgICMgICDov5nph4zmlLnmiJDvvJrog73ov5jljp/lh7rljp/lp4vnvZHpobXlnLDlnYDlsLHkuqTnu5nll4XmjqLvvIhwYXJzZT0x77yJ77yM5ZCm5YiZ5piO56Gu5oql5aSx6LSl44CCCiAgICAgICAgICAgIF91cmwgPSAnJwogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICBfdCA9IHN0cihpZCkKICAgICAgICAgICAgICAgIGlmIF90LnN0YXJ0c3dpdGgoJ3llemk6Ly8nKToKICAgICAgICAgICAgICAgICAgICBfdCA9IF90Wzc6XQogICAgICAgICAgICAgICAgX3JhdyA9IGJhc2U2NC51cmxzYWZlX2I2NGRlY29kZShfdCArICc9JyAqICgtbGVuKF90KSAlIDQpKS5kZWNvZGUoKQogICAgICAgICAgICAgICAgX3AgPSBfcmF3LnNwbGl0KCd8JywgMylbMV0KICAgICAgICAgICAgICAgIGlmIF9wLnN0YXJ0c3dpdGgoJ2h0dHAnKToKICAgICAgICAgICAgICAgICAgICBfdXJsID0gX3AKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIF91cmwgPSAnJwogICAgICAgICAgICBpZiBfdXJsOgogICAgICAgICAgICAgICAgcmV0dXJuIHsncGFyc2UnOiAxLCAncGxheVVybCc6ICcnLCAndXJsJzogX3VybCwgJ2hlYWRlcic6IHsnVXNlci1BZ2VudCc6ICdNb3ppbGxhLzUuMCd9fQogICAgICAgICAgICByZXR1cm4geydwYXJzZSc6IDEsICdwbGF5VXJsJzogJycsICd1cmwnOiAnJywKICAgICAgICAgICAgICAgICAgICAnaGVhZGVyJzogeydVc2VyLUFnZW50JzogJ01vemlsbGEvNS4wJ30sCiAgICAgICAgICAgICAgICAgICAgJ21zZyc6ICfop6PmnpDlpLHotKXvvJolcycgJSBzdHIoZSlbOjgwXX0K",
    "k4zone": "IyEvdXNyL2Jpbi9lbnYgcHl0aG9uMwojIC0qLSBjb2Rpbmc6IHV0Zi04IC0qLQoiIiIK572R55uY6IGa5ZCILnB5IOKAlCAyMiDnq5nogZrlkIjniYggwrcg5LqU5YWN55m75byV5pOO77yI57uT5p6E5Y+C54WnIOefreWJp+iBmuWQiC5wee+8iQoK6IO25ZuK6KGMID0g546p5YG2L+acqOWBti/lpJrlpJov5qyn5q2ML+S6jOWwjy/omY7mlpEv5b+r5pigL+iKseWNty/ljaHljaEv5Y2z5Yi7L+aMh+WNly/lj4zmmJ8v54ix55u8L+inheebmC/otqPnm5gv55uY5pCcL+ebmOaQnDIv55uY5pCcMy/lpKfnm5jmkJwv55qu5pCcL+Wwj+S6keaQnC/oirHlm60K54K56IO25ZuK5YiH5o2i56uZ54K555yL5YiG57G7L+a1t+aKpe+8m+aQnOe0ouS4gOasoeaQnOWFqOmDqOerme+8jOe7k+aenOinkuagh+W4puermeWQjeOAggrlhY3nmbvnm7Tpk77kupTlvJXmk47vvJpVQyAvIOWkuOWFiyAvIOWwj+mjnuacuihmZWlqaXBhbikgLyDok53lpY/kupEobGFuem91KSAvIOenu+WKqOS6keebmCh5dW4uMTM5Ke+8mwpVQyDotbAgcHI9VUNCcm93c2VyJmZyPXdlY2hhdO+8jOWkuOWFi+i1sCBwcj1wYyZmcj13ZWNoYXTvvJvkuKTogIXlnYfml6AgQ29va2llL3V0L+i9rOWtmO+8jOWkuOWFi+S/neeVmeacrOWcsOW5tuWPkeS7o+eQhuaKl+mZkOmAn++8jArlsI/po57mnLogMzAyIOebtOmTvuS4jemZkOmAn++8jOiTneWlj+i/hyBhY3dfc2NfX3YyIOaMkeaImOWPluebtOmTvu+8jOenu+WKqOS6keebmOebtOmTvuaYryBITFMgbTN1OO+8iOmhu+aSreaUvuaXtueOsOWPlu+8ieOAggoKSlNPTiDnur/ot6/lhpnms5XvvIjphY3nva7ph4zlj6rmjILov5nkuIDmnaHogZrlkIjnur/ot6/ljbPlj6/vvInvvJoKewogICJrZXkiOiAi572R55uY6IGa5ZCIIiwKICAibmFtZSI6ICLnvZHnm5giLAogICJ0eXBlIjogMywKICAiYXBpIjogIi4vcHkv572R55uY6IGa5ZCILnB5IiwKICAic2VhcmNoYWJsZSI6IDEsCiAgInF1aWNrU2VhcmNoIjogMSwKICAiZmlsdGVyYWJsZSI6IDEsCiAgImNoYW5nZWFibGUiOiAxLAogICJleHQiOiB7CiAgICAibW9kZSI6ICIiLAogICAgInVjX2Nvb2tpZSI6ICIiLAogICAgInF1YXJrX2Nvb2tpZSI6ICIiLAogICAgImZhc3QiOiAiMSIKICB9Cn0K6K+05piO77yaCi0gbW9kZe+8miIiID0g6IGa5ZCI5qih5byP77ybInVjIiA9IFVD5YWN55m75LiT56uZ77ybInF1YXJrIiA9IOWkuOWFi+WFjeeZu+S4k+erme+8mwogICJ1YyxxdWFyayLvvIjkuZ/orqQgInVjK3F1YXJrIiAvICJ1YyBxdWFyayIgLyAicGFuIu+8iT0gVUMr5aS45YWL5Y+M5qih5byP5LiT56uZ77ybCiAgImZqIi8ibHoiLyJ5ZCIgPSDlsI/po57mnLov6JOd5aWPL+enu+WKqOS6keebmOS4k+erme+8iOWPr+S4jiB1Yy9xdWFyayDnu4TlkIjvvIzlpoIgInVjLGZqIu+8ieOAggogIOWPjOaooeW8j+mqjOivgeivreS5ieS4uiLmiJYi77yaVUMg5oiW5aS45YWL5Lu75LiA6IO95pKt5Y2z5L+d55WZ44CCCi0gdWNfY29va2llIC8gcXVhcmtfY29va2llIOaYr+WPr+mAieeahOiHquaciei0puWPtyBDb29raWXvvIzpu5jorqTnlZnnqbrljbPlj6/jgIIKICDimIUgMjAyNi0xMS0yNyDlrp7mtYsgVUPvvIhwcj1VQ0Jyb3dzZXLvvInkuI7lpLjlhYvvvIhwcj1wYy91Y3Byb++8ieWdh+WPr+e7jyBmcj13ZWNoYXQg5Yy/5ZCN5Y+W55u06ZO+77yMCiAgICDml6AgQ29va2ll44CBdXQg5oiW6L2s5a2Y77yMNUdCIOe6p+inhumikSBBUEkgMjAw44CB5aqS5L2TIDIwNu+8m+WkuOWFi+S4jeimgeS9v+eUqCBwcj1VQ0Jyb3dzZXLvvIjkvJrmiqUgNDEwMjfvvInjgIIKLSBmYXN077ya5LuF6IGa5ZCI5qih5byPIuS7hVVD5YWN55m7L+S7heWkuOWFi+WFjeeZuyLnrZvpgInnlKjvvIwxPeWPquafpeacieaXoOmTvuaOpe+8iOW/q++8ie+8jDA96YCQ5p2h6K+V5pKt77yI5YeG5L2G5oWi77yJ44CCCi0g5aS45YWL5Yy/5ZCN5pKt5pS+6Ieq5Yqo5L2/55So5pys5Zyw5bm25Y+R5Luj55CG77yM5peg6ZyA5Lu75L2V5byA5YWz5oiW57q/56iL5Y+C5pWw77yb5Luj55CG5YaF6YOo5Zu65a6aOTbnur/nqIvvvIwKICDkvb/nlKjlhbHkuqvpmJ/liJfliqjmgIHpooblnZfjgIE0OE1pQiDmnInnlYzpooTor7vlkozmhaLlnZfooaXmi4njgIIKLSBVQyDml6DpmZDlhY3nmbsgPSBwYy1hcGkvZmlsZS9kb3dubG9hZD9wcj1VQ0Jyb3dzZXImZnI9d2VjaGF0IOWMv+WQjeebtOmTvu+8iDIwMjYtMTEtMjcg5a6e5rWL5oGi5aSN77yJ44CCCgrjgJDpu5jlvbHop4YgLyBXZWJIVFYg5L2/55So6K+05piO44CRCum7mOW9seinhuWfuuS6jiBGb25nTWkgLyBDYXRWb2QgLyBXZWJIVFYg5YaF5qC477yMUHl0aG9uIOermea6kOeUqCBDaGFxdW9weSDov5DooYzvvIwK5pys5paH5Lu25a6M5YWo6YG15b6q5YW2IFNwaWRlciDmjqXlj6PvvIzlj6/nm7TmjqXliqDovb3jgILkuKTnp43mlrnlvI/vvJoKICAxKSDmnKzlnLDmlofku7bvvJrmiormnKzmlofku7bmlL7liLDmiYvmnLogL3NkY2FyZC9weS8g55uu5b2V77yM6YWN572u6YeMIGFwaSDloavvvJoKICAgICBmaWxlOi8vL3NkY2FyZC9weS80S+S4k+WMul/pu5jlvbHop4bniYgucHkKICAyKSDov5znqIsgVVJM77ya5oqK5pys5paH5Lu25pS+5Yiw5Y+v6K6/6Zeu55qE5Zyw5Z2A77yMYXBpIOebtOaOpeWhq+ivpSBodHRwKHMpIOmTvuaOpeOAggrpu5jlvbHop4bjgIzorr7nva4g4oaSIOeCueaSrSDihpIg5paw5aKe44CN57KY6LS05LiL6Z2i55qE5Y2V57q/6LevIEpTT04g5Y2z5Y+v77yaCnsKICAia2V5IjogIms0em9uZSIsCiAgIm5hbWUiOiAiNEvkuJPljLoiLAogICJ0eXBlIjogMywKICAiYXBpIjogImZpbGU6Ly8vc2RjYXJkL3B5LzRL5LiT5Yy6X+m7mOW9seinhueJiC5weSIsCiAgInNlYXJjaGFibGUiOiAxLAogICJxdWlja1NlYXJjaCI6IDEsCiAgImZpbHRlcmFibGUiOiAxLAogICJjaGFuZ2VhYmxlIjogMSwKICAiZXh0IjogeyJtb2RlIjogIiIsICJ1Y19jb29raWUiOiAiIiwgInF1YXJrX2Nvb2tpZSI6ICIiLCAiZmFzdCI6ICIxIn0KfQoyMDI2LTEyLTIwIOWunua1i++8mummlumhtS/liIbnsbsv6K+m5oOFL+aSreaUvuWFqOmTvui3r+WPr+eUqO+8jOaSreaUvuebtOmTviAyMDYgdmlkZW8vbXA044CCCiIiIgoKaW1wb3J0IHN5cwppbXBvcnQgc3NsCmltcG9ydCBodHRwLmNvb2tpZWphcgppbXBvcnQgb3MKaW1wb3J0IGpzb24KaW1wb3J0IHRpbWUKaW1wb3J0IGhhc2hsaWIKaW1wb3J0IGRpZmZsaWIKaW1wb3J0IHJlCmltcG9ydCB0aHJlYWRpbmcKaW1wb3J0IHF1ZXVlIGFzIF9xdWV1ZQppbXBvcnQgdXJsbGliLmVycm9yCmZyb20gdXJsbGliLnBhcnNlIGltcG9ydCBxdW90ZSwgdW5xdW90ZSwgdXJsZW5jb2RlCmZyb20gY29uY3VycmVudC5mdXR1cmVzIGltcG9ydCBUaHJlYWRQb29sRXhlY3V0b3IsIHdhaXQsIGFzX2NvbXBsZXRlZAoKaW1wb3J0IHJlcXVlc3RzCnRyeToKICAgIGZyb20gcmVxdWVzdHMuYWRhcHRlcnMgaW1wb3J0IEhUVFBBZGFwdGVyCiAgICBmcm9tIHVybGxpYjMudXRpbC5yZXRyeSBpbXBvcnQgUmV0cnkKZXhjZXB0IEV4Y2VwdGlvbjoKICAgIEhUVFBBZGFwdGVyID0gTm9uZQogICAgUmV0cnkgPSBOb25lCgpzeXMucGF0aC5hcHBlbmQoJy4uJykKdHJ5OgogICAgZnJvbSBiYXNlLnNwaWRlciBpbXBvcnQgU3BpZGVyCmV4Y2VwdCBJbXBvcnRFcnJvcjoKICAgIGNsYXNzIFNwaWRlcjoKICAgICAgICBkZWYgaW5pdChzZWxmLCBleHRlbmQ9IiIpOgogICAgICAgICAgICBwYXNzCgp0cnk6CiAgICBmcm9tIGJzNCBpbXBvcnQgQmVhdXRpZnVsU291cApleGNlcHQgSW1wb3J0RXJyb3I6CiAgICBCZWF1dGlmdWxTb3VwID0gTm9uZQoKTU9CSUxFX1VBID0gKCJNb3ppbGxhLzUuMCAoTGludXg7IEFuZHJvaWQgMTE7IE0yMDA3SjNTQyBCdWlsZC9SS1ExLjIwMDgyNi4wMDI7IHd2KSAiCiAgICAgICAgICAgICAiQXBwbGVXZWJLaXQvNTM3LjM2IChLSFRNTCwgbGlrZSBHZWNrbykgVmVyc2lvbi80LjAgQ2hyb21lLzc3LjAuMzg2NS4xMjAgIgogICAgICAgICAgICAgIk1RUUJyb3dzZXIvNi4yIFRCUy8wNDU3MTQgTW9iaWxlIFNhZmFyaS81MzcuMzYiKQpQQ19VQSA9ICgiTW96aWxsYS81LjAgKFdpbmRvd3MgTlQgMTAuMDsgV2luNjQ7IHg2NCkgQXBwbGVXZWJLaXQvNTM3LjM2IChLSFRNTCwgbGlrZSBHZWNrbykgIgogICAgICAgICAidWMtY2xvdWQtZHJpdmUvMi41LjIwIENocm9tZS8xMDAuMC40ODk2LjE2MCBFbGVjdHJvbi8xOC4zLjUuNC1iNDc4NDkxMTAwICIKICAgICAgICAgIlNhZmFyaS81MzcuMzYgQ2hhbm5lbC9wY2trX290aGVyX2NoIikKVFZfVUEgPSAoIk1vemlsbGEvNS4wIChMaW51eDsgVTsgQW5kcm9pZCAxMjsgemgtY247IFYyMjM4QSBCdWlsZC9WNDE3SVIpICIKICAgICAgICAgIkFwcGxlV2ViS2l0LzUzMy4xIChLSFRNTCwgbGlrZSBHZWNrbykgTW9iaWxlIFNhZmFyaS81MzMuMSIpCkRBUlRfVUEgPSAiRGFydC8yLjE5KGRhcnQ6aW8pIgoKVklERU9fRVhUID0gKCcubXA0JywgJy5ta3YnLCAnLnRzJywgJy5pc28nLCAnLnJtdmInLCAnLmF2aScsICcubW92JywgJy5tcGVnJywgJy5tcGcnLAogICAgICAgICAgICAgJy53bXYnLCAnLjNncCcsICcuYXNmJywgJy5tNHYnLCAnLmZsdicsICcudm9iJywgJy5zdHJtJywgJy50cCcsICcuZjR2JywKICAgICAgICAgICAgICcud2VibScsICcubTJ0cycsICcub2d2JykKCgpkZWYgX2lzX3ZpZGVvX25hbWUobmFtZSk6CiAgICAiIiLop4bpopHmianlsZXlkI3lhZzlupXvvJrliIbkuqvogIXmlLnlkI7nvIDkvKroo4XpmLLlkozosJDml7bvvIzmnI3liqHnq6/kvJrmiormlofku7blvZLliLAgY2F0ZWdvcnk9Ne+8iOWFtuS7lu+8ie+8jAogICAgX3dhbGsg5Y+q6K6kIGNhdGVnb3J5IDEvMiDkvJrmvI/mlLbvvJvmjInmianlsZXlkI3nmb3lkI3ljZXlho3lhZzkuIDlsYLvvIgyMSDnp43vvInjgIIKICAgIC50b3JyZW50IOS4jeWcqOeZveWQjeWNle+8jOS+neeEtuato+ehruaOkumZpOOAgiIiIgogICAgcmV0dXJuIHN0cihuYW1lIG9yICIiKS5sb3dlcigpLmVuZHN3aXRoKFZJREVPX0VYVCkKCiMgLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tCiMg572R55uY6ZO+5o6l5q2j5YiZ77yI6K+m5oOF6aG16YCa55So5o+Q5Y+W77yJCiMgLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tClBBTl9SRVMgPSBbCiAgICAoIlVDIiwgICByZS5jb21waWxlKHIiaHR0cHM/Oi8vZHJpdmVcLnVjXC5jbi9zL1swLTlhLXpBLVpdKyg/Olw/cHdkPVx3Kyk/IikpLAogICAgKCLlpLjlhYsiLCAgcmUuY29tcGlsZShyImh0dHBzPzovL3BhblwucXVhcmtcLmNuL3MvWzAtOWEtekEtWl0rKD86XD9wd2Q9XHcrKT8iKSksCiAgICAoIueZvuW6piIsICByZS5jb21waWxlKHIiaHR0cHM/Oi8vcGFuXC5iYWlkdVwuY29tL3MvWzAtOWEtekEtWl9cLV0rKD86XD9wd2Q9XHcrKT8iKSksCiAgICAoIui/hembtyIsICByZS5jb21waWxlKHIiaHR0cHM/Oi8vcGFuXC54dW5sZWlcLmNvbS9zL1tcd1wtXSsiKSksCiAgICAoIuWkqee/vCIsICByZS5jb21waWxlKHIiaHR0cHM/Oi8vY2xvdWRcLjE4OVwuY24vKD86dC98d2ViL3NoYXJlXD9jb2RlPSlbXHddKyIpKSwKICAgICgi6Zi/6YeMIiwgIHJlLmNvbXBpbGUociJodHRwcz86Ly8oPzp3d3dcLik/KD86YWxpeXVuZHJpdmV8YWxpcGFuKVwuY29tL3MvW1x3XSsiKSksCiAgICAoIuenu+WKqCIsICByZS5jb21waWxlKHIiaHR0cHM/Oi8vY2FpeXVuXC4xMzlcLmNvbS9bXHcvXSsiKSksCiAgICAjID09PT09IOaWsOWinu+8muS4ieS4quW3suWunua1i+WFjeeZu+WPr+aSreeahOe9keebmCA9PT09PQogICAgKCLlsI/po57mnLoiLCByZS5jb21waWxlKHIiaHR0cHM/Oi8vc2hhcmVcLmZlaWppcGFuXC5jb20vcy9bQS1aYS16MC05XSsiKSksCiAgICAoIuiTneWljyIsICByZS5jb21waWxlKHIiaHR0cHM/Oi8vW2EtejAtOS5cLV0qbGFuem91W2Etel0qXC4oPzpjb218bmV0fG9yZ3xjbikvW15cc1wiJzw+XSsiKSksCiAgICAoIuenu+WKqOS6keebmCIsIHJlLmNvbXBpbGUociJodHRwcz86Ly95dW5cLjEzOVwuY29tL3NoYXJld2ViLyM/Lz93Py9pL1tBLVphLXowLTldKyIpKSwKXQoKCmRlZiBtYWtlX3Nlc3Npb24odWE9TU9CSUxFX1VBKToKICAgIHMgPSByZXF1ZXN0cy5TZXNzaW9uKCkKICAgIHMuaGVhZGVycy51cGRhdGUoeyJVc2VyLUFnZW50IjogdWF9KQogICAgaWYgSFRUUEFkYXB0ZXIgaXMgbm90IE5vbmUgYW5kIFJldHJ5IGlzIG5vdCBOb25lOgogICAgICAgIHRyeToKICAgICAgICAgICAgcmV0cnkgPSBSZXRyeSh0b3RhbD0xLCBiYWNrb2ZmX2ZhY3Rvcj0wLjIsIHN0YXR1c19mb3JjZWxpc3Q9WzQyOSwgNTAwLCA1MDIsIDUwM10pCiAgICAgICAgICAgIGFkYXB0ZXIgPSBIVFRQQWRhcHRlcihtYXhfcmV0cmllcz1yZXRyeSwgcG9vbF9jb25uZWN0aW9ucz04LCBwb29sX21heHNpemU9MzIpCiAgICAgICAgICAgIHMubW91bnQoImh0dHBzOi8vIiwgYWRhcHRlcikKICAgICAgICAgICAgcy5tb3VudCgiaHR0cDovLyIsIGFkYXB0ZXIpCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgcGFzcwogICAgcmV0dXJuIHMKCgpkZWYgX2Vuc3VyZV91cmwoc2l0ZSk6CiAgICAiIiLmh5LmjqLmtYvplZzlg4/vvJrpppbmrKHnlKjliLDor6Xnq5nml7bmiY0gSEVBRCDmjqLmtYvvvIgzcyDotoXml7bvvInvvIzliqDovb3mnJ/pm7bnvZHnu5wiIiIKICAgIGlmIHNpdGUuZ2V0KCJfdXJsX29rIik6CiAgICAgICAgcmV0dXJuCiAgICBvayA9IEZhbHNlCiAgICBmb3IgX2F0dCBpbiByYW5nZSgyKTogICAgICAgICAgICMg5oqW5LiA5qyh5bCx54aU5patNeWIhumSn+WkqueLoO+8muavj+S4qumVnOWDj+aOouS4pOi9ruWGjeWIpOatuwogICAgICAgIGZvciB1IGluIHNpdGVbInNpdGUiXToKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgc2l0ZVsic2Vzc2lvbiJdLmhlYWQodSwgdGltZW91dD0yLjUsIGFsbG93X3JlZGlyZWN0cz1UcnVlKQogICAgICAgICAgICAgICAgc2l0ZVsidXJsIl0gPSB1CiAgICAgICAgICAgICAgICBvayA9IFRydWUKICAgICAgICAgICAgICAgIGJyZWFrCiAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICAjIOacieeahOerme+8iOWmgiBkbWh5IOmVnOWDj++8ieaLkue7nSBIRUFE77yaR0VUIOa1geW8j+ihpeaOouS4gOasoQogICAgICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgICAgIHIgPSBzaXRlWyJzZXNzaW9uIl0uZ2V0KHUsIHRpbWVvdXQ9Mywgc3RyZWFtPVRydWUpCiAgICAgICAgICAgICAgICAgICAgci5jbG9zZSgpCiAgICAgICAgICAgICAgICAgICAgc2l0ZVsidXJsIl0gPSB1CiAgICAgICAgICAgICAgICAgICAgb2sgPSBUcnVlCiAgICAgICAgICAgICAgICAgICAgYnJlYWsKICAgICAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICAgICAgY29udGludWUKICAgICAgICBpZiBvazoKICAgICAgICAgICAgYnJlYWsKICAgIHNpdGVbIl91cmxfb2siXSA9IFRydWUKICAgIGlmIG5vdCBvazoKICAgICAgICAjIOWFqOmDqOmVnOWDj+mDvei/nuS4jeS4iu+8mueGlOaWrSA1IOWIhumSn++8jOS5i+WQjuavj+asoeWKoOi9vS/mkJzntKLnm7TmjqXot7Pov4fkuI3lho3nmb3nrYkKICAgICAgICBzaXRlWyJfZGVhZF91bnRpbCJdID0gdGltZS50aW1lKCkgKyAzMDAKCgpkZWYgaHR0cF9nZXQoc2Vzc2lvbiwgdXJsLCB0aW1lb3V0PTgsIGhlYWRlcnM9Tm9uZSwgYmluYXJ5PUZhbHNlKToKICAgIHIgPSBzZXNzaW9uLmdldCh1cmwsIHRpbWVvdXQ9dGltZW91dCwgaGVhZGVycz1oZWFkZXJzIG9yIHt9KQogICAgci5lbmNvZGluZyA9ICd1dGYtOCcKICAgIHJldHVybiByLmNvbnRlbnQgaWYgYmluYXJ5IGVsc2Ugci50ZXh0CgoKCgojIC0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLQojIFVDIOe9keebmOino+aekO+8iOWFseeUqOS4gOS7ve+8jOadpeiHquWOnyDnvZHnm5jmkJzntKIucHnvvIkKIyAtLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0KY2xhc3MgVUNEcml2ZToKICAgIFBDX0FQSSA9ICJodHRwczovL3BjLWFwaS51Yy5jbi8xL2Nsb3VkZHJpdmUiCiAgICBPUEVOX0FQSSA9ICJodHRwczovL29wZW4tYXBpLWRyaXZlLnVjLmNuIgogICAgU0hBUkVfUkUgPSByZS5jb21waWxlKHIiaHR0cHM/Oi8vZHJpdmVcLnVjXC5jbi9zLyhbMC05YS16QS1aXSspKD86XD9wd2Q9KFx3KykpPyIpCgogICAgZGVmIF9faW5pdF9fKHNlbGYsIGNvb2tpZT0iIik6CiAgICAgICAgc2VsZi5jb29raWUgPSBjb29raWUKICAgICAgICBzZWxmLl9zdG9rZW5fY2FjaGUgPSB7fQogICAgICAgIHNlbGYuX21hY2hpbmVfY29kZSA9IE5vbmUKCiAgICAjIC0tLS0tLS0tLS0g5YWs5YWxIC0tLS0tLS0tLS0KICAgIGRlZiBfaGVhZGVyc19jb21tb24oc2VsZik6CiAgICAgICAgcmV0dXJuIHsiUmVmZXJlciI6ICJodHRwczovL2RyaXZlLnVjLmNuIiwgIkNvb2tpZSI6IHNlbGYuY29va2llIG9yICIiLCAiVXNlci1BZ2VudCI6IFBDX1VBfQoKICAgIGRlZiBfaGVhZGVyc19hbm9uKHNlbGYpOgogICAgICAgIHJldHVybiB7IlVzZXItQWdlbnQiOiBQQ19VQSwgIkFjY2VwdC1FbmNvZGluZyI6ICJpZGVudGl0eSIsICJSZWZlcmVyIjogImh0dHBzOi8vZHJpdmUudWMuY24ifQoKICAgIGRlZiBfcG9zdF9qc29uKHNlbGYsIHVybCwgYm9keSwgaGVhZGVycz1Ob25lLCB0aW1lb3V0PTIwKToKICAgICAgICBoZHJzID0geyJVc2VyLUFnZW50IjogUENfVUEsICJDb250ZW50LVR5cGUiOiAiYXBwbGljYXRpb24vanNvbjsgY2hhcnNldD11dGYtOCJ9CiAgICAgICAgaWYgaGVhZGVyczoKICAgICAgICAgICAgaGRycy51cGRhdGUoaGVhZGVycykKICAgICAgICByZXNwID0gcmVxdWVzdHMucG9zdCh1cmwsIGpzb249Ym9keSwgaGVhZGVycz1oZHJzLCB0aW1lb3V0PXRpbWVvdXQpCiAgICAgICAgcmVzcC5lbmNvZGluZyA9ICJ1dGYtOCIKICAgICAgICByZXR1cm4gcmVzcC50ZXh0CgogICAgZGVmIHNoYXJlX3Rva2VuKHNlbGYsIHB3ZF9pZCwgcGFzc2NvZGU9IiIpOgogICAgICAgIHVybCA9IGYie3NlbGYuUENfQVBJfS9zaGFyZS9zaGFyZXBhZ2UvdG9rZW4/X190PXtpbnQodGltZS50aW1lKCkgKiAxMDAwKX0iCiAgICAgICAgYm9keSA9IHsicHdkX2lkIjogcHdkX2lkLCAicGFzc2NvZGUiOiBwYXNzY29kZSBvciAiIn0KICAgICAgICB0ZXh0ID0gc2VsZi5fcG9zdF9qc29uKHVybCwgYm9keSwgc2VsZi5faGVhZGVyc19jb21tb24oKSkKICAgICAgICBkYXRhID0ganNvbi5sb2Fkcyh0ZXh0KQogICAgICAgIHN0b2tlbiA9IChkYXRhLmdldCgiZGF0YSIpIG9yIHt9KS5nZXQoInN0b2tlbiIsICIiKQogICAgICAgIGlmIHN0b2tlbjoKICAgICAgICAgICAgc2VsZi5fc3Rva2VuX2NhY2hlW3B3ZF9pZF0gPSBzdG9rZW4KICAgICAgICByZXR1cm4gZGF0YSwgc3Rva2VuCgogICAgZGVmIF9nZXRfc3Rva2VuKHNlbGYsIHB3ZF9pZCwgcGFzc2NvZGU9IiIpOgogICAgICAgIGlmIHB3ZF9pZCBpbiBzZWxmLl9zdG9rZW5fY2FjaGU6CiAgICAgICAgICAgIHJldHVybiBzZWxmLl9zdG9rZW5fY2FjaGVbcHdkX2lkXQogICAgICAgIF8sIHN0b2tlbiA9IHNlbGYuc2hhcmVfdG9rZW4ocHdkX2lkLCBwYXNzY29kZSkKICAgICAgICByZXR1cm4gc3Rva2VuCgogICAgZGVmIGxpc3RfdmlkZW9zKHNlbGYsIHNoYXJlX3VybCwgcGFzc2NvZGU9IiIsIGxpbWl0PTApOgogICAgICAgICIiIui/lOWbniBbeydmaWQnLCdmaWxlX25hbWUnLCdzaXplJywnc2hhcmVfZmlkX3Rva2VuJywncHdkX2lkJywnc3Rva2VuJ31dCiAgICAgICAgbGltaXQ+MCDml7bmib7liLAgbGltaXQg5Liq6KeG6aKR5Y2z5YGc77yI6aqM6K+B5Zy65pmv5YWN5pW05qCR6YGN5Y6G77yJIiIiCiAgICAgICAgbSA9IHNlbGYuU0hBUkVfUkUuc2VhcmNoKHNoYXJlX3VybCBvciAiIikKICAgICAgICBpZiBub3QgbToKICAgICAgICAgICAgcmV0dXJuIFtdCiAgICAgICAgcHdkX2lkLCB1cmxfcHdkID0gbS5ncm91cCgxKSwgbS5ncm91cCgyKQogICAgICAgIHBjID0gcGFzc2NvZGUgb3IgdXJsX3B3ZCBvciAiIgogICAgICAgIHRyeToKICAgICAgICAgICAgc3Rva2VuID0gc2VsZi5fZ2V0X3N0b2tlbihwd2RfaWQsIHBjKQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHJldHVybiBbXQogICAgICAgIGlmIG5vdCBzdG9rZW46CiAgICAgICAgICAgIHJldHVybiBbXQogICAgICAgIG91dCA9IFtdCiAgICAgICAgc2VsZi5fd2Fsayhwd2RfaWQsIHN0b2tlbiwgIjAiLCBvdXQsIGRlcHRoPTAsIGxpbWl0PWxpbWl0KQogICAgICAgIHJldHVybiBvdXQKCiAgICBkZWYgX3dhbGsoc2VsZiwgcHdkX2lkLCBzdG9rZW4sIHBkaXJfZmlkLCBvdXQsIGRlcHRoLCBsaW1pdD0wKToKICAgICAgICBpZiBkZXB0aCA+IDEyIG9yIChsaW1pdCBhbmQgbGVuKG91dCkgPj0gbGltaXQpOgogICAgICAgICAgICByZXR1cm4KICAgICAgICBwYWdlID0gMQogICAgICAgIHdoaWxlIFRydWU6CiAgICAgICAgICAgIHVybCA9IChmIntzZWxmLlBDX0FQSX0vc2hhcmUvc2hhcmVwYWdlL2RldGFpbD9wcj1VQ0Jyb3dzZXImZnI9cGMiCiAgICAgICAgICAgICAgICAgICBmIiZwd2RfaWQ9e3B3ZF9pZH0mc3Rva2VuPXtxdW90ZShzdG9rZW4pfSZwZGlyX2ZpZD17cGRpcl9maWR9IgogICAgICAgICAgICAgICAgICAgZiImZm9yY2U9MCZfcGFnZT17cGFnZX0mX3NpemU9NTAmX3NvcnQ9ZmlsZV90eXBlOmFzYyxmaWxlX25hbWU6YXNjIikKICAgICAgICAgICAgciA9IHJlcXVlc3RzLmdldCh1cmwsIGhlYWRlcnM9c2VsZi5faGVhZGVyc19jb21tb24oKSwgdGltZW91dD0xMCkKICAgICAgICAgICAgci5lbmNvZGluZyA9ICJ1dGYtOCIKICAgICAgICAgICAgZGF0YSA9IHIuanNvbigpCiAgICAgICAgICAgIGl0ZW1zID0gKGRhdGEuZ2V0KCJkYXRhIikgb3Ige30pLmdldCgibGlzdCIpIG9yIFtdCiAgICAgICAgICAgIGlmIG5vdCBpdGVtczoKICAgICAgICAgICAgICAgIGJyZWFrCiAgICAgICAgICAgIGZvciBpdCBpbiBpdGVtczoKICAgICAgICAgICAgICAgIGlmIGl0LmdldCgiZGlyIik6CiAgICAgICAgICAgICAgICAgICAgc2VsZi5fd2Fsayhwd2RfaWQsIHN0b2tlbiwgaXQuZ2V0KCJmaWQiLCAiMCIpLCBvdXQsIGRlcHRoICsgMSwgbGltaXQpCiAgICAgICAgICAgICAgICBlbGlmIGl0LmdldCgiZmlsZSIpIGFuZCAoaXQuZ2V0KCJjYXRlZ29yeSIpIGluICgxLCAyKQogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIG9yIF9pc192aWRlb19uYW1lKGl0LmdldCgiZmlsZV9uYW1lIikpKToKICAgICAgICAgICAgICAgICAgICBvdXQuYXBwZW5kKHsiZmlkIjogaXQuZ2V0KCJmaWQiLCAiIiksCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgImZpbGVfbmFtZSI6IGl0LmdldCgiZmlsZV9uYW1lIiwgIuacquWRveWQjSIpLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICJzaXplIjogaXQuZ2V0KCJzaXplIiwgMCksCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgInNoYXJlX2ZpZF90b2tlbiI6IGl0LmdldCgic2hhcmVfZmlkX3Rva2VuIiwgIiIpLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICJwd2RfaWQiOiBwd2RfaWQsICJzdG9rZW4iOiBzdG9rZW59KQogICAgICAgICAgICAgICAgaWYgbGltaXQgYW5kIGxlbihvdXQpID49IGxpbWl0OgogICAgICAgICAgICAgICAgICAgIHJldHVybgogICAgICAgICAgICBpZiBsZW4oaXRlbXMpIDwgNTA6CiAgICAgICAgICAgICAgICBicmVhawogICAgICAgICAgICBwYWdlICs9IDEKCiAgICAjIC0tLS0tLS0tLS0g5pKt5pS+6ZO+IDHvvJrljL/lkI3nm7Tpk77vvIjml6DpmZDvvIkgLS0tLS0tLS0tLQogICAgZGVmIGRvd25sb2FkX3VybF9hbm9uKHNlbGYsIHB3ZF9pZCwgZmlkLCBmaWRfdG9rZW4pOgogICAgICAgICIiIlVDIOW+ruS/oeWuouaIt+err+WMv+WQjemAmumBk++8muWPquW4piBzdG9rZW4gKyDmlofku7YgdG9rZW7vvIzml6AgQ29va2ll44CBdXQg5oiW6L2s5a2Y44CCCiAgICAgICAgMjAyNi0xMS0yNyDlrp7mtYvvvJrmma7pgJrop4bpopHlj4ogNUdCIOe6p+inhumikeWdhyBBUEkgMjAw44CB5aqS5L2TIDIwNuOAgiIiIgogICAgICAgIHRyeToKICAgICAgICAgICAgc3Rva2VuID0gc2VsZi5fZ2V0X3N0b2tlbihwd2RfaWQpIG9yICIiCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgc3Rva2VuID0gIiIKICAgICAgICBib2R5ID0geyJmaWRzIjogW2ZpZF0sICJmaWRzX3Rva2VuIjogW2ZpZF90b2tlbl0sICJwd2RfaWQiOiBwd2RfaWQsCiAgICAgICAgICAgICAgICAic3Rva2VuIjogc3Rva2VuLCAic3BlZWR1cF9zZXNzaW9uIjogIiJ9CiAgICAgICAgdXJsID0gZiJ7c2VsZi5QQ19BUEl9L2ZpbGUvZG93bmxvYWQ/cHI9VUNCcm93c2VyJmZyPXdlY2hhdCIKICAgICAgICB0ZXh0ID0gc2VsZi5fcG9zdF9qc29uKHVybCwgYm9keSwgc2VsZi5faGVhZGVyc19hbm9uKCkpCiAgICAgICAgZGF0YSA9IGpzb24ubG9hZHModGV4dCkKICAgICAgICBhcnIgPSBkYXRhLmdldCgiZGF0YSIpIG9yIFtdCiAgICAgICAgaWYgbm90IGFycjoKICAgICAgICAgICAgcmV0dXJuICIiCiAgICAgICAgcmV0dXJuIGFyclswXS5nZXQoImRvd25sb2FkX3VybCIsICIiKSBvciAiIgoKICAgIGRlZiBwbGF5X2Fub255bW91cyhzZWxmLCBwd2RfaWQsIGZpZCwgZmlkX3Rva2VuKToKICAgICAgICAiIiJqYXIg55qEIHEoKSDml6DpmZDliIbmlK/vvJroo7jnm7Tpk74gKyBmKCkg5aS077yM5YWz6ZSu5pivIFJlZmVyZXIgPSBkb3dubG9hZF91cmwgKyAnXFwn77yIQ0ROIOWbnuiwg+mJtOadg+iupOWug++8iSIiIgogICAgICAgIGRsID0gc2VsZi5kb3dubG9hZF91cmxfYW5vbihwd2RfaWQsIGZpZCwgZmlkX3Rva2VuKQogICAgICAgIGlmIG5vdCBkbDoKICAgICAgICAgICAgcmV0dXJuIHsicGFyc2UiOiAwLCAidXJsIjogIiIsICJoZWFkZXIiOiBzZWxmLl9oZWFkZXJzX2Fub24oKX0KICAgICAgICByZXR1cm4geyJwYXJzZSI6IDAsICJ1cmwiOiBkbCwKICAgICAgICAgICAgICAgICJoZWFkZXIiOiB7IlVzZXItQWdlbnQiOiBQQ19VQSwgIkFjY2VwdC1FbmNvZGluZyI6ICJpZGVudGl0eSIsICJSZWZlcmVyIjogZGwgKyAiXFwifX0KCiAgICBkZWYgc3RyZWFtX2FsaXZlKHNlbGYsIGRsLCB0aW1lb3V0PTYpOgogICAgICAgICIiIuaOoua1iyBDRE4g55u06ZO+5piv5ZCm55yf6IO95rWB5Ye65a2X6IqC77yIUmFuZ2UgMC0wIOWktOaOoua1i++8jOS4juaSreaUvuWQjOivt+axguWktO+8ieOAggogICAgICAgIOiEmuacrOWwsei3keWcqOaSreaUvuiuvuWkh+S4iu+8mui/memHjOi/nuS4jeS4ii/ooqvmi5LvvIzmkq3mlL7lmajkuIDmoLfnvJPlhrLmrbsg4oaSIOWIpOS4jeWPr+aSrSIiIgogICAgICAgIGlmIG5vdCBkbDoKICAgICAgICAgICAgcmV0dXJuIEZhbHNlCiAgICAgICAgdHJ5OgogICAgICAgICAgICByID0gcmVxdWVzdHMuZ2V0KGRsLCBoZWFkZXJzPXsiVXNlci1BZ2VudCI6IFBDX1VBLCAiQWNjZXB0LUVuY29kaW5nIjogImlkZW50aXR5IiwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIlJlZmVyZXIiOiBkbCArICJcXCIsICJSYW5nZSI6ICJieXRlcz0wLTAifSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICBzdHJlYW09VHJ1ZSwgdGltZW91dD10aW1lb3V0KQogICAgICAgICAgICBvayA9IHIuc3RhdHVzX2NvZGUgaW4gKDIwMCwgMjA2KQogICAgICAgICAgICByLmNsb3NlKCkKICAgICAgICAgICAgcmV0dXJuIG9rCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgcmV0dXJuIEZhbHNlCgoKIyAtLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0KIyDlpLjlhYvnvZHnm5jop6PmnpDvvIjlhY3nmbvnm7Tpk77vvIkKIwojIOS4jiBVQyDlrozlhajlr7nnp7DnmoTkuIDlpZfmnLrliLbvvJrliIbkuqvmnKrov4fmnJ8g4oaSIOWMv+WQjeWxleW8gOWHuuinhumikSDihpIg5Yy/5ZCN55u06ZO+5Y+v5Y+WIOKGkiBDRE4g5aS05o6i5rWL5Y+v6L+eCiMg4piFIDIwMjYtMTEtMjcg5Yy/5ZCN6YCa6YGT77yaZmlsZS9kb3dubG9hZCDkvb/nlKggcHI9cGMmZnI9d2VjaGF077yMCiMgICDlj6rluKYgc3Rva2VuICsg5paH5Lu2IHRva2Vu77yM54us56uL6K+35rGC5LiN5bimIENvb2tpZe+8jOS4jemcgOimgSB1dCDmiJbovazlrZjvvJs1R0Ig57qn6KeG6aKR5a6e5rWLIDIwMC8yMDbjgIIKIyDimIUg6YWN572uIHF1YXJrX2Nvb2tpZSDml7bku43kv53nlZnljp/nmbvlvZXpgJrpgZPvvJvljL/lkI3mkq3mlL7kuI4gQ0ROIOaOoua1i+S4jeWGjeS+nei1luaXp+S8muivnSBjb29raWXjgIIKIyAtLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0KY2xhc3MgUXVhcmtEcml2ZToKICAgIFBDX0FQSSA9ICJodHRwczovL2RyaXZlLXBjLnF1YXJrLmNuLzEvY2xvdWRkcml2ZSIKICAgIFNIQVJFX1JFID0gcmUuY29tcGlsZShyImh0dHBzPzovL3BhblwucXVhcmtcLmNuL3MvKFswLTlhLXpBLVpdKykoPzpcP3B3ZD0oXHcrKSk/IikKICAgICMg5b6u5L+h5a6i5oi356uv5Yy/5ZCN6YCa6YGT77yacHI9cGMgLyB1Y3BybyDlnYflj6/vvIxVQ0Jyb3dzZXIg5Zyo5aS45YWL5Lya5oqlIDQxMDI3CiAgICBETF9QUiA9ICJwYyIKCiAgICBkZWYgX19pbml0X18oc2VsZiwgY29va2llPSIiKToKICAgICAgICBzZWxmLmNvb2tpZSA9IGNvb2tpZQogICAgICAgIHNlbGYuc2Vzc2lvbiA9IHJlcXVlc3RzLlNlc3Npb24oKQogICAgICAgIHNlbGYuc2Vzc2lvbi5oZWFkZXJzLnVwZGF0ZSh7IlVzZXItQWdlbnQiOiBQQ19VQX0pCiAgICAgICAgc2VsZi5fc3Rva2VuX2NhY2hlID0ge30KCiAgICAjIC0tLS0tLS0tLS0g5YWs5YWxIC0tLS0tLS0tLS0KICAgIGRlZiBfaGVhZGVycyhzZWxmKToKICAgICAgICBoID0geyJSZWZlcmVyIjogImh0dHBzOi8vcGFuLnF1YXJrLmNuIiwgIlVzZXItQWdlbnQiOiBQQ19VQX0KICAgICAgICBpZiBzZWxmLmNvb2tpZToKICAgICAgICAgICAgaFsiQ29va2llIl0gPSBzZWxmLmNvb2tpZQogICAgICAgIHJldHVybiBoCgogICAgZGVmIGNvb2tpZV9oZWFkZXIoc2VsZik6CiAgICAgICAgIiIi5b2T5YmN5Lya6K+d6YeM55qEIGNvb2tpZe+8iENETiDmi4nmtYHlv4XpobvluKbvvInigJTigJTlhbzlrrkgQ29va2llSmFyIOS4jiBkaWN0IOS4pOenjeW9ouaAgSIiIgogICAgICAgIHBhcnRzID0gW10KICAgICAgICBjayA9IGdldGF0dHIoc2VsZi5zZXNzaW9uLCAiY29va2llcyIsIE5vbmUpCiAgICAgICAgdHJ5OgogICAgICAgICAgICBpZiBpc2luc3RhbmNlKGNrLCBkaWN0KToKICAgICAgICAgICAgICAgIHBhcnRzICs9IFsiJXM9JXMiICUgKGssIHYpIGZvciBrLCB2IGluIGNrLml0ZW1zKCldCiAgICAgICAgICAgIGVsc2U6CiAgICAgICAgICAgICAgICBmb3IgYyBpbiBjazoKICAgICAgICAgICAgICAgICAgICBwYXJ0cy5hcHBlbmQoIiVzPSVzIiAlIChjLm5hbWUsIGMudmFsdWUpKQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHBhc3MKICAgICAgICBpZiBzZWxmLmNvb2tpZToKICAgICAgICAgICAgcGFydHMuYXBwZW5kKHNlbGYuY29va2llKQogICAgICAgIHJldHVybiAiOyAiLmpvaW4ocGFydHMpCgogICAgZGVmIF9wb3N0X2pzb24oc2VsZiwgdXJsLCBib2R5LCBoZWFkZXJzPU5vbmUsIHRpbWVvdXQ9MjApOgogICAgICAgIGhkcnMgPSB7IlVzZXItQWdlbnQiOiBQQ19VQSwgIkNvbnRlbnQtVHlwZSI6ICJhcHBsaWNhdGlvbi9qc29uOyBjaGFyc2V0PXV0Zi04In0KICAgICAgICBpZiBoZWFkZXJzOgogICAgICAgICAgICBoZHJzLnVwZGF0ZShoZWFkZXJzKQogICAgICAgIHJlc3AgPSBzZWxmLnNlc3Npb24ucG9zdCh1cmwsIGpzb249Ym9keSwgaGVhZGVycz1oZHJzLCB0aW1lb3V0PXRpbWVvdXQpCiAgICAgICAgcmVzcC5lbmNvZGluZyA9ICJ1dGYtOCIKICAgICAgICByZXR1cm4gcmVzcC50ZXh0CgogICAgIyAtLS0tLS0tLS0tIOWMv+WQje+8muWIhuS6qyB0b2tlbiAvIOWIl+ebruW9lSAtLS0tLS0tLS0tCiAgICBkZWYgc2hhcmVfdG9rZW4oc2VsZiwgcHdkX2lkLCBwYXNzY29kZT0iIik6CiAgICAgICAgdXJsID0gZiJ7c2VsZi5QQ19BUEl9L3NoYXJlL3NoYXJlcGFnZS90b2tlbj9fX3Q9e2ludCh0aW1lLnRpbWUoKSAqIDEwMDApfSIKICAgICAgICBib2R5ID0geyJwd2RfaWQiOiBwd2RfaWQsICJwYXNzY29kZSI6IHBhc3Njb2RlIG9yICIifQogICAgICAgIHRyeToKICAgICAgICAgICAgdGV4dCA9IHNlbGYuX3Bvc3RfanNvbih1cmwsIGJvZHksIHNlbGYuX2hlYWRlcnMoKSkKICAgICAgICAgICAgZGF0YSA9IGpzb24ubG9hZHModGV4dCkKICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICByZXR1cm4ge30sICIiCiAgICAgICAgc3Rva2VuID0gKGRhdGEuZ2V0KCJkYXRhIikgb3Ige30pLmdldCgic3Rva2VuIiwgIiIpCiAgICAgICAgaWYgc3Rva2VuOgogICAgICAgICAgICBzZWxmLl9zdG9rZW5fY2FjaGVbcHdkX2lkXSA9IHN0b2tlbgogICAgICAgIHJldHVybiBkYXRhLCBzdG9rZW4KCiAgICBkZWYgX2dldF9zdG9rZW4oc2VsZiwgcHdkX2lkLCBwYXNzY29kZT0iIik6CiAgICAgICAgaWYgcHdkX2lkIGluIHNlbGYuX3N0b2tlbl9jYWNoZToKICAgICAgICAgICAgcmV0dXJuIHNlbGYuX3N0b2tlbl9jYWNoZVtwd2RfaWRdCiAgICAgICAgXywgc3Rva2VuID0gc2VsZi5zaGFyZV90b2tlbihwd2RfaWQsIHBhc3Njb2RlKQogICAgICAgIHJldHVybiBzdG9rZW4KCiAgICBkZWYgbGlzdF92aWRlb3Moc2VsZiwgc2hhcmVfdXJsLCBwYXNzY29kZT0iIiwgbGltaXQ9MCk6CiAgICAgICAgIiIi5YWN55m75YiX5Ye65YiG5Lqr6YeM55qE6KeG6aKR77yaW3snZmlkJywnZmlsZV9uYW1lJywnc2l6ZScsJ3NoYXJlX2ZpZF90b2tlbicsJ3B3ZF9pZCcsJ3N0b2tlbid9XSIiIgogICAgICAgIG0gPSBzZWxmLlNIQVJFX1JFLnNlYXJjaChzaGFyZV91cmwgb3IgIiIpCiAgICAgICAgaWYgbm90IG06CiAgICAgICAgICAgIHJldHVybiBbXQogICAgICAgIHB3ZF9pZCwgdXJsX3B3ZCA9IG0uZ3JvdXAoMSksIG0uZ3JvdXAoMikKICAgICAgICBwYyA9IHBhc3Njb2RlIG9yIHVybF9wd2Qgb3IgIiIKICAgICAgICB0cnk6CiAgICAgICAgICAgIHN0b2tlbiA9IHNlbGYuX2dldF9zdG9rZW4ocHdkX2lkLCBwYykKICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICByZXR1cm4gW10KICAgICAgICBpZiBub3Qgc3Rva2VuOgogICAgICAgICAgICByZXR1cm4gW10KICAgICAgICBvdXQgPSBbXQogICAgICAgIHNlbGYuX3dhbGsocHdkX2lkLCBzdG9rZW4sICIwIiwgb3V0LCBkZXB0aD0wLCBsaW1pdD1saW1pdCkKICAgICAgICByZXR1cm4gb3V0CgogICAgZGVmIF93YWxrKHNlbGYsIHB3ZF9pZCwgc3Rva2VuLCBwZGlyX2ZpZCwgb3V0LCBkZXB0aCwgbGltaXQ9MCk6CiAgICAgICAgaWYgZGVwdGggPiAxMiBvciAobGltaXQgYW5kIGxlbihvdXQpID49IGxpbWl0KToKICAgICAgICAgICAgcmV0dXJuCiAgICAgICAgcGFnZSA9IDEKICAgICAgICB3aGlsZSBUcnVlOgogICAgICAgICAgICB1cmwgPSAoZiJ7c2VsZi5QQ19BUEl9L3NoYXJlL3NoYXJlcGFnZS9kZXRhaWw/cHI9dWNwcm8mZnI9cGMiCiAgICAgICAgICAgICAgICAgICBmIiZwd2RfaWQ9e3B3ZF9pZH0mc3Rva2VuPXtxdW90ZShzdG9rZW4pfSZwZGlyX2ZpZD17cGRpcl9maWR9IgogICAgICAgICAgICAgICAgICAgZiImZm9yY2U9MCZfcGFnZT17cGFnZX0mX3NpemU9NTAmX3NvcnQ9ZmlsZV90eXBlOmFzYyxmaWxlX25hbWU6YXNjIikKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgciA9IHNlbGYuc2Vzc2lvbi5nZXQodXJsLCBoZWFkZXJzPXNlbGYuX2hlYWRlcnMoKSwgdGltZW91dD0xMCkKICAgICAgICAgICAgICAgIHIuZW5jb2RpbmcgPSAidXRmLTgiCiAgICAgICAgICAgICAgICBkYXRhID0gci5qc29uKCkKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIGJyZWFrCiAgICAgICAgICAgIGl0ZW1zID0gKGRhdGEuZ2V0KCJkYXRhIikgb3Ige30pLmdldCgibGlzdCIpIG9yIFtdCiAgICAgICAgICAgIGlmIG5vdCBpdGVtczoKICAgICAgICAgICAgICAgIGJyZWFrCiAgICAgICAgICAgIGZvciBpdCBpbiBpdGVtczoKICAgICAgICAgICAgICAgIGlmIGl0LmdldCgiZGlyIik6CiAgICAgICAgICAgICAgICAgICAgc2VsZi5fd2Fsayhwd2RfaWQsIHN0b2tlbiwgaXQuZ2V0KCJmaWQiLCAiMCIpLCBvdXQsIGRlcHRoICsgMSwgbGltaXQpCiAgICAgICAgICAgICAgICBlbGlmIGl0LmdldCgiZmlsZSIpIGFuZCAoaXQuZ2V0KCJjYXRlZ29yeSIpIGluICgxLCAyKQogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIG9yIF9pc192aWRlb19uYW1lKGl0LmdldCgiZmlsZV9uYW1lIikpKToKICAgICAgICAgICAgICAgICAgICBvdXQuYXBwZW5kKHsiZmlkIjogaXQuZ2V0KCJmaWQiLCAiIiksCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgImZpbGVfbmFtZSI6IGl0LmdldCgiZmlsZV9uYW1lIiwgIuacquWRveWQjSIpLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICJzaXplIjogaXQuZ2V0KCJzaXplIiwgMCksCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgInNoYXJlX2ZpZF90b2tlbiI6IGl0LmdldCgic2hhcmVfZmlkX3Rva2VuIiwgIiIpLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICJwd2RfaWQiOiBwd2RfaWQsICJzdG9rZW4iOiBzdG9rZW59KQogICAgICAgICAgICAgICAgaWYgbGltaXQgYW5kIGxlbihvdXQpID49IGxpbWl0OgogICAgICAgICAgICAgICAgICAgIHJldHVybgogICAgICAgICAgICBpZiBsZW4oaXRlbXMpIDwgNTA6CiAgICAgICAgICAgICAgICBicmVhawogICAgICAgICAgICBwYWdlICs9IDEKCiAgICAjIC0tLS0tLS0tLS0g5pKt5pS+6ZO+77ya5Yy/5ZCN55u06ZO+77yI5YWN55m777yJIC0tLS0tLS0tLS0KICAgIGRlZiBfd2FybV9zZXNzaW9uKHNlbGYsIHB3ZF9pZCwgc3Rva2VuKToKICAgICAgICAiIiLljL/lkI3kvJror53opoEgX19zZGlkICsgX19wdWdzIOS4pOS4qiBjb29raWUg5omN6K6kIGZpbGUvZG93bmxvYWTvvJsKICAgICAgICDmsqHliJfov4fnm67lvZXml7blhYjliJfkuIDmrKHmiorkvJror53ot5Hng63vvIjlkKbliJkgZG93bmxvYWQg6L+U5Zue56m677yJIiIiCiAgICAgICAgbmFtZXMgPSBzZXQoKQogICAgICAgIGNrID0gZ2V0YXR0cihzZWxmLnNlc3Npb24sICJjb29raWVzIiwgTm9uZSkKICAgICAgICB0cnk6CiAgICAgICAgICAgIGlmIGlzaW5zdGFuY2UoY2ssIGRpY3QpOgogICAgICAgICAgICAgICAgbmFtZXMgPSBzZXQoY2sua2V5cygpKQogICAgICAgICAgICBlbHNlOgogICAgICAgICAgICAgICAgbmFtZXMgPSB7Yy5uYW1lIGZvciBjIGluIGNrfQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHBhc3MKICAgICAgICBpZiAiX19wdWdzIiBpbiBuYW1lczoKICAgICAgICAgICAgcmV0dXJuCiAgICAgICAgdHJ5OgogICAgICAgICAgICBzZWxmLl93YWxrKHB3ZF9pZCwgc3Rva2VuLCAiMCIsIFtdLCBkZXB0aD0wLCBsaW1pdD0xKQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHBhc3MKCiAgICBkZWYgZG93bmxvYWRfaW5mbyhzZWxmLCBwd2RfaWQsIGZpZCwgZmlkX3Rva2VuKToKICAgICAgICAiIiLljL/lkI3otbAgcHI9cGMmZnI9d2VjaGF077yM5pegIENvb2tpZS91dC/ovazlrZjvvJvphY3nva7otKblj7cgQ29va2llIOaXtuS/neeVmeWOn+eZu+W9lemAmumBk+OAgiIiIgogICAgICAgIHRyeToKICAgICAgICAgICAgc3Rva2VuID0gc2VsZi5fZ2V0X3N0b2tlbihwd2RfaWQpIG9yICIiCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgc3Rva2VuID0gIiIKICAgICAgICBhbm9ueW1vdXMgPSBub3Qgc2VsZi5jb29raWUKICAgICAgICBpZiBub3QgYW5vbnltb3VzOgogICAgICAgICAgICBzZWxmLl93YXJtX3Nlc3Npb24ocHdkX2lkLCBzdG9rZW4pCiAgICAgICAgYm9keSA9IHsiZmlkcyI6IFtmaWRdLCAiZmlkc190b2tlbiI6IFtmaWRfdG9rZW5dLCAicHdkX2lkIjogcHdkX2lkLAogICAgICAgICAgICAgICAgInN0b2tlbiI6IHN0b2tlbiwgInNwZWVkdXBfc2Vzc2lvbiI6ICIifQogICAgICAgIGZyID0gIndlY2hhdCIgaWYgYW5vbnltb3VzIGVsc2UgInBjIgogICAgICAgIHVybCA9IGYie3NlbGYuUENfQVBJfS9maWxlL2Rvd25sb2FkP3ByPXtzZWxmLkRMX1BSfSZmcj17ZnJ9IgogICAgICAgIHRyeToKICAgICAgICAgICAgaWYgYW5vbnltb3VzOgogICAgICAgICAgICAgICAgIyDni6znq4vor7fmsYLvvJrkuI3mkLrluKbljL/lkI3liJfnm67lvZXml7YgU2Vzc2lvbiDph4zpgZfnlZnnmoTku7vkvZUgQ29va2llCiAgICAgICAgICAgICAgICBoZHJzID0gc2VsZi5faGVhZGVycygpCiAgICAgICAgICAgICAgICBoZHJzWyJDb250ZW50LVR5cGUiXSA9ICJhcHBsaWNhdGlvbi9qc29uOyBjaGFyc2V0PXV0Zi04IgogICAgICAgICAgICAgICAgcmVzcCA9IHJlcXVlc3RzLnBvc3QodXJsLCBqc29uPWJvZHksIGhlYWRlcnM9aGRycywgdGltZW91dD0yMCkKICAgICAgICAgICAgICAgIHJlc3AuZW5jb2RpbmcgPSAidXRmLTgiCiAgICAgICAgICAgICAgICB0ZXh0ID0gcmVzcC50ZXh0CiAgICAgICAgICAgIGVsc2U6CiAgICAgICAgICAgICAgICB0ZXh0ID0gc2VsZi5fcG9zdF9qc29uKHVybCwgYm9keSwgc2VsZi5faGVhZGVycygpKQogICAgICAgICAgICBkYXRhID0ganNvbi5sb2Fkcyh0ZXh0KQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHJldHVybiB7fQogICAgICAgIGFyciA9IGRhdGEuZ2V0KCJkYXRhIikgb3IgW10KICAgICAgICBpZiBub3QgYXJyOgogICAgICAgICAgICByZXR1cm4ge30KICAgICAgICBpdCA9IGFyclswXQogICAgICAgIHJldHVybiB7InVybCI6IGl0LmdldCgiZG93bmxvYWRfdXJsIiwgIiIpIG9yICIiLAogICAgICAgICAgICAgICAgInNpemUiOiBpbnQoaXQuZ2V0KCJzaXplIikgb3IgMCksCiAgICAgICAgICAgICAgICAibmFtZSI6IGl0LmdldCgiZmlsZV9uYW1lIiwgIiIpfQoKICAgIGRlZiBkb3dubG9hZF91cmxfYW5vbihzZWxmLCBwd2RfaWQsIGZpZCwgZmlkX3Rva2VuKToKICAgICAgICAiIiLljL/lkI3lhY3nmbvmi78gZG93bmxvYWRfdXJs77yIcHI9cGMg57uV5byAIDUwTWlCIOa4uOWuoumZkOWItu+8iSIiIgogICAgICAgIHJldHVybiBzZWxmLmRvd25sb2FkX2luZm8ocHdkX2lkLCBmaWQsIGZpZF90b2tlbikuZ2V0KCJ1cmwiLCAiIikgb3IgIiIKCiAgICBkZWYgcGxheV9hbm9ueW1vdXMoc2VsZiwgcHdkX2lkLCBmaWQsIGZpZF90b2tlbik6CiAgICAgICAgIiIi5Yy/5ZCN55u06ZO+5peg6ZyAIENvb2tpZe+8m+WPquacieaYvuW8j+mFjee9riBxdWFya19jb29raWUg5pe25omN6ZmE5bim6LSm5Y+355m75b2V5oCB44CCIiIiCiAgICAgICAgZGwgPSBzZWxmLmRvd25sb2FkX3VybF9hbm9uKHB3ZF9pZCwgZmlkLCBmaWRfdG9rZW4pCiAgICAgICAgaWYgbm90IGRsOgogICAgICAgICAgICByZXR1cm4geyJwYXJzZSI6IDAsICJ1cmwiOiAiIiwgImhlYWRlciI6IHNlbGYuX2hlYWRlcnMoKX0KICAgICAgICBoID0geyJVc2VyLUFnZW50IjogUENfVUEsICJBY2NlcHQtRW5jb2RpbmciOiAiaWRlbnRpdHkiLCAiUmVmZXJlciI6ICJodHRwczovL3Bhbi5xdWFyay5jbiJ9CiAgICAgICAgaWYgc2VsZi5jb29raWU6CiAgICAgICAgICAgIGNrID0gc2VsZi5jb29raWVfaGVhZGVyKCkKICAgICAgICAgICAgaWYgY2s6CiAgICAgICAgICAgICAgICBoWyJDb29raWUiXSA9IGNrCiAgICAgICAgcmV0dXJuIHsicGFyc2UiOiAwLCAidXJsIjogZGwsICJoZWFkZXIiOiBofQoKICAgIGRlZiBzdHJlYW1fYWxpdmUoc2VsZiwgZGwsIHRpbWVvdXQ9Nik6CiAgICAgICAgIiIi5o6i5rWLIENETiDnm7Tpk77mmK/lkKbnnJ/og73mtYHlh7rlrZfoioLvvIhSYW5nZSAwLTAg5aS05o6i5rWL77yM5LiO5pKt5pS+5ZCM6K+35rGC5aS077yJIiIiCiAgICAgICAgaWYgbm90IGRsOgogICAgICAgICAgICByZXR1cm4gRmFsc2UKICAgICAgICBoID0geyJVc2VyLUFnZW50IjogUENfVUEsICJBY2NlcHQtRW5jb2RpbmciOiAiaWRlbnRpdHkiLAogICAgICAgICAgICAgIlJlZmVyZXIiOiAiaHR0cHM6Ly9wYW4ucXVhcmsuY24iLCAiUmFuZ2UiOiAiYnl0ZXM9MC0wIn0KICAgICAgICBpZiBzZWxmLmNvb2tpZToKICAgICAgICAgICAgY2sgPSBzZWxmLmNvb2tpZV9oZWFkZXIoKQogICAgICAgICAgICBpZiBjazoKICAgICAgICAgICAgICAgIGhbIkNvb2tpZSJdID0gY2sKICAgICAgICB0cnk6CiAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgIGdldHRlciA9IHNlbGYuc2Vzc2lvbiBpZiBzZWxmLmNvb2tpZSBlbHNlIHJlcXVlc3RzCiAgICAgICAgICAgICAgICByID0gZ2V0dGVyLmdldChkbCwgaGVhZGVycz1oLCBzdHJlYW09VHJ1ZSwgdGltZW91dD10aW1lb3V0KQogICAgICAgICAgICBleGNlcHQgVHlwZUVycm9yOgogICAgICAgICAgICAgICAgIyDnjq/looPkuI3mlK/mjIEgc3RyZWFtIOWPguaVsOaXtumAgOWbnuaZrumAmiBHRVTvvIjlj6rnnIvnirbmgIHnoIHvvIkKICAgICAgICAgICAgICAgIHIgPSBnZXR0ZXIuZ2V0KGRsLCBoZWFkZXJzPWgsIHRpbWVvdXQ9dGltZW91dCkKICAgICAgICAgICAgb2sgPSByLnN0YXR1c19jb2RlIGluICgyMDAsIDIwNikKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgci5jbG9zZSgpCiAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICBwYXNzCiAgICAgICAgICAgIHJldHVybiBvawogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHJldHVybiBGYWxzZQoKCiMgLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tCiMg5pys5Zyw5bm25Y+R5rWB5Luj55CG77yI5aS45YWL5ri45a6i55u06ZO+IuWNlei/nuaOpemZkOmAnyLnmoTmraPop6PvvIkKIwojIOKYhSDlrp7mtYvkvp3mja7vvIgyMDI2LTExLTEw77yM5ZCM5py65ZCM572R57uc44CB5ZCM5LiA5rKZ566x5Ye65Y+j77yJ77yaCiMgICAtIOWvueeFp++8mumYv+mHjCBPU1Mg5YWs572R5paH5Lu2IDguME1CL3PjgIHljY7kuLrplZzlg48gOS4wTUIvc+OAgeiFvuiur+mVnOWDjyA5LjRNQi9zCiMgICAtIOWkuOWFi+ebtOmTvuWNlei/nuaOpeaBkuWumiAwLjEwTUIvc++8iOKJiDgwMEticHPvvInvvIzmjaIgVUEgLyDmjaIgaG9zdCAvIOaUuSBzcCAvIOWFjSBSYW5nZSDlhajpg73kuIDmoLcKIyAgIC0g5aS45YWLIDEvNC84LzE2IOW5tuWPkSA9PiAwLjEwIC8gMC4zOCAvIDAuNzYgLyAxLjQ5IE1CL3PvvIjnur/mgKflj6DliqDvvIkKIyAgIOKHkiDnu5PorrrvvJrlpLjlhYvmmK/jgJDljZXov57mjqXjgJHpmZDpgJ/vvIjmuLjlrqLpnZ7kvJrlkZjnrZbnlaXvvInvvIzlpJrov57mjqXljbPlj6/nu5Xov4fvvJsKIyAgICAg6L+Z5ZKMIlVDIOmCo+enjemAn+W6piLnmoTlt67ot53kuI3lnKjnvZHnu5zvvIzogIzlnKggVUMg57uZ55qE5piv6L2s56CB5rWB44CB5aS45YWL5Y+q57uZ5Y6f54mH44CCCiMg4piFIOaetuaehOWvuem9kCBqYXIg55qE5pys5Zyw5pyN5Yqh77yaamFyIOS5n+aciSA/ZG89YWxpJnR5cGU9dmlkZW8mc2l0ZT1xdWFyayYuLi4mdGhyZWFkPSVkJmNodW5rc2l6ZT0lZCZ1cmw9JXMKIyDimIUg5pKt5pS+5Zmo6K6/6ZeuIGh0dHA6Ly8xMjcuMC4wLjE6PHBvcnQ+L3MvPHNpZD7vvIzku6PnkIbnlKggTiDmnaHni6znq4vov57mjqXlubblj5Hmi4nlkIzkuIDmrrXjgIHmjInluo/lloLnu5nmkq3mlL7lmajvvIwKIyAgIOaUr+aMgSBSYW5nZSAvIENvbnRlbnQtUmFuZ2XvvIhFeG9QbGF5ZXIg5Lya5bimIFJhbmdl77yJ44CCCiMg4piFIOWMv+WQjeWkuOWFi+m7mOiupOiHquWKqOWQr+eUqO+8m+S7u+S9leS4gOatpeWksei0pemDveWbnumAgOijuOebtOmTvuOAggojIC0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLQpjbGFzcyBMb2NhbFN0cmVhbVByb3h5OgogICAgX2luc3QgPSBOb25lCgogICAgQGNsYXNzbWV0aG9kCiAgICBkZWYgaW5zdGFuY2UoY2xzKToKICAgICAgICBpZiBjbHMuX2luc3QgaXMgTm9uZToKICAgICAgICAgICAgY2xzLl9pbnN0ID0gY2xzKCkKICAgICAgICByZXR1cm4gY2xzLl9pbnN0CgogICAgZGVmIF9faW5pdF9fKHNlbGYpOgogICAgICAgIHNlbGYuX3NydiA9IE5vbmUKICAgICAgICBzZWxmLl9wb3J0ID0gMAogICAgICAgIHNlbGYuX2l0ZW1zID0ge30KICAgICAgICBzZWxmLl9zZXEgPSAwCiAgICAgICAgc2VsZi5fbG9jayA9IHRocmVhZGluZy5Mb2NrKCkKICAgICAgICBzZWxmLnRocmVhZCA9IDk2ICAgICAgICAjIOaWsOeJiOiwg+W6puWZqOS4pOmDqOWOn+ebmOWkmui9ruWunua1i++8mjk2IOavlDQ45b+r77yMMTI45peg56iz5a6a5aKe55uK77yb5Y+v55SxIGV4dCDopobnm5YKICAgICAgICBzZWxmLmJsb2NrID0gNjU1MzYgICAgICAjIOWwj+Wdl+mZjeS9jumhuuW6j+i+k+WHuueahOmYn+WktOetieW+he+8m+Wkp+Wdl+Wunua1i+mmluW8gOWSjOWNoemhv+WPjeiAjOabtOS4pemHjQogICAgICAgIHNlbGYucmVhZGFoZWFkID0gOCAgICAgICMg6aKE6K+756qX5Y+jID0g57q/56iL5pWwIMOXIDgg5Z2X77ybOTbnur/nqIvml7bnuqY0OE1pQu+8jOWQuOaUtuaMgee7reS+m+a1geazouWKqAogICAgICAgIHNlbGYuaGVkZ2VfYWZ0ZXIgPSAxLjUgICMg5pyA6Z2g5YmN55qE5oWi5Z2X6LaF6L+HIDEuNSDnp5Lku43mnKrlrozmiJDvvIzlsLHnlLHnqbrpl7Lov57mjqXooaXmi4nlkIzkuIDlnZcKICAgICAgICBzZWxmLm1heF9yZXNjdWUgPSA0ICAgICAjIOacgOWkmiA0IOS4quihpeaLieivt+axguWQjOaXtui/m+ihjO+8m+WFiOWIsOWFiOeUqO+8jOmBv+WFjeaFoui/nuaOpeaLluS9j+aVtOadoea1gQogICAgICAgIHNlbGYuY2FjaGUgPSA2NCAqIDEwMjQgKiAxMDI0ICAjIOi3qCBSYW5nZSDor7fmsYLkv53nlZnmnKrmtojotLnpooTor7vlnZfvvJvlt7Llhpnnu5nmkq3mlL7lmajnmoTlnZfnq4vljbPph4rmlL4KCiAgICAjIC0tLS0tLS0tLS0g5pyN5Yqh56uvIC0tLS0tLS0tLS0KICAgIGRlZiBfZW5zdXJlX3NlcnZlcihzZWxmKToKICAgICAgICBpZiBzZWxmLl9zcnYgaXMgbm90IE5vbmU6CiAgICAgICAgICAgIHJldHVybiBUcnVlCiAgICAgICAgdHJ5OgogICAgICAgICAgICBpbXBvcnQgaHR0cC5zZXJ2ZXIgYXMgX2hzCiAgICAgICAgICAgIGltcG9ydCBzb2NrZXRzZXJ2ZXIgYXMgX3NzCiAgICAgICAgICAgIG91dGVyID0gc2VsZgoKICAgICAgICAgICAgY2xhc3MgX0hhbmRsZXIoX2hzLkJhc2VIVFRQUmVxdWVzdEhhbmRsZXIpOgogICAgICAgICAgICAgICAgcHJvdG9jb2xfdmVyc2lvbiA9ICJIVFRQLzEuMSIKCiAgICAgICAgICAgICAgICBkZWYgbG9nX21lc3NhZ2Uoc2VsZiwgKmEpOgogICAgICAgICAgICAgICAgICAgIHBhc3MKCiAgICAgICAgICAgICAgICBkZWYgZG9fSEVBRChzZWxmKToKICAgICAgICAgICAgICAgICAgICBzZWxmLmRvX0dFVCgpCgogICAgICAgICAgICAgICAgZGVmIGRvX0dFVChzZWxmKToKICAgICAgICAgICAgICAgICAgICBvdXRlci5faGFuZGxlKHNlbGYpCgogICAgICAgICAgICBjbGFzcyBfU2VydmVyKF9zcy5UaHJlYWRpbmdNaXhJbiwgX2hzLkhUVFBTZXJ2ZXIpOgogICAgICAgICAgICAgICAgZGFlbW9uX3RocmVhZHMgPSBUcnVlCiAgICAgICAgICAgICAgICBhbGxvd19yZXVzZV9hZGRyZXNzID0gVHJ1ZQoKICAgICAgICAgICAgc2VsZi5fc3J2ID0gX1NlcnZlcigoIjEyNy4wLjAuMSIsIDApLCBfSGFuZGxlcikKICAgICAgICAgICAgc2VsZi5fcG9ydCA9IHNlbGYuX3Nydi5zZXJ2ZXJfYWRkcmVzc1sxXQogICAgICAgICAgICB0aHJlYWRpbmcuVGhyZWFkKHRhcmdldD1zZWxmLl9zcnYuc2VydmVfZm9yZXZlciwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICBrd2FyZ3M9eyJwb2xsX2ludGVydmFsIjogMC4zfSwgZGFlbW9uPVRydWUpLnN0YXJ0KCkKICAgICAgICAgICAgcmV0dXJuIFRydWUKICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICBzZWxmLl9zcnYgPSBOb25lCiAgICAgICAgICAgIHJldHVybiBGYWxzZQoKICAgIGRlZiBiYXNlX3VybChzZWxmKToKICAgICAgICByZXR1cm4gImh0dHA6Ly8xMjcuMC4wLjE6JWQiICUgc2VsZi5fcG9ydAoKICAgIGRlZiByZWdpc3RlcihzZWxmLCB1cmwsIGhlYWRlcnM9Tm9uZSwgc2l6ZT0wLCByZWZyZXNoPU5vbmUpOgogICAgICAgICIiInJlZnJlc2jvvJrlj6/pgInlm57osIMgKCkgLT4gKG5ld191cmwsIG5ld19oZWFkZXJzKe+8m+WkuOWFi+WMv+WQjeS8muivnSBjb29raWUg5Lya6L+H5pyf77yIQ0ROIDQxMu+8ie+8jAogICAgICAgIOaLieWdl+Wksei0peaXtumdoOWug+aNouS4gOadoeaWsOebtOmTvue7reWRvSIiIgogICAgICAgIGlmIG5vdCB1cmwgb3Igbm90IHNlbGYuX2Vuc3VyZV9zZXJ2ZXIoKToKICAgICAgICAgICAgcmV0dXJuICIiCiAgICAgICAgd2l0aCBzZWxmLl9sb2NrOgogICAgICAgICAgICBzZWxmLl9zZXEgKz0gMQogICAgICAgICAgICBzaWQgPSAiJTA4eCIgJSAoKHNlbGYuX3NlcSAqIDI2NTQ0MzU3NjEpICYgMHhGRkZGRkZGRikKICAgICAgICAgICAgc2VsZi5faXRlbXNbc2lkXSA9IHsidXJsIjogdXJsLCAiaGVhZGVycyI6IGRpY3QoaGVhZGVycyBvciB7fSksCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgInNpemUiOiBpbnQoc2l6ZSBvciAwKSwgInJlZnJlc2giOiByZWZyZXNofQogICAgICAgICAgICBpZiBsZW4oc2VsZi5faXRlbXMpID4gOTY6ICAgICAgIyDlj6rkv53nlZnmnIDov5HnmoTvvIzpmLLplb/ml7bpl7Tov5DooYzlhoXlrZjmtqgKICAgICAgICAgICAgICAgIGZvciBrIGluIGxpc3Qoc2VsZi5faXRlbXMua2V5cygpKVs6NDhdOgogICAgICAgICAgICAgICAgICAgIHNlbGYuX2l0ZW1zLnBvcChrLCBOb25lKQogICAgICAgIHJldHVybiBzaWQKCiAgICBkZWYgX3RvdGFsX3NpemUoc2VsZiwgaXQpOgogICAgICAgICIiIuS4iua4uOaAu+mVv++8muS7jiBSYW5nZTogYnl0ZXM9MC0wIOeahCBDb250ZW50LVJhbmdlIOmHjOWPliIiIgogICAgICAgIGlmIGl0LmdldCgic2l6ZSIpOgogICAgICAgICAgICByZXR1cm4gaXRbInNpemUiXQogICAgICAgIHRyeToKICAgICAgICAgICAgaCA9IGRpY3QoaXRbImhlYWRlcnMiXSkKICAgICAgICAgICAgaFsiUmFuZ2UiXSA9ICJieXRlcz0wLTAiCiAgICAgICAgICAgIHIgPSByZXF1ZXN0cy5nZXQoaXRbInVybCJdLCBoZWFkZXJzPWgsIHN0cmVhbT1UcnVlLCB0aW1lb3V0PSg4LCAxMikpCiAgICAgICAgICAgIG0gPSByZS5zZWFyY2gociIvKFxkKylccyokIiwgci5oZWFkZXJzLmdldCgiQ29udGVudC1SYW5nZSIpIG9yICIiKQogICAgICAgICAgICBpZiBtOgogICAgICAgICAgICAgICAgaXRbInNpemUiXSA9IGludChtLmdyb3VwKDEpKQogICAgICAgICAgICBjdCA9IHIuaGVhZGVycy5nZXQoIkNvbnRlbnQtVHlwZSIpCiAgICAgICAgICAgIGlmIGN0OgogICAgICAgICAgICAgICAgaXRbImN0eXBlIl0gPSBjdAogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICByLmNsb3NlKCkKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIHBhc3MKICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICBwYXNzCiAgICAgICAgcmV0dXJuIGl0LmdldCgic2l6ZSIpIG9yIDAKCiAgICBAc3RhdGljbWV0aG9kCiAgICBkZWYgX3BhcnNlX3JhbmdlKGhkciwgdG90YWwpOgogICAgICAgIHN0YXJ0LCBlbmQgPSAwLCAodG90YWwgLSAxIGlmIHRvdGFsIGVsc2UgMCkKICAgICAgICBpZiBoZHI6CiAgICAgICAgICAgIG0gPSByZS5zZWFyY2gociJieXRlcz0oXGQqKS0oXGQqKSIsIGhkcikKICAgICAgICAgICAgaWYgbToKICAgICAgICAgICAgICAgIHMsIGUgPSBtLmdyb3VwKDEpLCBtLmdyb3VwKDIpCiAgICAgICAgICAgICAgICBpZiBzID09ICIiIGFuZCBlOgogICAgICAgICAgICAgICAgICAgIG4gPSBpbnQoZSkKICAgICAgICAgICAgICAgICAgICBzdGFydCA9IG1heCgwLCB0b3RhbCAtIG4pCiAgICAgICAgICAgICAgICAgICAgZW5kID0gdG90YWwgLSAxCiAgICAgICAgICAgICAgICBlbHNlOgogICAgICAgICAgICAgICAgICAgIHN0YXJ0ID0gaW50KHMgb3IgMCkKICAgICAgICAgICAgICAgICAgICBlbmQgPSBpbnQoZSkgaWYgZSBlbHNlICh0b3RhbCAtIDEgaWYgdG90YWwgZWxzZSBzdGFydCkKICAgICAgICBpZiB0b3RhbCBhbmQgZW5kID49IHRvdGFsOgogICAgICAgICAgICBlbmQgPSB0b3RhbCAtIDEKICAgICAgICBpZiBlbmQgPCBzdGFydDoKICAgICAgICAgICAgZW5kID0gc3RhcnQKICAgICAgICByZXR1cm4gc3RhcnQsIGVuZAoKICAgICMgLS0tLS0tLS0tLSDkuIrmuLjmi4nmtYEgLS0tLS0tLS0tLQogICAgZGVmIF9tYXliZV9yZWZyZXNoKHNlbGYsIGl0KToKICAgICAgICAiIiLnm7Tpk74vY29va2llIOWkseaViOaXtuiwg+eUqCByZWZyZXNoIOWbnuiwg+aNouaWsOeahOOAguW5tuWPkeaLieWdl+e6v+eoi+WFseeUqOS4gOaKiumUge+8mgogICAgICAgIOS4gOS4que6v+eoi+WIt+aWsOacn+mXtOWFtuS9mee6v+eoi+etieWug+WIt+WujOebtOaOpeeUqOaWsOmTvu+8jOmBv+WFjSA5NiDkuKrnur/nqIvlkIzml7blm57mupDliLfmlrAiIiIKICAgICAgICBpZiBub3QgaXQuZ2V0KCJyZWZyZXNoIik6CiAgICAgICAgICAgIHJldHVybiBGYWxzZQogICAgICAgIGxvY2sgPSBpdC5zZXRkZWZhdWx0KCJfcmxvY2siLCB0aHJlYWRpbmcuTG9jaygpKQogICAgICAgIHdpdGggbG9jazoKICAgICAgICAgICAgaWYgdGltZS50aW1lKCkgLSBpdC5nZXQoIl9yZWZyZXNoZWRfYXQiLCAwKSA8IDE1OiAgICMg5Yia5Yi35paw6L+H77yI5oiW5Yir55qE57q/56iL5Yia6K+V6L+H77yJCiAgICAgICAgICAgICAgICByZXR1cm4gYm9vbChpdC5nZXQoInVybCIpKQogICAgICAgICAgICBpdFsiX3JlZnJlc2hlZF9hdCJdID0gdGltZS50aW1lKCkKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgdXJsLCBoZWFkZXJzID0gaXRbInJlZnJlc2giXSgpIG9yICgiIiwge30pCiAgICAgICAgICAgICAgICBpZiB1cmw6CiAgICAgICAgICAgICAgICAgICAgaXRbInVybCJdID0gdXJsCiAgICAgICAgICAgICAgICAgICAgaXRbImhlYWRlcnMiXSA9IGRpY3QoaGVhZGVycyBvciB7fSkKICAgICAgICAgICAgICAgICAgICByZXR1cm4gVHJ1ZQogICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgcGFzcwogICAgICAgICAgICByZXR1cm4gRmFsc2UKCiAgICBkZWYgX2ZldGNoX2Jsb2NrKHNlbGYsIHNlc3MsIGl0LCBzdGFydCwgZW5kKToKICAgICAgICAiIiLnsr7noa7mi4nlj5bkuIDkuKogUmFuZ2Ug5Z2X77yb55+t6K+76YeN5ouJ77yM6ZSZ5L2N5ZON5bqU5ZKM6ZSZ6K+v6aG157ud5LiN5YaZ5YWl6KeG6aKR44CCCiAgICAgICAgNDAxLzQwMy80MTAvNDEyIOaJjeWIt+aWsOebtOmTvu+8mzQyOS81MDMg5YGa5pyJ55WM6YCA6YG/77yM6YG/5YWN5Yeg5Y2B5p2h6L+e5o6l5ZCM5pe25Yi35paw6YeN6K+V44CCIiIiCiAgICAgICAgc2ggPSBpbnQoaXQuZ2V0KCJzaGlmdCIpIG9yIDApICAgICAgIyBQTkcg5Lyq6KOF5aS077ya5LiK5ri45Y+W5rWB5pW05L2T5Y+z56e7IHNoIOWtl+iKggogICAgICAgIHdhbnQgPSBlbmQgLSBzdGFydCArIDEKICAgICAgICBleHBlY3RlZCA9IHN0YXJ0ICsgc2gKICAgICAgICBmb3IgYXR0ZW1wdCBpbiByYW5nZSgzKToKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgaCA9IGRpY3QoaXRbImhlYWRlcnMiXSkKICAgICAgICAgICAgICAgIGhbIlJhbmdlIl0gPSAiYnl0ZXM9JWQtJWQiICUgKGV4cGVjdGVkLCBlbmQgKyBzaCkKICAgICAgICAgICAgICAgIHIgPSBzZXNzLmdldChpdFsidXJsIl0sIGhlYWRlcnM9aCwgc3RyZWFtPVRydWUsIHRpbWVvdXQ9KDEwLCAzMCkpCiAgICAgICAgICAgICAgICBzdGF0dXMgPSByLnN0YXR1c19jb2RlCiAgICAgICAgICAgICAgICBpZiBzdGF0dXMgaW4gKDQyOSwgNTAzKToKICAgICAgICAgICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICAgICAgICAgIHJldHJ5X2FmdGVyID0gaW50KHIuaGVhZGVycy5nZXQoIlJldHJ5LUFmdGVyIikgb3IgMCkKICAgICAgICAgICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgICAgICAgICByZXRyeV9hZnRlciA9IDAKICAgICAgICAgICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICAgICAgICAgIHIuY2xvc2UoKQogICAgICAgICAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICAgICAgICAgIHBhc3MKICAgICAgICAgICAgICAgICAgICBpZiBhdHRlbXB0IDwgMjoKICAgICAgICAgICAgICAgICAgICAgICAgdGltZS5zbGVlcChtaW4oNS4wLCBtYXgoMC41ICogKGF0dGVtcHQgKyAxKSwgcmV0cnlfYWZ0ZXIpKSkKICAgICAgICAgICAgICAgICAgICAgICAgY29udGludWUKICAgICAgICAgICAgICAgICAgICByZXR1cm4gYiIiCiAgICAgICAgICAgICAgICBpZiBzdGF0dXMgIT0gMjA2OgogICAgICAgICAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgICAgICAgICAgci5jbG9zZSgpCiAgICAgICAgICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgICAgICAgICAgcGFzcwogICAgICAgICAgICAgICAgICAgIGlmIHN0YXR1cyBpbiAoNDAxLCA0MDMsIDQxMCwgNDEyKSBhbmQgc2VsZi5fbWF5YmVfcmVmcmVzaChpdCk6CiAgICAgICAgICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgICAgICAgICAgICAgcmV0dXJuIGIiIgogICAgICAgICAgICAgICAgIyDlv4Xpobvnoa7orqTmnI3liqHnq6/noa7lrp7ku47or7fmsYLlgY/np7vlvIDlp4vov5Tlm57vvJsyMDAg5YWo5paH5Lu25oiW6ZSZ6K+vIENvbnRlbnQtUmFuZ2UKICAgICAgICAgICAgICAgICMg6Iul55u05o6l5YaZ5Ye677yM5Lya6YCg5oiQIE1LVi9NUDQg5a2X6IqC6ZSZ5L2N77yM6KGo6Z2i6IO96LW35pKt5L2G5ZCO57ut5b+F54S25o2f5Z2P44CCCiAgICAgICAgICAgICAgICBjciA9IHIuaGVhZGVycy5nZXQoIkNvbnRlbnQtUmFuZ2UiKSBvciAiIgogICAgICAgICAgICAgICAgbWF0Y2ggPSByZS5tYXRjaChyImJ5dGVzXHMrKFxkKyktKFxkKykvKFxkK3xcKikiLCBjciwgcmUuSSkKICAgICAgICAgICAgICAgIGlmIG5vdCBtYXRjaCBvciBpbnQobWF0Y2guZ3JvdXAoMSkpICE9IGV4cGVjdGVkOgogICAgICAgICAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgICAgICAgICAgci5jbG9zZSgpCiAgICAgICAgICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgICAgICAgICAgcGFzcwogICAgICAgICAgICAgICAgICAgIHJldHVybiBiIiIKICAgICAgICAgICAgICAgIGJ1ZiwgZ290ID0gW10sIDAKICAgICAgICAgICAgICAgIGZvciBjIGluIHIuaXRlcl9jb250ZW50KDY1NTM2KToKICAgICAgICAgICAgICAgICAgICBpZiBub3QgYzoKICAgICAgICAgICAgICAgICAgICAgICAgY29udGludWUKICAgICAgICAgICAgICAgICAgICBidWYuYXBwZW5kKGMpCiAgICAgICAgICAgICAgICAgICAgZ290ICs9IGxlbihjKQogICAgICAgICAgICAgICAgICAgIGlmIGdvdCA+PSB3YW50OgogICAgICAgICAgICAgICAgICAgICAgICBicmVhawogICAgICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgICAgIHIuY2xvc2UoKQogICAgICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgICAgICBwYXNzCiAgICAgICAgICAgICAgICBpZiBnb3QgPj0gd2FudDoKICAgICAgICAgICAgICAgICAgICByZXR1cm4gYiIiLmpvaW4oYnVmKVs6d2FudF0KICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIHBhc3MKICAgICAgICByZXR1cm4gYiIiCgogICAgZGVmIF9zbmlmZihzZWxmLCBpdCk6CiAgICAgICAgIiIi5ouJ5paH5Lu25aS0IDUxMiDlrZfoioLll4XmjqLjgJDnnJ/lrp7jgJHmoLzlvI/vvIznu5PmnpznvJPlrZjov5sgaXRlbeOAggogICAgICAgIOKYhSDliIbkuqvmlofku7bmianlsZXlkI3lrozlhajkuI3lj6/kv6HvvIjlrp7mtYvkuIDkuKogMjkg6ZuG5YiG5Lqr6YeM5ZCM5pe25a2Y5Zyo77yaCiAgICAgICAgICAubWt24oaSTVA044CBLm1wNC8ubXAz4oaSTUtW77yM5Lul5Y+KIFBORyDkvKroo4XlpLQrTVA0IOWSjCBQTkcg5Lyq6KOF5aS0K01LViDkuKTnp43pmLLlkozosJDmlofku7bvvInvvJsKICAgICAgICAgIOS8quijheWktOS4jeWJpeaOie+8jOaSreaUvuWZqOaMiemUmeS9jeWtl+iKguino+Wwgeijhe+8jDUxIOWIhumSn+eahOinhumikeWPquaYvuekuiAxNSDnp5LjgIIKICAgICAgICDkuqflh7ogaXRbInNoaWZ0Il3vvIjkuIrmuLjlj5bmtYHlj7Pnp7vlrZfoioLmlbDvvInlkowgaXRbImN0eXBlIl3vvIjnnJ/lrp4gQ29udGVudC1UeXBl77yJIiIiCiAgICAgICAgaWYgIl9zbmlmZmVkIiBpbiBpdDoKICAgICAgICAgICAgcmV0dXJuCiAgICAgICAgaXRbIl9zbmlmZmVkIl0gPSBUcnVlCiAgICAgICAgaGVhZCA9IGIiIgogICAgICAgIHRyeToKICAgICAgICAgICAgaGVhZCA9IHNlbGYuX2ZldGNoX3JhbmdlKGl0LCAwLCA1MTEpIG9yIGIiIgogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHBhc3MKICAgICAgICBpdFsic2hpZnQiXSwgaXRbImN0eXBlIl0gPSBzZWxmLl9zbmlmZl9oZWFkKGhlYWQsIGl0LmdldCgidXJsIikgb3IgIiIpCgogICAgQHN0YXRpY21ldGhvZAogICAgZGVmIF9zbmlmZl9oZWFkKGhlYWQsIHVybCk6CiAgICAgICAgIiIi5Zyo5paH5Lu25aS05YmNIDQ4IOWtl+iKguWGheWumuS9jeecn+WunuWuueWZqOetvuWQje+8iOS8quijheWktOS8mumhtuaOiSBvZmZzZXQgMO+8ie+8jAogICAgICAgIOi/lOWbniAoc2hpZnQsIGN0eXBlKe+8mnNoaWZ0ID0g5Lyq6KOF5aS06ZW/5bqm77yb6Z2g5YmN5Ye6546w55qE562+5ZCN5LyY5YWIIiIiCiAgICAgICAgc2hpZnQsIGN0eXBlID0gMCwgIiIKICAgICAgICBpZiBoZWFkOgogICAgICAgICAgICBpID0gaGVhZC5maW5kKGIiXHgxYVx4NDVceGRmXHhhMyIsIDAsIDQ4KSAgICAgICAgICAjIEVCTUwg4oaSIE1LVgogICAgICAgICAgICBqID0gaGVhZC5maW5kKGIiZnR5cCIsIDAsIDQ4KSAgICAgICAgICAgICAgICAgICAgICMgTVA0IGJveCDnsbvlnovvvIjliY0gNCDlrZfoioLmmK8gYm94IHNpemXvvIkKICAgICAgICAgICAgaWYgaiA+PSA0IGFuZCBub3QgKDggPD0gaW50LmZyb21fYnl0ZXMoaGVhZFtqIC0gNDpqXSwgImJpZyIpIDw9IDY0KToKICAgICAgICAgICAgICAgIGogPSAtMSAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAjIOS8qiBmdHlw77yIYm94IHNpemUg5LiN5ZCI55CG77yJCiAgICAgICAgICAgIGlmIGkgPj0gMCBhbmQgKGogPCA0IG9yIGkgPD0gaiAtIDQpOgogICAgICAgICAgICAgICAgc2hpZnQsIGN0eXBlID0gaSwgInZpZGVvL3gtbWF0cm9za2EiCiAgICAgICAgICAgIGVsaWYgaiA+PSA0OgogICAgICAgICAgICAgICAgc2hpZnQgPSBqIC0gNAogICAgICAgICAgICAgICAgY3R5cGUgPSAidmlkZW8vcXVpY2t0aW1lIiBpZiBoZWFkW2ogKyA0OmogKyA2XSA9PSBiInF0IiBlbHNlICJ2aWRlby9tcDQiCiAgICAgICAgICAgIGVsaWYgaGVhZFs6M10gPT0gYiJGTFYiOgogICAgICAgICAgICAgICAgY3R5cGUgPSAidmlkZW8veC1mbHYiCiAgICAgICAgICAgIGVsaWYgbGVuKGhlYWQpID49IDM3NyBhbmQgaGVhZFswXSA9PSAweDQ3IGFuZCBoZWFkWzE4OF0gPT0gMHg0NyBhbmQgaGVhZFszNzZdID09IDB4NDc6CiAgICAgICAgICAgICAgICBjdHlwZSA9ICJ2aWRlby9tcDJ0IgogICAgICAgICAgICBlbGlmIGhlYWRbOjNdID09IGIiSUQzIiBvciBoZWFkWzoyXSBpbiAoYiJceGZmXHhmYiIsIGIiXHhmZlx4ZjMiLCBiIlx4ZmZceGYyIik6CiAgICAgICAgICAgICAgICBjdHlwZSA9ICJhdWRpby9tcGVnIgogICAgICAgIGlmIG5vdCBjdHlwZToKICAgICAgICAgICAgY3R5cGUgPSBMb2NhbFN0cmVhbVByb3h5Ll9leHRfbWltZSh1cmwpCiAgICAgICAgcmV0dXJuIHNoaWZ0LCBjdHlwZQoKICAgIEBzdGF0aWNtZXRob2QKICAgIGRlZiBfZXh0X21pbWUodXJsKToKICAgICAgICAiIiLmianlsZXlkI3lhZzlupXvvIjku4XlnKggbWFnaWMg5ZeF5LiN5Ye65p2l5pe255So77yJIiIiCiAgICAgICAgZXh0ID0gb3MucGF0aC5zcGxpdGV4dCgodXJsIG9yICIiKS5zcGxpdCgiPyIpWzBdLmxvd2VyKCkpWzFdCiAgICAgICAgcmV0dXJuIHsiLm1wNCI6ICJ2aWRlby9tcDQiLCAiLm1rdiI6ICJ2aWRlby94LW1hdHJvc2thIiwgIi5mbHYiOiAidmlkZW8veC1mbHYiLAogICAgICAgICAgICAgICAgIi50cyI6ICJ2aWRlby9tcDJ0IiwgIi5tM3U4IjogImFwcGxpY2F0aW9uL3ZuZC5hcHBsZS5tcGVndXJsIiwKICAgICAgICAgICAgICAgICIuYXZpIjogInZpZGVvL3gtbXN2aWRlbyIsICIubW92IjogInZpZGVvL3F1aWNrdGltZSJ9LmdldChleHQsICJ2aWRlby9tcDQiKQoKICAgIGRlZiBfZmV0Y2hfcmFuZ2Uoc2VsZiwgaXQsIHN0YXJ0LCBlbmQpOgogICAgICAgICIiIuWNlei/nuaOpeaLieS4gOaute+8iOaOoua1i+eUqO+8iSIiIgogICAgICAgIHNlc3MgPSByZXF1ZXN0cy5TZXNzaW9uKCkKICAgICAgICB0cnk6CiAgICAgICAgICAgIHNlc3MudHJ1c3RfZW52ID0gRmFsc2UKICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICBwYXNzCiAgICAgICAgdHJ5OgogICAgICAgICAgICByZXR1cm4gc2VsZi5fZmV0Y2hfYmxvY2soc2VzcywgaXQsIHN0YXJ0LCBlbmQpCiAgICAgICAgZmluYWxseToKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgc2Vzcy5jbG9zZSgpCiAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICBwYXNzCgogICAgQHN0YXRpY21ldGhvZAogICAgZGVmIF9jYWNoZV9nZXQoaXQsIGlkeCk6CiAgICAgICAgIiIi6K+75Y+W5LiA5Liq5YWo5bGA5a+56b2Q5Z2X77yb57yT5a2Y55Sx5ZCM5LiA5YiG5Lqr5paH5Lu255qE5omA5pyJIFJhbmdlIOivt+axguWFseS6q+OAgiIiIgogICAgICAgIGxvY2sgPSBpdC5zZXRkZWZhdWx0KCJfY2FjaGVfbG9jayIsIHRocmVhZGluZy5Mb2NrKCkpCiAgICAgICAgY2FjaGUgPSBpdC5zZXRkZWZhdWx0KCJfY2FjaGUiLCB7fSkKICAgICAgICB3aXRoIGxvY2s6CiAgICAgICAgICAgIGRhdGEgPSBjYWNoZS5nZXQoaWR4KQogICAgICAgICAgICBpZiBkYXRhIGlzIG5vdCBOb25lOgogICAgICAgICAgICAgICAgY2FjaGUucG9wKGlkeCwgTm9uZSkKICAgICAgICAgICAgICAgIGNhY2hlW2lkeF0gPSBkYXRhICAgICAgICMg5pyA6L+R5L2/55So77yMTFJVIOmYn+WwvgogICAgICAgICAgICByZXR1cm4gZGF0YQoKICAgIGRlZiBfY2FjaGVfcHV0KHNlbGYsIGl0LCBpZHgsIGRhdGEpOgogICAgICAgICIiIuS/neWtmOacqua2iOi0uemihOivu+Wdl++8m+WNs+S9v+aSreaUvuWZqOW3suaWreW8gOS5n+S/neeVmee7meS4i+S4gOasoSBSYW5nZSDor7fmsYLjgIIiIiIKICAgICAgICBpZiBub3QgZGF0YSBvciBpZHggPCBpbnQoaXQuZ2V0KCJfcGxheWVkX3VwdG8iKSBvciAwKToKICAgICAgICAgICAgcmV0dXJuICAgICAgICAgICAgICMg6L+f5Yiw55qE5pen6K+35rGC5ZON5bqU5LiN5b6X5oqK5bey5pKt5pS+5Z2X6YeN5paw5aGe5Zue57yT5a2YCiAgICAgICAgbG9jayA9IGl0LnNldGRlZmF1bHQoIl9jYWNoZV9sb2NrIiwgdGhyZWFkaW5nLkxvY2soKSkKICAgICAgICBjYWNoZSA9IGl0LnNldGRlZmF1bHQoIl9jYWNoZSIsIHt9KQogICAgICAgIGxpbWl0ID0gaW50KGdldGF0dHIoc2VsZiwgImNhY2hlIiwgNjQgKiAxMDI0ICogMTAyNCkgb3IgMCkKICAgICAgICBpZiBsaW1pdCA8IGxlbihkYXRhKToKICAgICAgICAgICAgcmV0dXJuCiAgICAgICAgd2l0aCBsb2NrOgogICAgICAgICAgICBpZiBpZHggaW4gY2FjaGU6CiAgICAgICAgICAgICAgICByZXR1cm4KICAgICAgICAgICAgY2FjaGVbaWR4XSA9IGRhdGEKICAgICAgICAgICAgaXRbIl9jYWNoZV9ieXRlcyJdID0gaW50KGl0LmdldCgiX2NhY2hlX2J5dGVzIikgb3IgMCkgKyBsZW4oZGF0YSkKICAgICAgICAgICAgd2hpbGUgaXRbIl9jYWNoZV9ieXRlcyJdID4gbGltaXQgYW5kIGxlbihjYWNoZSkgPiAxOgogICAgICAgICAgICAgICAgb2xkZXN0ID0gbmV4dChpdGVyKGNhY2hlKSkgICMgZGljdCDkv53mjIHmj5LlhaXpobrluo/vvIzmt5jmsbDmnIDkuYXmnKrkvb/nlKjnmoTlnZcKICAgICAgICAgICAgICAgIG9sZCA9IGNhY2hlLnBvcChvbGRlc3QpCiAgICAgICAgICAgICAgICBpdFsiX2NhY2hlX2J5dGVzIl0gLT0gbGVuKG9sZCkKCiAgICBAc3RhdGljbWV0aG9kCiAgICBkZWYgX2NhY2hlX2Ryb3AoaXQsIGlkeCk6CiAgICAgICAgIiIi5Y+q5pyJ5a6M5pW05YaZ57uZ5pKt5pS+5Zmo5ZCO5omN5Yig6Zmk77yb5pat5byA5pe25pyq5raI6LS55pWw5o2u5LuN5Y+v5aSN55So44CCIiIiCiAgICAgICAgbG9jayA9IGl0LnNldGRlZmF1bHQoIl9jYWNoZV9sb2NrIiwgdGhyZWFkaW5nLkxvY2soKSkKICAgICAgICBjYWNoZSA9IGl0LnNldGRlZmF1bHQoIl9jYWNoZSIsIHt9KQogICAgICAgIHdpdGggbG9jazoKICAgICAgICAgICAgZGF0YSA9IGNhY2hlLnBvcChpZHgsIE5vbmUpCiAgICAgICAgICAgIGlmIGRhdGEgaXMgbm90IE5vbmU6CiAgICAgICAgICAgICAgICBpdFsiX2NhY2hlX2J5dGVzIl0gPSBtYXgoMCwgaW50KGl0LmdldCgiX2NhY2hlX2J5dGVzIikgb3IgMCkgLSBsZW4oZGF0YSkpCiAgICAgICAgICAgICAgICBpdFsiX3BsYXllZF91cHRvIl0gPSBtYXgoaW50KGl0LmdldCgiX3BsYXllZF91cHRvIikgb3IgMCksIGlkeCArIDEpCgogICAgZGVmIF9wdW1wKHNlbGYsIGl0LCB3ZmlsZSwgc3RhcnQsIGVuZCk6CiAgICAgICAgIiIi5YWx5Lqr6Zif5YiX5Yqo5oCB5Y+W5Z2XICsg5pyJ5bqP6L6T5Ye6ICsg5oWi5Z2X6KGl5ouJICsg6LeoIFJhbmdlIOivt+axgumihOivu+WkjeeUqOOAggoKICAgICAgICDmiYDmnInku7vliqHmjInmlofku7bnu53lr7nkvY3nva7lr7npvZDliLAgNjRLaUIg5YWo5bGA5Z2X44CCRXhvIOaSreS4gOauteWwseaWreW8gOaXtu+8jOacqua2iOi0ueeahAogICAgICAgIOmihOivu+Wdl+e7p+e7reeVmeWcqOivpeaWh+S7tueahCBMUlUg57yT5a2Y6YeM77yb5LiL5LiA5qyh5LuO5Lu75oSP5YGP56e757ut5pKt5Y+v55u05o6l5ZG95Lit77yM5LiN5YaN6YeN5paw5LiL6L2944CCCiAgICAgICAgIiIiCiAgICAgICAgVyA9IG1heCgxLCBtaW4oaW50KHNlbGYudGhyZWFkIG9yIDk2KSwgMTI4KSkKICAgICAgICBCID0gbWF4KDMyNzY4LCBpbnQoc2VsZi5ibG9jayBvciA2NTUzNikpCiAgICAgICAgcHJlZmV0Y2ggPSBXICogbWF4KDEsIG1pbig4LCBpbnQoZ2V0YXR0cihzZWxmLCAicmVhZGFoZWFkIiwgOCkgb3IgOCkpKQogICAgICAgIGhlZGdlX2FmdGVyID0gbWF4KDAuOCwgZmxvYXQoZ2V0YXR0cihzZWxmLCAiaGVkZ2VfYWZ0ZXIiLCAxLjUpIG9yIDEuNSkpCiAgICAgICAgbWF4X3Jlc2N1ZSA9IG1heCgxLCBtaW4oOCwgaW50KGdldGF0dHIoc2VsZiwgIm1heF9yZXNjdWUiLCA0KSBvciA0KSkpCiAgICAgICAgbG9naWNhbF90b3RhbCA9IG1heCgwLCBzZWxmLl90b3RhbF9zaXplKGl0KSAtIGludChpdC5nZXQoInNoaWZ0Iikgb3IgMCkpCiAgICAgICAgZmlyc3RfYmxvY2sgPSBzdGFydCAvLyBCCiAgICAgICAgbGFzdF9ibG9jayA9IGVuZCAvLyBCCiAgICAgICAgbmJsb2NrcyA9IGxhc3RfYmxvY2sgLSBmaXJzdF9ibG9jayArIDEKICAgICAgICBpZiBuYmxvY2tzIDw9IDAgb3IgbG9naWNhbF90b3RhbCA8PSAwOgogICAgICAgICAgICByZXR1cm4KICAgICAgICBjb25kID0gdGhyZWFkaW5nLkNvbmRpdGlvbigpCiAgICAgICAgZG9uZSA9IHt9ICAgICAgICAgICAgICAgICAgICMg5b2T5YmN6K+35rGC55qE5bGA6YOo5Z2X5Y+3IC0+IOaIkOWKny/lpLHotKUKICAgICAgICBhY3RpdmUgPSB7fSAgICAgICAgICAgICAgICAgIyDlsYDpg6jlnZflj7cgLT4gcnVubmluZyAvIHN0YXJ0ZWQgLyByZXRyaWVkCiAgICAgICAgc3RhdGUgPSB7Im5leHQiOiAwLCAiY2xhaW0iOiAwLCAic3RvcCI6IEZhbHNlLCAiY2xpZW50X2dvbmUiOiBGYWxzZSwKICAgICAgICAgICAgICAgICAicmVzY3VlcyI6IDAsICJjb25kIjogY29uZH0KICAgICAgICAjIOaWsCBSYW5nZSDor7fmsYLliLDmnaXml7blgZzmraLml6fkvY3nva7nmoTlkI7lj7DpooTor7vvvJvlt7Lnu4/lrozmiJDnmoTlnZfku43nlZnlnKjlhbHkuqvnvJPlrZjjgIIKICAgICAgICBwdW1wX2xvY2sgPSBpdC5zZXRkZWZhdWx0KCJfY2FjaGVfbG9jayIsIHRocmVhZGluZy5Mb2NrKCkpCiAgICAgICAgd2l0aCBwdW1wX2xvY2s6CiAgICAgICAgICAgIHByZXZpb3VzID0gaXQuZ2V0KCJfcHVtcF9zdGF0ZSIpCiAgICAgICAgICAgIGl0WyJfcHVtcF9zdGF0ZSJdID0gc3RhdGUKICAgICAgICAgICAgcGxheWVkX3VwdG8gPSBpbnQoaXQuZ2V0KCJfcGxheWVkX3VwdG8iKSBvciAwKQogICAgICAgICAgICAjIE1LVi9NUDQg6Kej5bCB6KOF5Lya6Ieq5Yqo6K+75paH5Lu25bC+57Si5byV5YaN5Zue5Yiw5YmN6Z2i77yM5bm26Z2e55So5oi35ouW5Yqo44CCCiAgICAgICAgICAgICMg5Zue6YCA6K+75Y+W5b+F6aG76YeN572u5pen6auY5rC05L2N77yM5ZCm5YiZ5b2T5YmN5paw5Z2X5Lya6KKrIF9jYWNoZV9wdXQg5b2T5oiQ5pen5Z2X5ouS5pS26ICM5pat5rWB44CCCiAgICAgICAgICAgIGl0WyJfcGxheWVkX3VwdG8iXSA9IGZpcnN0X2Jsb2NrIGlmIGZpcnN0X2Jsb2NrIDwgcGxheWVkX3VwdG8gZWxzZSBwbGF5ZWRfdXB0bwogICAgICAgICAgICBjYWNoZSA9IGl0LnNldGRlZmF1bHQoIl9jYWNoZSIsIHt9KQogICAgICAgICAgICBmb3Igb2xkX2lkeCBpbiBbayBmb3IgayBpbiBjYWNoZSBpZiBrIDwgaXRbIl9wbGF5ZWRfdXB0byJdXToKICAgICAgICAgICAgICAgIG9sZCA9IGNhY2hlLnBvcChvbGRfaWR4KQogICAgICAgICAgICAgICAgaXRbIl9jYWNoZV9ieXRlcyJdID0gbWF4KDAsIGludChpdC5nZXQoIl9jYWNoZV9ieXRlcyIpIG9yIDApIC0gbGVuKG9sZCkpCiAgICAgICAgaWYgcHJldmlvdXMgaXMgbm90IE5vbmU6CiAgICAgICAgICAgIHdpdGggcHJldmlvdXNbImNvbmQiXToKICAgICAgICAgICAgICAgIHByZXZpb3VzWyJzdG9wIl0gPSBUcnVlCiAgICAgICAgICAgICAgICBwcmV2aW91c1siY29uZCJdLm5vdGlmeV9hbGwoKQoKICAgICAgICBkZWYgY2xhaW1fdGFzaygpOgogICAgICAgICAgICAiIiLlv4XpobvlnKggY29uZCDlhoXosIPnlKjvvJvov5Tlm54gKOWxgOmDqOWdl+WPtywg5piv5ZCm6KGl5ouJKe+8jOaXoOS7u+WKoei/lOWbniBOb25l44CCIiIiCiAgICAgICAgICAgIG5vdyA9IHRpbWUubW9ub3RvbmljKCkKICAgICAgICAgICAgd2hpbGUgc3RhdGVbImNsYWltIl0gPCBuYmxvY2tzIGFuZCBzdGF0ZVsiY2xhaW0iXSA8IHN0YXRlWyJuZXh0Il0gKyBwcmVmZXRjaDoKICAgICAgICAgICAgICAgIGlkeCA9IHN0YXRlWyJjbGFpbSJdCiAgICAgICAgICAgICAgICBzdGF0ZVsiY2xhaW0iXSArPSAxCiAgICAgICAgICAgICAgICBpZiBzZWxmLl9jYWNoZV9nZXQoaXQsIGZpcnN0X2Jsb2NrICsgaWR4KSBpcyBub3QgTm9uZToKICAgICAgICAgICAgICAgICAgICBkb25lW2lkeF0gPSBUcnVlCiAgICAgICAgICAgICAgICAgICAgY29udGludWUKICAgICAgICAgICAgICAgIGFjdGl2ZVtpZHhdID0geyJydW5uaW5nIjogMSwgInN0YXJ0ZWQiOiBub3csICJyZXRyaWVkIjogRmFsc2V9CiAgICAgICAgICAgICAgICByZXR1cm4gaWR4LCBGYWxzZQogICAgICAgICAgICBpZiBzdGF0ZVsicmVzY3VlcyJdIDwgbWF4X3Jlc2N1ZToKICAgICAgICAgICAgICAgIGNhbmRpZGF0ZXMgPSBbaWR4IGZvciBpZHgsIG1ldGEgaW4gYWN0aXZlLml0ZW1zKCkKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgaWYgaWR4ID49IHN0YXRlWyJuZXh0Il0gYW5kIGlkeCBub3QgaW4gZG9uZQogICAgICAgICAgICAgICAgICAgICAgICAgICAgICBhbmQgbm90IG1ldGFbInJldHJpZWQiXQogICAgICAgICAgICAgICAgICAgICAgICAgICAgICBhbmQgbm93IC0gbWV0YVsic3RhcnRlZCJdID49IGhlZGdlX2FmdGVyXQogICAgICAgICAgICAgICAgaWYgY2FuZGlkYXRlczoKICAgICAgICAgICAgICAgICAgICBpZHggPSBtaW4oY2FuZGlkYXRlcykKICAgICAgICAgICAgICAgICAgICBtZXRhID0gYWN0aXZlW2lkeF0KICAgICAgICAgICAgICAgICAgICBtZXRhWyJyZXRyaWVkIl0gPSBUcnVlCiAgICAgICAgICAgICAgICAgICAgbWV0YVsicnVubmluZyJdICs9IDEKICAgICAgICAgICAgICAgICAgICBzdGF0ZVsicmVzY3VlcyJdICs9IDEKICAgICAgICAgICAgICAgICAgICByZXR1cm4gaWR4LCBUcnVlCiAgICAgICAgICAgIHJldHVybiBOb25lCgogICAgICAgIGRlZiB3b3JrZXIoKToKICAgICAgICAgICAgc2VzcyA9IE5vbmUKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgc2VzcyA9IHJlcXVlc3RzLlNlc3Npb24oKQogICAgICAgICAgICAgICAgc2Vzcy50cnVzdF9lbnYgPSBGYWxzZQogICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgc2VzcyA9IE5vbmUKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgd2hpbGUgVHJ1ZToKICAgICAgICAgICAgICAgICAgICB0YXNrID0gTm9uZQogICAgICAgICAgICAgICAgICAgIHdpdGggY29uZDoKICAgICAgICAgICAgICAgICAgICAgICAgd2hpbGUgbm90IHN0YXRlWyJzdG9wIl06CiAgICAgICAgICAgICAgICAgICAgICAgICAgICB0YXNrID0gY2xhaW1fdGFzaygpCiAgICAgICAgICAgICAgICAgICAgICAgICAgICBpZiB0YXNrIGlzIG5vdCBOb25lOgogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIGJyZWFrCiAgICAgICAgICAgICAgICAgICAgICAgICAgICBpZiBub3QgYWN0aXZlIGFuZCAoc3RhdGVbImNsYWltIl0gPj0gbmJsb2NrcyBvcgogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIChzdGF0ZVsiY2xpZW50X2dvbmUiXSBhbmQKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgc3RhdGVbImNsYWltIl0gPj0gc3RhdGVbIm5leHQiXSArIHByZWZldGNoKSk6CiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgcmV0dXJuCiAgICAgICAgICAgICAgICAgICAgICAgICAgICBjb25kLndhaXQoMC4yKQogICAgICAgICAgICAgICAgICAgICAgICBpZiBzdGF0ZVsic3RvcCJdIG9yIHRhc2sgaXMgTm9uZToKICAgICAgICAgICAgICAgICAgICAgICAgICAgIHJldHVybgogICAgICAgICAgICAgICAgICAgIGlkeCwgcmVzY3VlZCA9IHRhc2sKICAgICAgICAgICAgICAgICAgICBnbG9iYWxfaWR4ID0gZmlyc3RfYmxvY2sgKyBpZHgKICAgICAgICAgICAgICAgICAgICBzID0gZ2xvYmFsX2lkeCAqIEIKICAgICAgICAgICAgICAgICAgICBlID0gbWluKGxvZ2ljYWxfdG90YWwgLSAxLCBzICsgQiAtIDEpCiAgICAgICAgICAgICAgICAgICAgZGF0YSA9IHNlbGYuX2ZldGNoX2Jsb2NrKHNlc3MsIGl0LCBzLCBlKSBpZiBzZXNzIGlzIG5vdCBOb25lIGVsc2UgYiIiCiAgICAgICAgICAgICAgICAgICAgaWYgZGF0YToKICAgICAgICAgICAgICAgICAgICAgICAgc2VsZi5fY2FjaGVfcHV0KGl0LCBnbG9iYWxfaWR4LCBkYXRhKQogICAgICAgICAgICAgICAgICAgIHdpdGggY29uZDoKICAgICAgICAgICAgICAgICAgICAgICAgaWYgcmVzY3VlZDoKICAgICAgICAgICAgICAgICAgICAgICAgICAgIHN0YXRlWyJyZXNjdWVzIl0gPSBtYXgoMCwgc3RhdGVbInJlc2N1ZXMiXSAtIDEpCiAgICAgICAgICAgICAgICAgICAgICAgIG1ldGEgPSBhY3RpdmUuZ2V0KGlkeCkKICAgICAgICAgICAgICAgICAgICAgICAgaWYgbWV0YSBpcyBub3QgTm9uZToKICAgICAgICAgICAgICAgICAgICAgICAgICAgIG1ldGFbInJ1bm5pbmciXSA9IG1heCgwLCBtZXRhWyJydW5uaW5nIl0gLSAxKQogICAgICAgICAgICAgICAgICAgICAgICBpZiBpZHggbm90IGluIGRvbmU6CiAgICAgICAgICAgICAgICAgICAgICAgICAgICBpZiBkYXRhOgogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIGRvbmVbaWR4XSA9IFRydWUgICAgICAgICMg5Y6f6K+35rGC5LiO6KGl5ouJ6LCB5YWI5Yiw5bCx55So6LCBCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgYWN0aXZlLnBvcChpZHgsIE5vbmUpCiAgICAgICAgICAgICAgICAgICAgICAgICAgICBlbGlmIG1ldGEgaXMgbm90IE5vbmUgYW5kIG1ldGFbInJ1bm5pbmciXSA8PSAwOgogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIGRvbmVbaWR4XSA9IEZhbHNlCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgYWN0aXZlLnBvcChpZHgsIE5vbmUpCiAgICAgICAgICAgICAgICAgICAgICAgIGNvbmQubm90aWZ5X2FsbCgpCiAgICAgICAgICAgIGZpbmFsbHk6CiAgICAgICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICAgICAgaWYgc2VzcyBpcyBub3QgTm9uZToKICAgICAgICAgICAgICAgICAgICAgICAgc2Vzcy5jbG9zZSgpCiAgICAgICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgICAgIHBhc3MKCiAgICAgICAgZm9yIF8gaW4gcmFuZ2UobWluKFcsIG5ibG9ja3MpKToKICAgICAgICAgICAgdGhyZWFkaW5nLlRocmVhZCh0YXJnZXQ9d29ya2VyLCBkYWVtb249VHJ1ZSkuc3RhcnQoKQogICAgICAgIHRyeToKICAgICAgICAgICAgd2hpbGUgVHJ1ZToKICAgICAgICAgICAgICAgIGRhdGEgPSBOb25lCiAgICAgICAgICAgICAgICB3aXRoIGNvbmQ6CiAgICAgICAgICAgICAgICAgICAgd2hpbGUgc3RhdGVbIm5leHQiXSA8IG5ibG9ja3MgYW5kIG5vdCBzdGF0ZVsic3RvcCJdOgogICAgICAgICAgICAgICAgICAgICAgICBkYXRhID0gc2VsZi5fY2FjaGVfZ2V0KGl0LCBmaXJzdF9ibG9jayArIHN0YXRlWyJuZXh0Il0pCiAgICAgICAgICAgICAgICAgICAgICAgIGlmIGRhdGEgaXMgbm90IE5vbmUgb3Igc3RhdGVbIm5leHQiXSBpbiBkb25lOgogICAgICAgICAgICAgICAgICAgICAgICAgICAgYnJlYWsKICAgICAgICAgICAgICAgICAgICAgICAgY29uZC53YWl0KDAuMykKICAgICAgICAgICAgICAgICAgICBpZiBzdGF0ZVsic3RvcCJdIG9yIHN0YXRlWyJuZXh0Il0gPj0gbmJsb2NrczoKICAgICAgICAgICAgICAgICAgICAgICAgYnJlYWsKICAgICAgICAgICAgICAgICAgICBpZHggPSBzdGF0ZVsibmV4dCJdCiAgICAgICAgICAgICAgICAgICAgaWYgZGF0YSBpcyBOb25lOgogICAgICAgICAgICAgICAgICAgICAgICBicmVhayAgICAgICAgICAgICAgICMg5omA5pyJ5bCd6K+V5aSx6LSl77yM5LiN6IO95YaZ5YWl6ZSZ5L2N5pWw5o2uCiAgICAgICAgICAgICAgICAgICAgc3RhdGVbIm5leHQiXSA9IGlkeCArIDEKICAgICAgICAgICAgICAgICAgICBjb25kLm5vdGlmeV9hbGwoKQogICAgICAgICAgICAgICAgZ2xvYmFsX2lkeCA9IGZpcnN0X2Jsb2NrICsgaWR4CiAgICAgICAgICAgICAgICBibG9ja19zdGFydCA9IGdsb2JhbF9pZHggKiBCCiAgICAgICAgICAgICAgICBvdXRfc3RhcnQgPSBtYXgoc3RhcnQsIGJsb2NrX3N0YXJ0KQogICAgICAgICAgICAgICAgb3V0X2VuZCA9IG1pbihlbmQsIGJsb2NrX3N0YXJ0ICsgbGVuKGRhdGEpIC0gMSkKICAgICAgICAgICAgICAgIGlmIG91dF9lbmQgPCBvdXRfc3RhcnQ6CiAgICAgICAgICAgICAgICAgICAgYnJlYWsKICAgICAgICAgICAgICAgIHdmaWxlLndyaXRlKGRhdGFbb3V0X3N0YXJ0IC0gYmxvY2tfc3RhcnQ6b3V0X2VuZCAtIGJsb2NrX3N0YXJ0ICsgMV0pCiAgICAgICAgICAgICAgICB3ZmlsZS5mbHVzaCgpCiAgICAgICAgICAgICAgICBzZWxmLl9jYWNoZV9kcm9wKGl0LCBnbG9iYWxfaWR4KQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHBhc3MKICAgICAgICBmaW5hbGx5OgogICAgICAgICAgICB3aXRoIGNvbmQ6CiAgICAgICAgICAgICAgICBpZiBzdGF0ZVsibmV4dCJdID49IG5ibG9ja3M6CiAgICAgICAgICAgICAgICAgICAgc3RhdGVbInN0b3AiXSA9IFRydWUKICAgICAgICAgICAgICAgIGVsc2U6CiAgICAgICAgICAgICAgICAgICAgIyDmkq3mlL7lmajmlq3lvIDkuI3nrYnkuo7ku7vliqHkvZzlup/vvJrlnKjljp/lnLDnu6fnu63ooaXpvZDlvZPliY3mnInnlYzpooTor7vnqpflj6PvvIwKICAgICAgICAgICAgICAgICAgICAjIOS+m+S4i+S4gOasoSBSYW5nZSDnm7TmjqXlkb3kuK3vvJvmlrDor7fmsYIv5ouW5Yqo5Lya55Sx5LiK6Z2i55qEIHByZXZpb3VzLnN0b3Ag5Y+W5raI44CCCiAgICAgICAgICAgICAgICAgICAgc3RhdGVbImNsaWVudF9nb25lIl0gPSBUcnVlCiAgICAgICAgICAgICAgICBjb25kLm5vdGlmeV9hbGwoKQoKICAgICMgLS0tLS0tLS0tLSDor7fmsYLlpITnkIYgLS0tLS0tLS0tLQogICAgZGVmIF9oYW5kbGUoc2VsZiwgaGFuZGxlcik6CiAgICAgICAgdHJ5OgogICAgICAgICAgICBwYXRoID0gaGFuZGxlci5wYXRoLnNwbGl0KCI/IilbMF0uc3RyaXAoIi8iKQogICAgICAgICAgICBwYXJ0cyA9IHBhdGguc3BsaXQoIi8iKQogICAgICAgICAgICBpZiBsZW4ocGFydHMpICE9IDIgb3IgcGFydHNbMF0gbm90IGluICgicyIsICJwcm9iZSIpOgogICAgICAgICAgICAgICAgaGFuZGxlci5zZW5kX3Jlc3BvbnNlKDQwNCkKICAgICAgICAgICAgICAgIGhhbmRsZXIuc2VuZF9oZWFkZXIoIkNvbnRlbnQtTGVuZ3RoIiwgIjAiKQogICAgICAgICAgICAgICAgaGFuZGxlci5lbmRfaGVhZGVycygpCiAgICAgICAgICAgICAgICByZXR1cm4KICAgICAgICAgICAgbW9kZSwgc2lkID0gcGFydHMKICAgICAgICAgICAgd2l0aCBzZWxmLl9sb2NrOgogICAgICAgICAgICAgICAgaXQgPSBzZWxmLl9pdGVtcy5nZXQoc2lkKQogICAgICAgICAgICBpZiBub3QgaXQ6CiAgICAgICAgICAgICAgICBoYW5kbGVyLnNlbmRfcmVzcG9uc2UoNDA0KQogICAgICAgICAgICAgICAgaGFuZGxlci5zZW5kX2hlYWRlcigiQ29udGVudC1MZW5ndGgiLCAiMCIpCiAgICAgICAgICAgICAgICBoYW5kbGVyLmVuZF9oZWFkZXJzKCkKICAgICAgICAgICAgICAgIHJldHVybgogICAgICAgICAgICBpZiBtb2RlID09ICJwcm9iZSI6ICAgICAgIyDov57pgJrmgKfoh6rmo4DvvIjlj6rmi4kgMjU2Qu+8jOmqjOivgeS4iua4uCvku6PnkIbpg73pgJrvvJvlpKfkuobnmb3nrYnotbfmkq3vvIkKICAgICAgICAgICAgICAgIGJvZHkgPSBzZWxmLl9mZXRjaF9yYW5nZShpdCwgMCwgMjU1KQogICAgICAgICAgICAgICAgaGFuZGxlci5zZW5kX3Jlc3BvbnNlKDIwMCBpZiBib2R5IGVsc2UgNTAyKQogICAgICAgICAgICAgICAgaGFuZGxlci5zZW5kX2hlYWRlcigiQ29udGVudC1UeXBlIiwgImFwcGxpY2F0aW9uL29jdGV0LXN0cmVhbSIpCiAgICAgICAgICAgICAgICBoYW5kbGVyLnNlbmRfaGVhZGVyKCJDb250ZW50LUxlbmd0aCIsIHN0cihsZW4oYm9keSkpKQogICAgICAgICAgICAgICAgaGFuZGxlci5lbmRfaGVhZGVycygpCiAgICAgICAgICAgICAgICBpZiBib2R5OgogICAgICAgICAgICAgICAgICAgIGhhbmRsZXIud2ZpbGUud3JpdGUoYm9keSkKICAgICAgICAgICAgICAgIHJldHVybgogICAgICAgICAgICBzZWxmLl9zbmlmZihpdCkgICAgICAjIOecn+WunuagvOW8jyArIFBORyDkvKroo4XlpLTlgY/np7vvvIjmianlsZXlkI3kuI3lj6/kv6HvvIkKICAgICAgICAgICAgdG90YWwgPSBzZWxmLl90b3RhbF9zaXplKGl0KSAtIGludChpdC5nZXQoInNoaWZ0Iikgb3IgMCkKICAgICAgICAgICAgaWYgdG90YWwgPD0gMDoKICAgICAgICAgICAgICAgIGhhbmRsZXIuc2VuZF9yZXNwb25zZSg1MDIpCiAgICAgICAgICAgICAgICBoYW5kbGVyLnNlbmRfaGVhZGVyKCJDb250ZW50LUxlbmd0aCIsICIwIikKICAgICAgICAgICAgICAgIGhhbmRsZXIuZW5kX2hlYWRlcnMoKQogICAgICAgICAgICAgICAgcmV0dXJuCiAgICAgICAgICAgIHN0YXJ0LCBlbmQgPSBzZWxmLl9wYXJzZV9yYW5nZShoYW5kbGVyLmhlYWRlcnMuZ2V0KCJSYW5nZSIpLCB0b3RhbCkKICAgICAgICAgICAgbGVuZ3RoID0gZW5kIC0gc3RhcnQgKyAxCiAgICAgICAgICAgIGhhc19yYW5nZSA9IGJvb2woaGFuZGxlci5oZWFkZXJzLmdldCgiUmFuZ2UiKSkKICAgICAgICAgICAgaGFuZGxlci5zZW5kX3Jlc3BvbnNlKDIwNiBpZiBoYXNfcmFuZ2UgZWxzZSAyMDApCiAgICAgICAgICAgIGhhbmRsZXIuc2VuZF9oZWFkZXIoIkNvbnRlbnQtVHlwZSIsIGl0LmdldCgiY3R5cGUiKSBvciBzZWxmLl9leHRfbWltZShpdC5nZXQoInVybCIpIG9yICIiKSkKICAgICAgICAgICAgaGFuZGxlci5zZW5kX2hlYWRlcigiQWNjZXB0LVJhbmdlcyIsICJieXRlcyIpCiAgICAgICAgICAgIGhhbmRsZXIuc2VuZF9oZWFkZXIoIkNvbnRlbnQtTGVuZ3RoIiwgc3RyKGxlbmd0aCkpCiAgICAgICAgICAgIGlmIGhhc19yYW5nZToKICAgICAgICAgICAgICAgIGhhbmRsZXIuc2VuZF9oZWFkZXIoIkNvbnRlbnQtUmFuZ2UiLCAiYnl0ZXMgJWQtJWQvJWQiICUgKHN0YXJ0LCBlbmQsIHRvdGFsKSkKICAgICAgICAgICAgaGFuZGxlci5lbmRfaGVhZGVycygpCiAgICAgICAgICAgIHNlbGYuX3B1bXAoaXQsIGhhbmRsZXIud2ZpbGUsIHN0YXJ0LCBlbmQpCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgaGFuZGxlci5zZW5kX3Jlc3BvbnNlKDUwMCkKICAgICAgICAgICAgICAgIGhhbmRsZXIuc2VuZF9oZWFkZXIoIkNvbnRlbnQtTGVuZ3RoIiwgIjAiKQogICAgICAgICAgICAgICAgaGFuZGxlci5lbmRfaGVhZGVycygpCiAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICBwYXNzCgoKIyA9PT09PT09PT09PT09PT09PT09PT0g5paw5aKe77ya5YWN55m755u06ZO+5LiJ5byV5pOO77yI5bCP6aOe5py6IC8g6JOd5aWP5LqRIC8g56e75Yqo5LqR55uY77yJID09PT09PT09PT09PT09PT09PT09PQojIOivtOaYju+8muacrOauteS4uuOAkOaWsOWinuS7o+eggeOAke+8jOS4jeS/ruaUueS7u+S9leWOn+aciemAu+i+keOAggojICAgRmVpamlwYW5Ecml2ZSAg5bCP6aOe5py6572R55uYIGZlaWppcGFuLmNvbSAgIOKAlOKAlCDlhY3nmbvvvIwzMDIg55u06ZO+77yI5LiN6ZmQ6YCf77yJCiMgICBMYW56b3VEcml2ZSAgICDok53lpY/kupEgbGFuem91Ki5jb20gICAgICAgICDigJTigJQg5YWN55m777yM55u06ZO+CiMgICBZaWRvbmdEcml2ZSAgICDnp7vliqjkupHnm5ggMTM5L3l1bi4xMzkuY29tICAg4oCU4oCUIOWFjeeZu++8jOebtOmTvuaYryBITFMgbTN1OAojIOS4ieiAheWdh+S4uue6r+agh+WHhuW6k+WunueOsO+8jOWvhumSpS/nrpfms5Xop4HlkITnsbvnmoQgZG9jc3RyaW5n44CCCgojPDxTRUNUSU9OOkFFUz4+CiMgLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLSDnuq8gUHl0aG9uIEFFUwpfU0JPWCA9IFsKICAgIDB4NjMsMHg3YywweDc3LDB4N2IsMHhmMiwweDZiLDB4NmYsMHhjNSwweDMwLDB4MDEsMHg2NywweDJiLDB4ZmUsMHhkNywweGFiLDB4NzYsCiAgICAweGNhLDB4ODIsMHhjOSwweDdkLDB4ZmEsMHg1OSwweDQ3LDB4ZjAsMHhhZCwweGQ0LDB4YTIsMHhhZiwweDljLDB4YTQsMHg3MiwweGMwLAogICAgMHhiNywweGZkLDB4OTMsMHgyNiwweDM2LDB4M2YsMHhmNywweGNjLDB4MzQsMHhhNSwweGU1LDB4ZjEsMHg3MSwweGQ4LDB4MzEsMHgxNSwKICAgIDB4MDQsMHhjNywweDIzLDB4YzMsMHgxOCwweDk2LDB4MDUsMHg5YSwweDA3LDB4MTIsMHg4MCwweGUyLDB4ZWIsMHgyNywweGIyLDB4NzUsCiAgICAweDA5LDB4ODMsMHgyYywweDFhLDB4MWIsMHg2ZSwweDVhLDB4YTAsMHg1MiwweDNiLDB4ZDYsMHhiMywweDI5LDB4ZTMsMHgyZiwweDg0LAogICAgMHg1MywweGQxLDB4MDAsMHhlZCwweDIwLDB4ZmMsMHhiMSwweDViLDB4NmEsMHhjYiwweGJlLDB4MzksMHg0YSwweDRjLDB4NTgsMHhjZiwKICAgIDB4ZDAsMHhlZiwweGFhLDB4ZmIsMHg0MywweDRkLDB4MzMsMHg4NSwweDQ1LDB4ZjksMHgwMiwweDdmLDB4NTAsMHgzYywweDlmLDB4YTgsCiAgICAweDUxLDB4YTMsMHg0MCwweDhmLDB4OTIsMHg5ZCwweDM4LDB4ZjUsMHhiYywweGI2LDB4ZGEsMHgyMSwweDEwLDB4ZmYsMHhmMywweGQyLAogICAgMHhjZCwweDBjLDB4MTMsMHhlYywweDVmLDB4OTcsMHg0NCwweDE3LDB4YzQsMHhhNywweDdlLDB4M2QsMHg2NCwweDVkLDB4MTksMHg3MywKICAgIDB4NjAsMHg4MSwweDRmLDB4ZGMsMHgyMiwweDJhLDB4OTAsMHg4OCwweDQ2LDB4ZWUsMHhiOCwweDE0LDB4ZGUsMHg1ZSwweDBiLDB4ZGIsCiAgICAweGUwLDB4MzIsMHgzYSwweDBhLDB4NDksMHgwNiwweDI0LDB4NWMsMHhjMiwweGQzLDB4YWMsMHg2MiwweDkxLDB4OTUsMHhlNCwweDc5LAogICAgMHhlNywweGM4LDB4MzcsMHg2ZCwweDhkLDB4ZDUsMHg0ZSwweGE5LDB4NmMsMHg1NiwweGY0LDB4ZWEsMHg2NSwweDdhLDB4YWUsMHgwOCwKICAgIDB4YmEsMHg3OCwweDI1LDB4MmUsMHgxYywweGE2LDB4YjQsMHhjNiwweGU4LDB4ZGQsMHg3NCwweDFmLDB4NGIsMHhiZCwweDhiLDB4OGEsCiAgICAweDcwLDB4M2UsMHhiNSwweDY2LDB4NDgsMHgwMywweGY2LDB4MGUsMHg2MSwweDM1LDB4NTcsMHhiOSwweDg2LDB4YzEsMHgxZCwweDllLAogICAgMHhlMSwweGY4LDB4OTgsMHgxMSwweDY5LDB4ZDksMHg4ZSwweDk0LDB4OWIsMHgxZSwweDg3LDB4ZTksMHhjZSwweDU1LDB4MjgsMHhkZiwKICAgIDB4OGMsMHhhMSwweDg5LDB4MGQsMHhiZiwweGU2LDB4NDIsMHg2OCwweDQxLDB4OTksMHgyZCwweDBmLDB4YjAsMHg1NCwweGJiLDB4MTYsCl0KX0lOVl9TQk9YID0gWzBdICogMjU2CmZvciBfaSwgX3YgaW4gZW51bWVyYXRlKF9TQk9YKToKICAgIF9JTlZfU0JPWFtfdl0gPSBfaQpfUkNPTiA9IFsweDAxLDB4MDIsMHgwNCwweDA4LDB4MTAsMHgyMCwweDQwLDB4ODAsMHgxYiwweDM2LDB4NmMsMHhkOCwweGFiLDB4NGRdCgoKZGVmIF94dGltZShhKToKICAgIGEgPDw9IDEKICAgIGlmIGEgJiAweDEwMDoKICAgICAgICBhID0gKGEgXiAweDExYikgJiAweEZGCiAgICByZXR1cm4gYQoKCmRlZiBfbXVsKGEsIGIpOgogICAgciA9IDAKICAgIHdoaWxlIGI6CiAgICAgICAgaWYgYiAmIDE6CiAgICAgICAgICAgIHIgXj0gYQogICAgICAgIGEgPSBfeHRpbWUoYSkKICAgICAgICBiID4+PSAxCiAgICByZXR1cm4gcgoKCmRlZiBfZXhwYW5kX2tleShrZXkpOgogICAgbmsgPSBsZW4oa2V5KSAvLyA0CiAgICBuciA9IG5rICsgNgogICAgdyA9IFtsaXN0KGtleVs0ICogaTo0ICogaSArIDRdKSBmb3IgaSBpbiByYW5nZShuayldCiAgICBmb3IgaSBpbiByYW5nZShuaywgNCAqIChuciArIDEpKToKICAgICAgICB0ID0gbGlzdCh3W2kgLSAxXSkKICAgICAgICBpZiBpICUgbmsgPT0gMDoKICAgICAgICAgICAgdCA9IHRbMTpdICsgdFs6MV0KICAgICAgICAgICAgdCA9IFtfU0JPWFt4XSBmb3IgeCBpbiB0XQogICAgICAgICAgICB0WzBdIF49IF9SQ09OW2kgLy8gbmsgLSAxXQogICAgICAgIGVsaWYgbmsgPiA2IGFuZCBpICUgbmsgPT0gNDoKICAgICAgICAgICAgdCA9IFtfU0JPWFt4XSBmb3IgeCBpbiB0XQogICAgICAgIHcuYXBwZW5kKFt3W2kgLSBua11bal0gXiB0W2pdIGZvciBqIGluIHJhbmdlKDQpXSkKICAgIHJldHVybiB3LCBucgoKCmRlZiBfZW5jcnlwdF9ibG9jayhibG9jaywgdywgbnIpOgogICAgIyDnirbmgIHliJfkuLvluo86IHNbcl1bY10gPSBibG9ja1s0KmMgKyByXQogICAgcyA9IFtsaXN0KGJsb2NrW2k6OjRdKSBmb3IgaSBpbiByYW5nZSg0KV0KICAgICMg5Yid5aeLIEFkZFJvdW5kS2V5CiAgICBmb3IgYyBpbiByYW5nZSg0KToKICAgICAgICBmb3IgciBpbiByYW5nZSg0KToKICAgICAgICAgICAgc1tyXVtjXSBePSB3W2NdW3JdCiAgICBmb3Igcm5kIGluIHJhbmdlKDEsIG5yICsgMSk6CiAgICAgICAgZm9yIHIgaW4gcmFuZ2UoNCk6CiAgICAgICAgICAgIGZvciBjIGluIHJhbmdlKDQpOgogICAgICAgICAgICAgICAgc1tyXVtjXSA9IF9TQk9YW3Nbcl1bY11dCiAgICAgICAgZm9yIHIgaW4gcmFuZ2UoMSwgNCk6CiAgICAgICAgICAgIHNbcl0gPSBzW3JdW3I6XSArIHNbcl1bOnJdICAgICAgICAjIOato+WQkSBTaGlmdFJvd3M6IOW3puaXiyByCiAgICAgICAgaWYgcm5kICE9IG5yOgogICAgICAgICAgICBmb3IgYyBpbiByYW5nZSg0KToKICAgICAgICAgICAgICAgIGEgPSBbc1tyXVtjXSBmb3IgciBpbiByYW5nZSg0KV0KICAgICAgICAgICAgICAgIHNbMF1bY10gPSBfbXVsKGFbMF0sMikgXiBfbXVsKGFbMV0sMykgXiBhWzJdIF4gYVszXQogICAgICAgICAgICAgICAgc1sxXVtjXSA9IGFbMF0gXiBfbXVsKGFbMV0sMikgXiBfbXVsKGFbMl0sMykgXiBhWzNdCiAgICAgICAgICAgICAgICBzWzJdW2NdID0gYVswXSBeIGFbMV0gXiBfbXVsKGFbMl0sMikgXiBfbXVsKGFbM10sMykKICAgICAgICAgICAgICAgIHNbM11bY10gPSBfbXVsKGFbMF0sMykgXiBhWzFdIF4gYVsyXSBeIF9tdWwoYVszXSwyKQogICAgICAgIGZvciBjIGluIHJhbmdlKDQpOgogICAgICAgICAgICBmb3IgciBpbiByYW5nZSg0KToKICAgICAgICAgICAgICAgIHNbcl1bY10gXj0gd1s0ICogcm5kICsgY11bcl0KICAgIG91dCA9IGJ5dGVhcnJheSgxNikKICAgIGZvciBjIGluIHJhbmdlKDQpOgogICAgICAgIGZvciByIGluIHJhbmdlKDQpOgogICAgICAgICAgICBvdXRbNCAqIGMgKyByXSA9IHNbcl1bY10KICAgIHJldHVybiBieXRlcyhvdXQpCgoKZGVmIF9kZWNyeXB0X2Jsb2NrKGJsb2NrLCB3LCBucik6CiAgICBzID0gW2xpc3QoYmxvY2tbaTo6NF0pIGZvciBpIGluIHJhbmdlKDQpXQogICAgZm9yIGMgaW4gcmFuZ2UoNCk6CiAgICAgICAgZm9yIHIgaW4gcmFuZ2UoNCk6CiAgICAgICAgICAgIHNbcl1bY10gXj0gd1s0ICogbnIgKyBjXVtyXQogICAgZm9yIHJuZCBpbiByYW5nZShuciAtIDEsIC0xLCAtMSk6CiAgICAgICAgZm9yIHIgaW4gcmFuZ2UoMSwgNCk6CiAgICAgICAgICAgIHNbcl0gPSBzW3JdWy1yOl0gKyBzW3JdWzotcl0KICAgICAgICBmb3IgciBpbiByYW5nZSg0KToKICAgICAgICAgICAgZm9yIGMgaW4gcmFuZ2UoNCk6CiAgICAgICAgICAgICAgICBzW3JdW2NdID0gX0lOVl9TQk9YW3Nbcl1bY11dCiAgICAgICAgZm9yIGMgaW4gcmFuZ2UoNCk6CiAgICAgICAgICAgIGZvciByIGluIHJhbmdlKDQpOgogICAgICAgICAgICAgICAgc1tyXVtjXSBePSB3WzQgKiBybmQgKyBjXVtyXQogICAgICAgIGlmIHJuZDoKICAgICAgICAgICAgZm9yIGMgaW4gcmFuZ2UoNCk6CiAgICAgICAgICAgICAgICBhID0gW3Nbcl1bY10gZm9yIHIgaW4gcmFuZ2UoNCldCiAgICAgICAgICAgICAgICBzWzBdW2NdID0gX211bChhWzBdLDE0KSBeIF9tdWwoYVsxXSwxMSkgXiBfbXVsKGFbMl0sMTMpIF4gX211bChhWzNdLDkpCiAgICAgICAgICAgICAgICBzWzFdW2NdID0gX211bChhWzBdLDkpICBeIF9tdWwoYVsxXSwxNCkgXiBfbXVsKGFbMl0sMTEpIF4gX211bChhWzNdLDEzKQogICAgICAgICAgICAgICAgc1syXVtjXSA9IF9tdWwoYVswXSwxMykgXiBfbXVsKGFbMV0sOSkgIF4gX211bChhWzJdLDE0KSBeIF9tdWwoYVszXSwxMSkKICAgICAgICAgICAgICAgIHNbM11bY10gPSBfbXVsKGFbMF0sMTEpIF4gX211bChhWzFdLDEzKSBeIF9tdWwoYVsyXSw5KSBeIF9tdWwoYVszXSwxNCkKICAgIG91dCA9IGJ5dGVhcnJheSgxNikKICAgIGZvciBjIGluIHJhbmdlKDQpOgogICAgICAgIGZvciByIGluIHJhbmdlKDQpOgogICAgICAgICAgICBvdXRbNCAqIGMgKyByXSA9IHNbcl1bY10KICAgIHJldHVybiBieXRlcyhvdXQpCgoKY2xhc3MgX0FFU0VuZ2luZShvYmplY3QpOgogICAgTU9ERV9FQ0IgPSAxCiAgICBNT0RFX0NCQyA9IDIKCiAgICBkZWYgX19pbml0X18oc2VsZiwga2V5LCBtb2RlLCBpdj1Ob25lKToKICAgICAgICBpZiBpc2luc3RhbmNlKGtleSwgc3RyKToKICAgICAgICAgICAga2V5ID0ga2V5LmVuY29kZSgndXRmLTgnKQogICAgICAgIHNlbGYubW9kZSA9IG1vZGUKICAgICAgICBzZWxmLml2ID0gaXYgb3IgYidceDAwJyAqIDE2CiAgICAgICAgaWYgaXNpbnN0YW5jZShzZWxmLml2LCBzdHIpOgogICAgICAgICAgICBzZWxmLml2ID0gc2VsZi5pdi5lbmNvZGUoJ3V0Zi04JykKICAgICAgICBzZWxmLncsIHNlbGYubnIgPSBfZXhwYW5kX2tleShrZXkpCgogICAgZGVmIGVuY3J5cHQoc2VsZiwgZGF0YSk6CiAgICAgICAgaWYgaXNpbnN0YW5jZShkYXRhLCBzdHIpOgogICAgICAgICAgICBkYXRhID0gZGF0YS5lbmNvZGUoJ3V0Zi04JykKICAgICAgICBpZiBzZWxmLm1vZGUgPT0gX0FFU0VuZ2luZS5NT0RFX0VDQjoKICAgICAgICAgICAgb3V0ID0gYnl0ZWFycmF5KCkKICAgICAgICAgICAgZm9yIGkgaW4gcmFuZ2UoMCwgbGVuKGRhdGEpLCAxNik6CiAgICAgICAgICAgICAgICBvdXQgKz0gX2VuY3J5cHRfYmxvY2soZGF0YVtpOmkgKyAxNl0sIHNlbGYudywgc2VsZi5ucikKICAgICAgICAgICAgcmV0dXJuIGJ5dGVzKG91dCkKICAgICAgICBvdXQgPSBieXRlYXJyYXkoKQogICAgICAgIHByZXYgPSBzZWxmLml2CiAgICAgICAgZm9yIGkgaW4gcmFuZ2UoMCwgbGVuKGRhdGEpLCAxNik6CiAgICAgICAgICAgIGJsayA9IGJ5dGVzKGEgXiBiIGZvciBhLCBiIGluIHppcChkYXRhW2k6aSArIDE2XSwgcHJldikpCiAgICAgICAgICAgIGVuYyA9IF9lbmNyeXB0X2Jsb2NrKGJsaywgc2VsZi53LCBzZWxmLm5yKQogICAgICAgICAgICBvdXQgKz0gZW5jCiAgICAgICAgICAgIHByZXYgPSBlbmMKICAgICAgICByZXR1cm4gYnl0ZXMob3V0KQoKICAgIGRlZiBkZWNyeXB0KHNlbGYsIGRhdGEpOgogICAgICAgIGlmIGlzaW5zdGFuY2UoZGF0YSwgc3RyKToKICAgICAgICAgICAgZGF0YSA9IGRhdGEuZW5jb2RlKCd1dGYtOCcpCiAgICAgICAgaWYgc2VsZi5tb2RlID09IF9BRVNFbmdpbmUuTU9ERV9FQ0I6CiAgICAgICAgICAgIG91dCA9IGJ5dGVhcnJheSgpCiAgICAgICAgICAgIGZvciBpIGluIHJhbmdlKDAsIGxlbihkYXRhKSwgMTYpOgogICAgICAgICAgICAgICAgb3V0ICs9IF9kZWNyeXB0X2Jsb2NrKGRhdGFbaTppICsgMTZdLCBzZWxmLncsIHNlbGYubnIpCiAgICAgICAgICAgIHJldHVybiBieXRlcyhvdXQpCiAgICAgICAgb3V0ID0gYnl0ZWFycmF5KCkKICAgICAgICBwcmV2ID0gc2VsZi5pdgogICAgICAgIGZvciBpIGluIHJhbmdlKDAsIGxlbihkYXRhKSwgMTYpOgogICAgICAgICAgICBibGsgPSBkYXRhW2k6aSArIDE2XQogICAgICAgICAgICBkZWMgPSBfZGVjcnlwdF9ibG9jayhibGssIHNlbGYudywgc2VsZi5ucikKICAgICAgICAgICAgb3V0ICs9IGJ5dGVzKGEgXiBiIGZvciBhLCBiIGluIHppcChkZWMsIHByZXYpKQogICAgICAgICAgICBwcmV2ID0gYmxrCiAgICAgICAgcmV0dXJuIGJ5dGVzKG91dCkKCgpjbGFzcyBBRVMob2JqZWN0KToKICAgICIiIuWFvOWuuSBweWNyeXB0b2RvbWUg55qE5p6B566AIEFFU+OAgiIiIgogICAgTU9ERV9FQ0IgPSBfQUVTRW5naW5lLk1PREVfRUNCCiAgICBNT0RFX0NCQyA9IF9BRVNFbmdpbmUuTU9ERV9DQkMKICAgIGJsb2NrX3NpemUgPSAxNgoKICAgIGRlZiBfX2luaXRfXyhzZWxmLCBrZXksIG1vZGUsIGl2PU5vbmUpOgogICAgICAgIHNlbGYuX2UgPSBfQUVTRW5naW5lKGtleSwgbW9kZSwgaXYpCgogICAgQGNsYXNzbWV0aG9kCiAgICBkZWYgbmV3KGNscywga2V5LCBtb2RlLCBpdj1Ob25lKToKICAgICAgICByZXR1cm4gY2xzKGtleSwgbW9kZSwgaXYpCgogICAgZGVmIGVuY3J5cHQoc2VsZiwgZGF0YSk6CiAgICAgICAgcmV0dXJuIHNlbGYuX2UuZW5jcnlwdChkYXRhKQoKICAgIGRlZiBkZWNyeXB0KHNlbGYsIGRhdGEpOgogICAgICAgIHJldHVybiBzZWxmLl9lLmRlY3J5cHQoZGF0YSkKIzw8L1NFQ1RJT04+PgoKdHJ5OgogICAgZnJvbSBDcnlwdG8uQ2lwaGVyIGltcG9ydCBBRVMgYXMgQUVTICAjIG5vcWE6IEY4MTEgIOaciSBweWNyeXB0b2RvbWUg5bCx55SoIEMg5a6e546w77yI5b+rIDEwIOWAjSvvvIkKZXhjZXB0IEV4Y2VwdGlvbjoKICAgIHBhc3MKCgpkZWYgX2Flc19lY2JfZW5jcnlwdF9oZXgoa2V5LCB0ZXh0KToKICAgICIiIkFFUy0xMjgtRUNCICsgUEtDUzcg4oaSIOWkp+WGmSBIRVjvvIhDcnlwdG9KUyBlbmNyeXB0SGV4IOetieS7t++8ieOAgiIiIgogICAgcmF3ID0gdGV4dC5lbmNvZGUoInV0Zi04IikgaWYgaXNpbnN0YW5jZSh0ZXh0LCBzdHIpIGVsc2UgdGV4dAogICAgbiA9IDE2IC0gbGVuKHJhdykgJSAxNgogICAgcmF3ID0gcmF3ICsgYnl0ZXMoW25dKSAqIG4KICAgIGN0ID0gQUVTLm5ldyhrZXksIEFFUy5NT0RFX0VDQikuZW5jcnlwdChyYXcpCiAgICByZXR1cm4gY3QuaGV4KCkudXBwZXIoKQoKCmRlZiBfYWVzX2NiY19lbmNyeXB0X2I2NChrZXksIGl2LCByYXcpOgogICAgbiA9IDE2IC0gbGVuKHJhdykgJSAxNgogICAgcmF3ID0gcmF3ICsgYnl0ZXMoW25dKSAqIG4KICAgIGN0ID0gQUVTLm5ldyhrZXksIEFFUy5NT0RFX0NCQywgaXYpLmVuY3J5cHQocmF3KQogICAgaW1wb3J0IGJhc2U2NCBhcyBfYjY0CiAgICByZXR1cm4gX2I2NC5iNjRlbmNvZGUoaXYgKyBjdCkuZGVjb2RlKCkKCgpkZWYgX2Flc19jYmNfZGVjcnlwdF9iNjQoa2V5LCB0ZXh0KToKICAgIGltcG9ydCBiYXNlNjQgYXMgX2I2NAogICAgYmxvYiA9IF9iNjQuYjY0ZGVjb2RlKHRleHQuc3RyaXAoKSkKICAgIHB0ID0gQUVTLm5ldyhrZXksIEFFUy5NT0RFX0NCQywgYmxvYls6MTZdKS5kZWNyeXB0KGJsb2JbMTY6XSkKICAgIG4gPSBwdFstMV0KICAgIGlmIDEgPD0gbiA8PSAxNiBhbmQgcHRbLW46XSA9PSBieXRlcyhbbl0pICogbjoKICAgICAgICBwdCA9IHB0Wzotbl0KICAgIHJldHVybiBwdC5kZWNvZGUoInV0Zi04IiwgInJlcGxhY2UiKQoKCmNsYXNzIEZlaWppcGFuRHJpdmU6CiAgICAiIiLlsI/po57mnLrnvZHnm5jvvIhmZWlqaXBhbi5jb23vvInlhY3nmbvnm7Tpk77jgIIKCiAgICDljY/orq7vvIjliY3nq68gaHR0cHM6Ly9zaGFyZS5mZWlqaXBhbi5jb20vanMvYXBwLiouanMg6YCG5ZCR77yJ77yaCiAgICAgIGVuY3J5cHRIZXgocykgPSBBRVMtMTI4LUVDQitQS0NTN++8jGtleSA9IGIiZGluZ0hhby1kaXNrLWFwcCLvvIhiYXNlNjQgWkdsdVowaGhieTFrYVhOckxXRndjQT0977yJCiAgICAgIOWIl+aWh+S7tiBQT1NUIC93cy9yZWNvbW1lbmQvbGlzdCDvvJvnm7Tpk74gR0VUIC93cy9maWxlL3JlZGlyZWN077yIMzAy77yJCiAgICDimIUg5pyN5Yqh56uv5YGa6K+35rGC5aS05oyH57q55qCh6aqM77ya5b+F6aG75bim6b2Q5rWP6KeI5Zmo5aS077yIc2VjLWNoLXVhIC8gU2VjLUZldGNoLSog562J77yJ77yM5ZCm5YiZ44CM5Y+C5pWw5pyJ6K+v44CN44CCCiAgICAiIiIKICAgIFNIQVJFX1JFID0gcmUuY29tcGlsZShyImh0dHBzPzovL3NoYXJlXC5mZWlqaXBhblwuY29tL3MvKFtBLVphLXowLTldKykiKQogICAgQVBJID0gImh0dHBzOi8vYXBpLmZlaWppcGFuLmNvbS8iCiAgICBLRVkgPSBiImRpbmdIYW8tZGlzay1hcHAiCgogICAgX0hFQURFUlMgPSB7CiAgICAgICAgIlVzZXItQWdlbnQiOiAoIk1vemlsbGEvNS4wIChXaW5kb3dzIE5UIDEwLjA7IFdpbjY0OyB4NjQpIEFwcGxlV2ViS2l0LzUzNy4zNiAiCiAgICAgICAgICAgICAgICAgICAgICAgIihLSFRNTCwgbGlrZSBHZWNrbykgQ2hyb21lLzEzMS4wLjAuMCBTYWZhcmkvNTM3LjM2IiksCiAgICAgICAgIkFjY2VwdCI6ICgidGV4dC9odG1sLGFwcGxpY2F0aW9uL3hodG1sK3htbCxhcHBsaWNhdGlvbi94bWw7cT0wLjksIgogICAgICAgICAgICAgICAgICAgImltYWdlL2F2aWYsaW1hZ2Uvd2VicCxpbWFnZS9hcG5nLCovKjtxPTAuOCIpLAogICAgICAgICJBY2NlcHQtRW5jb2RpbmciOiAiZ3ppcCwgZGVmbGF0ZSwgYnIsIHpzdGQiLAogICAgICAgICJBY2NlcHQtTGFuZ3VhZ2UiOiAiemgtQ04semg7cT0wLjkiLAogICAgICAgICJzZWMtY2gtdWEiOiAnIkdvb2dsZSBDaHJvbWUiO3Y9IjEzMSIsICJDaHJvbWl1bSI7dj0iMTMxIiwgIk5vdF9BIEJyYW5kIjt2PSIyNCInLAogICAgICAgICJzZWMtY2gtdWEtbW9iaWxlIjogIj8wIiwKICAgICAgICAic2VjLWNoLXVhLXBsYXRmb3JtIjogJyJXaW5kb3dzIicsCiAgICAgICAgIlNlYy1GZXRjaC1EZXN0IjogImRvY3VtZW50IiwKICAgICAgICAiU2VjLUZldGNoLU1vZGUiOiAibmF2aWdhdGUiLAogICAgICAgICJTZWMtRmV0Y2gtU2l0ZSI6ICJzYW1lLXNpdGUiLAogICAgICAgICJTZWMtRmV0Y2gtVXNlciI6ICI/MSIsCiAgICAgICAgIlVwZ3JhZGUtSW5zZWN1cmUtUmVxdWVzdHMiOiAiMSIsCiAgICB9CgogICAgZGVmIF9faW5pdF9fKHNlbGYpOgogICAgICAgIHNlbGYuX3Nlc3MgPSByZXF1ZXN0cy5TZXNzaW9uKCkKICAgICAgICBzZWxmLl9zZXNzLnRydXN0X2VudiA9IEZhbHNlCiAgICAgICAgdHJ5OgogICAgICAgICAgICBzZWxmLl9zZXNzLmhlYWRlcnMudXBkYXRlKHNlbGYuX0hFQURFUlMpCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgcGFzcwoKICAgIEBzdGF0aWNtZXRob2QKICAgIGRlZiBfdXVpZCgpOgogICAgICAgIGltcG9ydCByYW5kb20gYXMgX3IKICAgICAgICBpbXBvcnQgc3RyaW5nIGFzIF9zCiAgICAgICAgYWxwaGEgPSBfcy5hc2NpaV9sZXR0ZXJzICsgX3MuZGlnaXRzICsgIi1fIgogICAgICAgIHJldHVybiAiIi5qb2luKF9yLmNob2ljZShhbHBoYSkgZm9yIF8gaW4gcmFuZ2UoMjApKQoKICAgIGRlZiBfY29tbW9uKHNlbGYsIHNoYXJlX2lkLCB1dWlkXz1Ob25lLCBjb2RlPU5vbmUpOgogICAgICAgIGltcG9ydCB0aW1lIGFzIF90CiAgICAgICAgdXVpZF8gPSB1dWlkXyBvciBzZWxmLl91dWlkKCkKICAgICAgICBwID0geyJkZXZUeXBlIjogNiwgImRldk1vZGVsIjogIkNocm9tZSIsICJ1dWlkIjogdXVpZF8sCiAgICAgICAgICAgICAiZXh0cmEiOiAyLCAidGltZXN0YW1wIjogX2Flc19lY2JfZW5jcnlwdF9oZXgoc2VsZi5LRVksIHN0cihpbnQoX3QudGltZSgpICogMTAwMCkpKX0KICAgICAgICBpZiBzaGFyZV9pZDoKICAgICAgICAgICAgcFsic2hhcmVJZCJdID0gc2hhcmVfaWQKICAgICAgICBpZiBjb2RlOgogICAgICAgICAgICBwWyJjb2RlIl0gPSBjb2RlCiAgICAgICAgcFsidHlwZSJdID0gMAogICAgICAgIHBbIm9mZnNldCJdID0gMQogICAgICAgIHBbImxpbWl0Il0gPSAxMTAKICAgICAgICBwWyJyZWZlcmVyIl0gPSAiIgogICAgICAgIHJldHVybiB1dWlkXywgcAoKICAgIGRlZiBsaXN0X3ZpZGVvcyhzZWxmLCBzaGFyZV91cmwsIGxpbWl0PTAsIGNvZGU9Tm9uZSwgdGltZW91dD0yMCk6CiAgICAgICAgIiIi6L+U5ZueIFt7J2ZpbGVfbmFtZScsJ2ZpZCcsJ3NpemUnLCdsaW5rX2lkJ31dIiIiCiAgICAgICAgbSA9IHNlbGYuU0hBUkVfUkUuc2VhcmNoKHNoYXJlX3VybCBvciAiIikKICAgICAgICBpZiBub3QgbToKICAgICAgICAgICAgcmV0dXJuIFtdCiAgICAgICAgc2hhcmVfaWQgPSBtLmdyb3VwKDEpCiAgICAgICAgdHJ5OgogICAgICAgICAgICB1dWlkXywgcCA9IHNlbGYuX2NvbW1vbihzaGFyZV9pZCwgY29kZT1jb2RlKQogICAgICAgICAgICB1cmwgPSBzZWxmLkFQSSArICJ3cy9yZWNvbW1lbmQvbGlzdD8iICsgIiYiLmpvaW4oCiAgICAgICAgICAgICAgICAiJXM9JXMiICUgKGssIHF1b3RlKHN0cih2KSwgc2FmZT0iIikpIGZvciBrLCB2IGluIHAuaXRlbXMoKSkKICAgICAgICAgICAgaCA9IGRpY3Qoc2VsZi5fSEVBREVSUykKICAgICAgICAgICAgaFsiUmVmZXJlciJdID0gImh0dHBzOi8vc2hhcmUuZmVpamlwYW4uY29tLyIKICAgICAgICAgICAgaFsiT3JpZ2luIl0gPSAiaHR0cHM6Ly9zaGFyZS5mZWlqaXBhbi5jb20iCiAgICAgICAgICAgIGhbImFwcFRva2VuIl0gPSAiIgogICAgICAgICAgICByID0gc2VsZi5fc2Vzcy5wb3N0KHVybCwgaGVhZGVycz1oLCB0aW1lb3V0PXRpbWVvdXQpCiAgICAgICAgICAgIGRhdGEgPSByLmpzb24oKQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHJldHVybiBbXQogICAgICAgIGlmIG5vdCBpc2luc3RhbmNlKGRhdGEsIGRpY3QpIG9yIHN0cihkYXRhLmdldCgic3RhdHVzIikpIG5vdCBpbiAoIjAiLCAiTm9uZSIpOgogICAgICAgICAgICByZXR1cm4gW10KICAgICAgICBvdXQgPSBbXQogICAgICAgIGZvciBncnAgaW4gKGRhdGEuZ2V0KCJsaXN0Iikgb3IgW10pOgogICAgICAgICAgICBmb3IgZiBpbiAoZ3JwLmdldCgiZmlsZUxpc3QiKSBvciBbXSk6CiAgICAgICAgICAgICAgICBvdXQuYXBwZW5kKHsiZmlsZV9uYW1lIjogZi5nZXQoImZpbGVOYW1lIikgb3IgZi5nZXQoImZpbGVJZCIpLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgImZpZCI6IGYuZ2V0KCJmaWxlSWQiKSwgInNpemUiOiBmLmdldCgiZmlsZVNpemUiKSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICJsaW5rX2lkIjogc2hhcmVfaWQsICJ1dWlkIjogdXVpZF99KQogICAgICAgICAgICAgICAgaWYgbGltaXQgYW5kIGxlbihvdXQpID49IGxpbWl0OgogICAgICAgICAgICAgICAgICAgIHJldHVybiBvdXQKICAgICAgICByZXR1cm4gb3V0CgogICAgZGVmIHBsYXkoc2VsZiwgZmlkLCBsaW5rX2lkLCB1dWlkXz1Ob25lLCB0aW1lb3V0PTIwKToKICAgICAgICAiIiLlj5YgMzAyIOebtOmTviDihpIgeydwYXJzZSc6MCwndXJsJzouLiwnaGVhZGVyJzp7Li59fSIiIgogICAgICAgIGltcG9ydCB0aW1lIGFzIF90CiAgICAgICAgdXVpZF8gPSB1dWlkXyBvciBzZWxmLl91dWlkKCkKICAgICAgICBtcyA9IGludChfdC50aW1lKCkgKiAxMDAwKQogICAgICAgIHBhcmFtcyA9IHsKICAgICAgICAgICAgImRvd25sb2FkSWQiOiBfYWVzX2VjYl9lbmNyeXB0X2hleChzZWxmLktFWSwgIiVzfCIgJSBmaWQpLAogICAgICAgICAgICAiZW5hYmxlIjogMSwgImRldlR5cGUiOiA2LCAidXVpZCI6IHV1aWRfLAogICAgICAgICAgICAidGltZXN0YW1wIjogX2Flc19lY2JfZW5jcnlwdF9oZXgoc2VsZi5LRVksIHN0cihtcykpLAogICAgICAgICAgICAiYXV0aCI6IF9hZXNfZWNiX2VuY3J5cHRfaGV4KHNlbGYuS0VZLCAiJXN8JXMiICUgKGZpZCwgbXMpKSwKICAgICAgICAgICAgInNoYXJlSWQiOiBsaW5rX2lkLAogICAgICAgIH0KICAgICAgICB1cmwgPSBzZWxmLkFQSSArICJ3cy9maWxlL3JlZGlyZWN0PyIgKyAiJiIuam9pbigKICAgICAgICAgICAgIiVzPSVzIiAlIChrLCBxdW90ZShzdHIodiksIHNhZmU9IiIpKSBmb3IgaywgdiBpbiBwYXJhbXMuaXRlbXMoKSkKICAgICAgICBoID0gZGljdChzZWxmLl9IRUFERVJTKQogICAgICAgIGhbIlJlZmVyZXIiXSA9ICJodHRwczovL3NoYXJlLmZlaWppcGFuLmNvbS9zLyIgKyBzdHIobGlua19pZCkKICAgICAgICBoWyJhcHBUb2tlbiJdID0gIiIKICAgICAgICB0cnk6CiAgICAgICAgICAgIHIgPSBzZWxmLl9zZXNzLmdldCh1cmwsIGhlYWRlcnM9aCwgdGltZW91dD10aW1lb3V0LCBhbGxvd19yZWRpcmVjdHM9RmFsc2UpCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgcmV0dXJuIHsicGFyc2UiOiAwLCAibXNnIjogIuWwj+mjnuacuuebtOmTvuiOt+WPluWksei0pSJ9CiAgICAgICAgaWYgci5zdGF0dXNfY29kZSBpbiAoMzAxLCAzMDIsIDMwMywgMzA3LCAzMDgpOgogICAgICAgICAgICBfaDEgPSBnZXRhdHRyKHIsICJoZWFkZXJzIiwge30pIG9yIHt9CiAgICAgICAgICAgIGxvYyA9IF9oMS5nZXQoIkxvY2F0aW9uIikgb3IgX2gxLmdldCgibG9jYXRpb24iKSBvciAiIgogICAgICAgICAgICBpZiBsb2M6CiAgICAgICAgICAgICAgICByZXR1cm4geyJwYXJzZSI6IDAsICJ1cmwiOiBsb2MsICJoZWFkZXIiOiB7IlVzZXItQWdlbnQiOiBzZWxmLl9IRUFERVJTWyJVc2VyLUFnZW50Il19fQogICAgICAgIHJldHVybiB7InBhcnNlIjogMCwgIm1zZyI6ICLlsI/po57mnLrnm7Tpk77ojrflj5blpLHotKXvvIjliIbkuqvlj6/og73lt7LlpLHmlYjmiJbpnIDnmbvlvZXvvIkifQoKCgojIC0tLS0g6JOd5aWP5LqRIEhUVFAg5bGC77yIdXJsbGliICsgY29va2llamFy77yb5a6e5rWLIGFjd19zY19fdjIg5oyR5oiY5Y+q5pyJ6L+Z5qC36IO96L+H77yJIC0tLS0KX0xaX1VBID0gKCJNb3ppbGxhLzUuMCAoV2luZG93cyBOVCAxMC4wOyBXaW42NDsgeDY0KSBBcHBsZVdlYktpdC81MzcuMzkgIgogICAgICAiKEtIVE1MLCBsaWtlIEdlY2tvKSBDaHJvbWUvMTMxLjAuMC4wIFNhZmFyaS81MzcuMzkiKQpCUk9XU0VSX0hFQURFUlMgPSB7CiAgICAiVXNlci1BZ2VudCI6IF9MWl9VQSwKICAgICJBY2NlcHQiOiAoInRleHQvaHRtbCxhcHBsaWNhdGlvbi94aHRtbCt4bWwsYXBwbGljYXRpb24veG1sO3E9MC45LCIKICAgICAgICAgICAgICAgImltYWdlL2F2aWYsaW1hZ2Uvd2VicCwqLyo7cT0wLjgiKSwKICAgICJBY2NlcHQtTGFuZ3VhZ2UiOiAiemgtQ04semg7cT0wLjksZW47cT0wLjgiLAogICAgIlNlYy1GZXRjaC1EZXN0IjogImRvY3VtZW50IiwKICAgICJTZWMtRmV0Y2gtTW9kZSI6ICJuYXZpZ2F0ZSIsCiAgICAiU2VjLUZldGNoLVNpdGUiOiAic2FtZS1vcmlnaW4iLAogICAgIlNlYy1GZXRjaC1Vc2VyIjogIj8xIiwKICAgICJVcGdyYWRlLUluc2VjdXJlLVJlcXVlc3RzIjogIjEiLAp9CgpfTFpfQUNXX0JPWCA9IFs2LCAyOCwgMzQsIDMxLCAzMywgMTgsIDMwLCAyMywgOSwgOCwgMTksIDM4LCAxNywgMjQsIDAsIDUsIDMyLCAyMSwgMTAsIDIyLAogICAgICAgICAgICAyNSwgMTQsIDE1LCAzLCAxNiwgMjcsIDEzLCAzNSwgMiwgMjksIDExLCAyNiwgNCwgMzYsIDEsIDM5LCAzNywgNywgMjAsIDEyXQpfTFpfQUNXX01BU0sgPSAiMzAwMDE3NjAwMDg1NjAwNjA2MTUwMTUzMzAwMzY5MDAyNzgwMDM3NSIKCgojIC0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLSBIVFRQCmNsYXNzIF9Mek5vUmVkaXJlY3QoX19pbXBvcnRfXygidXJsbGliLnJlcXVlc3QiLCBmcm9tbGlzdD1bIngiXSkuSFRUUFJlZGlyZWN0SGFuZGxlcik6CiAgICBkZWYgcmVkaXJlY3RfcmVxdWVzdChzZWxmLCByZXEsIGZwLCBjb2RlLCBtc2csIGhlYWRlcnMsIG5ld3VybCk6CiAgICAgICAgcmV0dXJuIE5vbmUKCgppbXBvcnQgaHR0cC5jb29raWVqYXIgYXMgX2hjagpfTFpfSkFSID0gX2hjai5Db29raWVKYXIoKQoKCmRlZiBfbHpfbWtfb3BlbmVyKGZvbGxvdz1UcnVlKToKICAgIGltcG9ydCB1cmxsaWIucmVxdWVzdAogICAgY3R4ID0gX19pbXBvcnRfXygic3NsIikuY3JlYXRlX2RlZmF1bHRfY29udGV4dCgpCiAgICBjdHguY2hlY2tfaG9zdG5hbWUgPSBGYWxzZQogICAgY3R4LnZlcmlmeV9tb2RlID0gX19pbXBvcnRfXygic3NsIikuQ0VSVF9OT05FCiAgICBvcHMgPSBbdXJsbGliLnJlcXVlc3QuSFRUUFNIYW5kbGVyKGNvbnRleHQ9Y3R4KSwKICAgICAgICAgICB1cmxsaWIucmVxdWVzdC5IVFRQQ29va2llUHJvY2Vzc29yKF9MWl9KQVIpXQogICAgaWYgbm90IGZvbGxvdzoKICAgICAgICBvcHMuYXBwZW5kKF9Mek5vUmVkaXJlY3QpCiAgICByZXR1cm4gdXJsbGliLnJlcXVlc3QuYnVpbGRfb3BlbmVyKCpvcHMpCgoKX0xaX09QRU5FUiA9IF9sel9ta19vcGVuZXIoVHJ1ZSkKX0xaX09QRU5FUl9OUiA9IF9sel9ta19vcGVuZXIoRmFsc2UpCgoKZGVmIF9sel9yZXEodXJsLCBoZWFkZXJzPU5vbmUsIGRhdGE9Tm9uZSwgZm9sbG93PVRydWUsIHRpbWVvdXQ9MjApOgogICAgaW1wb3J0IHVybGxpYi5yZXF1ZXN0LCB1cmxsaWIucGFyc2UsIHVybGxpYi5lcnJvcgogICAgaCA9IGRpY3QoQlJPV1NFUl9IRUFERVJTKQogICAgaWYgaGVhZGVyczoKICAgICAgICBoLnVwZGF0ZShoZWFkZXJzKQogICAgYm9keSA9IE5vbmUKICAgIGlmIGlzaW5zdGFuY2UoZGF0YSwgZGljdCk6CiAgICAgICAgYm9keSA9IHVybGxpYi5wYXJzZS51cmxlbmNvZGUoZGF0YSkuZW5jb2RlKCkKICAgICAgICBoWyJDb250ZW50LVR5cGUiXSA9ICJhcHBsaWNhdGlvbi94LXd3dy1mb3JtLXVybGVuY29kZWQiCiAgICBlbGlmIGlzaW5zdGFuY2UoZGF0YSwgc3RyKToKICAgICAgICBib2R5ID0gZGF0YS5lbmNvZGUoKQogICAgcmVxID0gdXJsbGliLnJlcXVlc3QuUmVxdWVzdCh1cmwsIGhlYWRlcnM9aCwgZGF0YT1ib2R5LAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBtZXRob2Q9IlBPU1QiIGlmIGJvZHkgaXMgbm90IE5vbmUgZWxzZSAiR0VUIikKICAgIG9wID0gX0xaX09QRU5FUiBpZiBmb2xsb3cgZWxzZSBfTFpfT1BFTkVSX05SCiAgICB0cnk6CiAgICAgICAgciA9IG9wLm9wZW4ocmVxLCB0aW1lb3V0PXRpbWVvdXQpCiAgICAgICAgc3QgPSByLnN0YXR1cwogICAgICAgIGhoID0ge2subG93ZXIoKTogdiBmb3IgaywgdiBpbiByLmhlYWRlcnMuaXRlbXMoKX0KICAgICAgICBiYiA9IHIucmVhZCgpCiAgICBleGNlcHQgdXJsbGliLmVycm9yLkhUVFBFcnJvciBhcyBlOgogICAgICAgIHN0ID0gZS5jb2RlCiAgICAgICAgaGggPSB7ay5sb3dlcigpOiB2IGZvciBrLCB2IGluIGUuaGVhZGVycy5pdGVtcygpfQogICAgICAgIGJiID0gZS5yZWFkKCkKICAgIGV4Y2VwdCBFeGNlcHRpb24gYXMgZToKICAgICAgICByZXR1cm4gLTEsIHt9LCAoIiVzOiAlcyIgJSAodHlwZShlKS5fX25hbWVfXywgZSkpLmVuY29kZSgpCiAgICBpZiBiYls6Ml0gPT0gYiJceDFmXHg4YiI6CiAgICAgICAgaW1wb3J0IHpsaWIKICAgICAgICB0cnk6CiAgICAgICAgICAgIGJiID0gemxpYi5kZWNvbXByZXNzb2JqKDMxKS5kZWNvbXByZXNzKGJiKQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHBhc3MKICAgIHJldHVybiBzdCwgaGgsIGJiCgoKIyAtLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0gYWN3X3NjX192MgpkZWYgX2x6X2FjdyhhcmcxKToKICAgICIiImFyZzEgLT4gYWN3X3NjX192MiBjb29raWUg5YC877yIQUxpc3QgZHJpdmVycy9sYW56b3UvaGVscC5nbyDlkIzmrL7vvInjgIIiIiIKICAgIGJveCA9IGJ5dGVhcnJheShsZW4oYXJnMSkpCiAgICBmb3IgaSwgaiBpbiBlbnVtZXJhdGUoX0xaX0FDV19CT1gpOgogICAgICAgIGlmIGxlbihib3gpID4gajoKICAgICAgICAgICAgYm94W2pdID0gb3JkKGFyZzFbaV0pCiAgICBoMSA9IGJveC5kZWNvZGUoImxhdGluLTEiKQogICAgb3V0ID0gW10KICAgIGZvciBpIGluIHJhbmdlKDAsIG1pbihsZW4oaDEpLCBsZW4oX0xaX0FDV19NQVNLKSkgLSAxLCAyKToKICAgICAgICB0cnk6CiAgICAgICAgICAgIHYxID0gaW50KGgxW2k6aSArIDJdLCAxNikKICAgICAgICAgICAgdjIgPSBpbnQoX0xaX0FDV19NQVNLW2k6aSArIDJdLCAxNikKICAgICAgICBleGNlcHQgVmFsdWVFcnJvcjoKICAgICAgICAgICAgYnJlYWsKICAgICAgICBvdXQuYXBwZW5kKCIlMDJ4IiAlICh2MSBeIHYyKSkKICAgIHJldHVybiAiIi5qb2luKG91dCkKCgpkZWYgX2x6X2dldF9odG1sKHVybCwgcmVmZXJlcj1Ob25lLCB0aW1lb3V0PTIwKToKICAgICIiIkdFVCDpobXpnaLvvIzoh6rliqjlpITnkIYgYWN3X3NjX192MiDmjJHmiJjjgIIiIiIKICAgIGhkciA9IHt9CiAgICBpZiByZWZlcmVyOgogICAgICAgIGhkclsiUmVmZXJlciJdID0gcmVmZXJlcgogICAgc3QsIGgsIGIgPSBfbHpfcmVxKHVybCwgaGRyLCBmb2xsb3c9VHJ1ZSwgdGltZW91dD10aW1lb3V0KQogICAgdCA9IGIuZGVjb2RlKCJ1dGYtOCIsICJyZXBsYWNlIikKICAgIGZvciBfIGluIHJhbmdlKDgpOgogICAgICAgIG0gPSByZS5zZWFyY2gociJhcmcxPScoWzAtOUEtWl0rKSciLCB0KQogICAgICAgIGlmIG5vdCBtOgogICAgICAgICAgICBicmVhawogICAgICAgIHZhbCA9IF9sel9hY3cobS5ncm91cCgxKSkKICAgICAgICBpbXBvcnQgaHR0cC5jb29raWVqYXIKICAgICAgICBkb20gPSB1cmwuc3BsaXQoIi8iKVsyXQogICAgICAgIGNrID0gaHR0cC5jb29raWVqYXIuQ29va2llKHZlcnNpb249MCwgbmFtZT0iYWN3X3NjX192MiIsIHZhbHVlPXZhbCwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBwb3J0PU5vbmUsIHBvcnRfc3BlY2lmaWVkPUZhbHNlLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIGRvbWFpbj1kb20sIGRvbWFpbl9zcGVjaWZpZWQ9VHJ1ZSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBkb21haW5faW5pdGlhbF9kb3Q9RmFsc2UsIHBhdGg9Ii8iLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIHBhdGhfc3BlY2lmaWVkPVRydWUsIHNlY3VyZT1GYWxzZSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBleHBpcmVzPU5vbmUsIGRpc2NhcmQ9RmFsc2UsIGNvbW1lbnQ9Tm9uZSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBjb21tZW50X3VybD1Ob25lLCByZXN0PXsiSHR0cE9ubHkiOiBOb25lfSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICByZmMyMTA5PUZhbHNlKQogICAgICAgIF9MWl9KQVIuc2V0X2Nvb2tpZShjaykKICAgICAgICBzdCwgaCwgYiA9IF9sel9yZXEodXJsLCBoZHIsIGZvbGxvdz1UcnVlLCB0aW1lb3V0PXRpbWVvdXQpCiAgICAgICAgdCA9IGIuZGVjb2RlKCJ1dGYtOCIsICJyZXBsYWNlIikKICAgIHJldHVybiBzdCwgaCwgdAoKCiMgLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tIOW3peWFtwpkZWYgX2x6X3NwbGl0X3NoYXJlKHVybCk6CiAgICAiIiInaHR0cHM6Ly93d3cubGFuem91eC5jb20vYjYwNTg2JyDihpIgKCdodHRwczovL3d3dy5sYW56b3V4LmNvbScsICdiNjA1ODYnKSIiIgogICAgdXJsID0gKHVybCBvciAiIikuc3RyaXAoKQogICAgbSA9IHJlLm1hdGNoKHIiXihodHRwcz86Ly9bXi9dKykvKC4qKSQiLCB1cmwpCiAgICBpZiBub3QgbToKICAgICAgICByYWlzZSBWYWx1ZUVycm9yKCLkuI3mmK/ok53lpY/kupHpk77mjqU6ICVzIiAlIHVybCkKICAgIGhvc3QgPSBtLmdyb3VwKDEpCiAgICBwYXRoID0gbS5ncm91cCgyKS5zcGxpdCgiPyIsIDEpWzBdLnNwbGl0KCIjIiwgMSlbMF0uc3RyaXAoIi8iKQogICAgcmV0dXJuIGhvc3QsIHBhdGgKCgpkZWYgX2x6X2ZpcnN0KHQsIHBhdCwgZGVmYXVsdD1Ob25lKToKICAgIG0gPSByZS5zZWFyY2gocGF0LCB0KQogICAgcmV0dXJuIG0uZ3JvdXAoMSkgaWYgbSBlbHNlIGRlZmF1bHQKCgpkZWYgX2x6X2xpc3RfZmlsZXMoc2hhcmVfdXJsLCBwd2Q9Tm9uZSwgdGltZW91dD0yMCk6CiAgICAiIiLov5Tlm54gKG9rLCBpbmZvKeOAgmluZm9bJ2ZpbGVzJ10gPSBbe2lkLG5hbWUsc2l6ZSx0aW1lLGljb259XSIiIgogICAgaG9zdCwgc2lkID0gX2x6X3NwbGl0X3NoYXJlKHNoYXJlX3VybCkKICAgIHJvb3QgPSBob3N0ICsgIi8iCiAgICBzdCwgaCwgdCA9IF9sel9nZXRfaHRtbChob3N0ICsgIi8iICsgc2lkLCByZWZlcmVyPXJvb3QsIHRpbWVvdXQ9dGltZW91dCkKICAgIGluZm8gPSB7Imhvc3QiOiBob3N0LCAic2hhcmVfaWQiOiBzaWQsICJodHRwIjogc3QsICJmaWxlcyI6IFtdLCAibmVlZF9wd2QiOiBGYWxzZX0KICAgIGlmICLlj5bmtojliIbkuqsiIGluIHQgb3IgIuadpeaZmuWVpiIgaW4gdDoKICAgICAgICBpbmZvWyJlcnIiXSA9ICLliIbkuqvlt7LlpLHmlYgiCiAgICAgICAgcmV0dXJuIEZhbHNlLCBpbmZvCgogICAgIyAtLS0g6ZyA6KaB5o+Q5Y+W56CB55qE6aG16Z2iIC0tLQogICAgaWYgImZpbGVtb3JlYWpheC5waHAiIGluIHQgb3IgInB3ZGxvYWQiIGluIHQgb3IgInBhc3N3ZGRpdiIgaW4gdDoKICAgICAgICAjIOKYhSDmlrDniYjpobXpnaLnmoTlj5jph4/lkI3mmK/jgJDmr4/mrKHor7fmsYLpmo/mnLrnlJ/miJDjgJHnmoTvvIhpYmIxeHYvX2g5ZHpv44CBaWJiMnBuL19oOWVyZ+KApu+8ie+8jAogICAgICAgICMgICDkuI3og73lhpnmrbvlj5jph4/lkI3vvJrlhYjmipPmiYDmnIkgdmFyIOWumuS5ieihqO+8jOWGjeS7jiBhamF4IGRhdGEg6YeM5a6a5L2NICd0Jy8naycg5byV55So55qE5Y+Y6YeP5ZCNCiAgICAgICAgdmFyZGVmcyA9IGRpY3QocmUuZmluZGFsbChyInZhclxzKyhcdyspXHMqPVxzKicoW14nXSopJyIsIHQpKQogICAgICAgIGZpZCA9IF9sel9maXJzdCh0LCByImZpbGU9KFxkKykiKQogICAgICAgIHVpZCA9IF9sel9maXJzdCh0LCByIid1aWQnXHMqOlxzKicoW14nXSopJyIpCiAgICAgICAgcHVpZCA9IF9sel9maXJzdCh0LCByIidwdWlkJ1xzKjpccyonKFteJ10qKSciKQogICAgICAgIHR2YXIgPSBfbHpfZmlyc3QodCwgciIndCdccyo6XHMqKFx3KykiKQogICAgICAgIGt2YXIgPSBfbHpfZmlyc3QodCwgciInaydccyo6XHMqKFx3KykiKQogICAgICAgIHRzID0gdmFyZGVmcy5nZXQodHZhciBvciAiIiwgIiIpCiAgICAgICAgayA9IHZhcmRlZnMuZ2V0KGt2YXIgb3IgIiIsICIiKQogICAgICAgIG5hbWUgPSBfbHpfZmlyc3QodCwgciJ2YXJccytpbjdxMWhccyo9XHMqJyhbXiddKiknIikKICAgICAgICBpZiBub3QgZmlkOgogICAgICAgICAgICBpbmZvWyJlcnIiXSA9ICLop6PmnpDmj5Dlj5bnoIHpobXlpLHotKXvvIhmaWQg5pyq5om+5Yiw77yJIgogICAgICAgICAgICByZXR1cm4gRmFsc2UsIGluZm8KICAgICAgICBpZiBwd2QgaXMgTm9uZToKICAgICAgICAgICAgaW5mb1sibmVlZF9wd2QiXSA9IFRydWUKICAgICAgICAgICAgaW5mb1siZXJyIl0gPSAi6ZyA6KaB5o+Q5Y+W56CBIgogICAgICAgICAgICBpbmZvWyJmbmFtZSJdID0gbmFtZQogICAgICAgICAgICByZXR1cm4gRmFsc2UsIGluZm8KICAgICAgICBkYXRhID0geyJseCI6IDIsICJmaWQiOiBmaWQsICJ1aWQiOiB1aWQgb3IgIiIsICJwdWlkIjogcHVpZCBvciAiIiwKICAgICAgICAgICAgICAgICJwZyI6IDEsICJyZXAiOiAwLCAidCI6IHRzIG9yICIiLCAiayI6IGsgb3IgIiIsCiAgICAgICAgICAgICAgICAidXAiOiAxLCAibHMiOiAxLCAicHdkIjogcHdkfQogICAgICAgIHN0MiwgaDIsIGIyID0gX2x6X3JlcSgiJXMvZmlsZW1vcmVhamF4LnBocD9maWxlPSVzIiAlIChob3N0LCBmaWQpLAogICAgICAgICAgICAgICAgICAgICAgICAgICB7IlJlZmVyZXIiOiBob3N0ICsgIi8iICsgc2lkLCAiT3JpZ2luIjogaG9zdCwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICJYLVJlcXVlc3RlZC1XaXRoIjogIlhNTEh0dHBSZXF1ZXN0IiwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICJBY2NlcHQiOiAiYXBwbGljYXRpb24vanNvbiwgdGV4dC9qYXZhc2NyaXB0LCAqLyo7IHE9MC4wMSJ9LAogICAgICAgICAgICAgICAgICAgICAgICAgICBkYXRhPWRhdGEsIHRpbWVvdXQ9dGltZW91dCkKICAgICAgICB0cnk6CiAgICAgICAgICAgIGogPSBqc29uLmxvYWRzKGIyLmRlY29kZSgidXRmLTgiLCAicmVwbGFjZSIpKQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIGluZm9bImVyciJdID0gImZpbGVtb3JlYWpheCDov5Tlm57pnZ4gSlNPTjogJXMiICUgYjJbOjE2MF0uZGVjb2RlKCJ1dGYtOCIsICJyZXBsYWNlIikKICAgICAgICAgICAgcmV0dXJuIEZhbHNlLCBpbmZvCiAgICAgICAgaW5mb1sienQiXSA9IGouZ2V0KCJ6dCIpCiAgICAgICAgaWYgc3RyKGouZ2V0KCJ6dCIpKSA9PSAiMyI6CiAgICAgICAgICAgIGluZm9bImVyciJdID0gIuaPkOWPlueggeS4jeato+ehriIKICAgICAgICAgICAgcmV0dXJuIEZhbHNlLCBpbmZvCiAgICAgICAgaWYgc3RyKGouZ2V0KCJ6dCIpKSBub3QgaW4gKCIxIiwgIjYiKToKICAgICAgICAgICAgaW5mb1siZXJyIl0gPSAiZmlsZW1vcmVhamF4IHp0PSVzIGluZm89JXMiICUgKGouZ2V0KCJ6dCIpLCBqLmdldCgiaW5mbyIpKQogICAgICAgICAgICByZXR1cm4gRmFsc2UsIGluZm8KICAgICAgICBmaWxlcyA9IFtdCiAgICAgICAgZm9yIGl0IGluIChqLmdldCgidGV4dCIpIG9yIFtdKToKICAgICAgICAgICAgZmlsZXMuYXBwZW5kKHsiaWQiOiBpdC5nZXQoImlkIiksICJuYW1lIjogaXQuZ2V0KCJuYW1lX2FsbCIpLAogICAgICAgICAgICAgICAgICAgICAgICAgICJzaXplIjogaXQuZ2V0KCJzaXplIiksICJ0aW1lIjogaXQuZ2V0KCJ0aW1lIiksCiAgICAgICAgICAgICAgICAgICAgICAgICAgImljb24iOiBpdC5nZXQoImljb24iKX0pCiAgICAgICAgaWYgbm90IGZpbGVzOgogICAgICAgICAgICBpbmZvWyJlcnIiXSA9ICLmsqHmnInmlofku7YiCiAgICAgICAgICAgIHJldHVybiBGYWxzZSwgaW5mbwogICAgICAgIGluZm9bImZpbGVzIl0gPSBmaWxlcwogICAgICAgIHJldHVybiBUcnVlLCBpbmZvCgogICAgIyAtLS0g5peg5o+Q5Y+W56CB77ya5YiG5Lqr6aG15Y2z5paH5Lu26aG1IC0tLQogICAgaWYgIjxpZnJhbWUiIGluIHQ6CiAgICAgICAgdHRsID0gX2x6X2ZpcnN0KHQsIHIiPHRpdGxlPiguKj8pPC90aXRsZT4iLCAiIikgb3IgIiIKICAgICAgICBzaXplID0gX2x6X2ZpcnN0KHQsIHIi5aSn5bCPXFcqKFswLTkuXStccypbQktNR10rKSIsICIiKQogICAgICAgIGluZm9bImZpbGVzIl0gPSBbeyJpZCI6IHNpZCwgIm5hbWUiOiB0dGwucmVwbGFjZSgiIC0g6JOd5aWP5LqRIiwgIiIpLnN0cmlwKCksCiAgICAgICAgICAgICAgICAgICAgICAgICAgInNpemUiOiBzaXplLCAidGltZSI6ICIiLCAiaWNvbiI6ICIifV0KICAgICAgICByZXR1cm4gVHJ1ZSwgaW5mbwoKICAgICMgLS0tIOaWh+S7tuWkueWIhuS6qyAtLS0KICAgIHN1YnMgPSByZS5maW5kYWxsKHInKD86Zm9sZGVybGlua3xtYnhmb2xkZXIpLis/aHJlZj0iLyhbXiJdKykiJywgdCkKICAgIGlmIHN1YnM6CiAgICAgICAgaW5mb1siZm9sZGVyIl0gPSBUcnVlCiAgICAgICAgaW5mb1sic3VicyJdID0gc3VicwogICAgICAgIHJldHVybiBUcnVlLCBpbmZvCgogICAgaW5mb1siZXJyIl0gPSAi5pyq6K+G5Yir55qE6aG16Z2i57uT5p6E77yIbGVuPSVk77yJIiAlIGxlbih0KQogICAgcmV0dXJuIEZhbHNlLCBpbmZvCgoKZGVmIF9sel9maWxlX3VybChob3N0LCBmaWxlX2lkLCB0aW1lb3V0PTIwKToKICAgICIiIuWPluWNleS4quaWh+S7tueahOS4i+i9veebtOmTvuOAgui/lOWbniAob2ssIGRpY3Qp44CCIiIiCiAgICBzdCwgaCwgdCA9IF9sel9nZXRfaHRtbCgiJXMvJXMiICUgKGhvc3QsIGZpbGVfaWQpLCByZWZlcmVyPWhvc3QgKyAiLyIsIHRpbWVvdXQ9dGltZW91dCkKICAgIG0gPSByZS5zZWFyY2gocic8aWZyYW1lW14+XSpzcmM9IihbXiJdKykiJywgdCkKICAgIGlmIG5vdCBtOgogICAgICAgIHJldHVybiBGYWxzZSwgeyJlcnIiOiAi5paH5Lu26aG15rKh5pyJIGlmcmFtZSIsICJodHRwIjogc3R9CiAgICBzcmMgPSBtLmdyb3VwKDEpCiAgICBzdDIsIGgyLCB0MiA9IF9sel9nZXRfaHRtbChob3N0ICsgc3JjLCByZWZlcmVyPSIlcy8lcyIgJSAoaG9zdCwgZmlsZV9pZCksIHRpbWVvdXQ9dGltZW91dCkKICAgIGFqYXhkYXRhID0gX2x6X2ZpcnN0KHQyLCByInZhclxzK2FqYXhkYXRhXHMqPVxzKicoW14nXSopJyIpCiAgICB3cF9zaWduID0gX2x6X2ZpcnN0KHQyLCByInZhclxzK3dwX3NpZ25ccyo9XHMqJyhbXiddKiknIikKICAgIGtkbnMgPSBfbHpfZmlyc3QodDIsIHIidmFyXHMra2Ruc1xzKj1ccyooXGQrKSIsICIwIikKICAgIGQxID0gX2x6X2ZpcnN0KHQyLCByInZhclxzK2RvbWFpbjFccyo9XHMqJyhbXiddKiknIikKICAgIGQyID0gX2x6X2ZpcnN0KHQyLCByInZhclxzK2RvbWFpbjJccyo9XHMqJyhbXiddKiknIikKICAgIGlmIG5vdCBhamF4ZGF0YSBvciBub3Qgd3Bfc2lnbjoKICAgICAgICByZXR1cm4gRmFsc2UsIHsiZXJyIjogImlmcmFtZSDpobXlj4LmlbDnvLrlpLEiLCAiaGVhZCI6IHQyWzoyMDBdfQogICAgIyDmlrDniYggaWZyYW1lIOmhteS4jeWGjee7mSBkb21haW4xL2RvbWFpbjLvvIznm7TmjqUgUE9TVCDlkIzmupAgL2FqYXhmaWxlcy5waHA/ZmlsZT14eHgKICAgIGlmIG5vdCBkMSBhbmQgbm90IGQyOgogICAgICAgIG14ID0gcmUuc2VhcmNoKHIidXJsXHMqOlxzKicoL2FqYXhmaWxlc1wucGhwXD9maWxlPVxkKyknIiwgdDIpCiAgICAgICAgaWYgbXg6CiAgICAgICAgICAgIGQxID0gaG9zdCArIG14Lmdyb3VwKDEpCiAgICBsYXN0X2VyciA9IE5vbmUKICAgIGZvciBkb21fYWpheCBpbiBbeCBmb3IgeCBpbiAoZDEsIGQyKSBpZiB4XToKICAgICAgICBkYXRhID0geyJhY3Rpb24iOiAiZG93bnByb2Nlc3MiLCAid2Vic2lnbmtleSI6IGFqYXhkYXRhLCAic2lnbnMiOiBhamF4ZGF0YSwKICAgICAgICAgICAgICAgICJzaWduIjogd3Bfc2lnbiwgIndlYnNpZ24iOiAiIiwgImtkIjoga2RucywgInZlcyI6IDF9CiAgICAgICAgc3QzLCBoMywgYjMgPSBfbHpfcmVxKGRvbV9hamF4LCB7IlJlZmVyZXIiOiAiJXMvJXMiICUgKGhvc3QsIGZpbGVfaWQpLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAiT3JpZ2luIjogaG9zdCwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIlgtUmVxdWVzdGVkLVdpdGgiOiAiWE1MSHR0cFJlcXVlc3QiLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAiQWNjZXB0IjogImFwcGxpY2F0aW9uL2pzb24sIHRleHQvamF2YXNjcmlwdCwgKi8qOyBxPTAuMDEifSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgZGF0YT1kYXRhLCB0aW1lb3V0PXRpbWVvdXQpCiAgICAgICAgdHJ5OgogICAgICAgICAgICBqID0ganNvbi5sb2FkcyhiMy5kZWNvZGUoInV0Zi04IiwgInJlcGxhY2UiKSkKICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICBsYXN0X2VyciA9IGIzWzoxNjBdLmRlY29kZSgidXRmLTgiLCAicmVwbGFjZSIpCiAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgaWYgc3RyKGouZ2V0KCJ6dCIpKSAhPSAiMSI6CiAgICAgICAgICAgIGxhc3RfZXJyID0ganNvbi5kdW1wcyhqLCBlbnN1cmVfYXNjaWk9RmFsc2UpWzoyMDBdCiAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgZG9tID0gai5nZXQoImRvbSIpIG9yICIiCiAgICAgICAgdXJsID0gai5nZXQoInVybCIpIG9yICIiCiAgICAgICAgZGwgPSAiJXMvZmlsZS8lcyIgJSAoZG9tLnJzdHJpcCgiLyIpLCB1cmwubHN0cmlwKCIvIikpCiAgICAgICAgIyDlj5bnnJ/lrp7nm7Tpk77vvIjlj6/og73lhYjov5Tlm54gYWN3X3NjX192MiDmjJHmiJjpobXvvIzpnIDopoHluKYgY29va2llIOmHjeivle+8iQogICAgICAgIGRsX2hlYWRlcnMgPSB7IlJlZmVyZXIiOiAiJXMvJXMiICUgKGhvc3QsIGZpbGVfaWQpLAogICAgICAgICAgICAgICAgICAgICAgIkFjY2VwdC1MYW5ndWFnZSI6ICJ6aC1DTix6aDtxPTAuOSxlbjtxPTAuOCJ9CiAgICAgICAgc3Q0LCBoNCwgYjQgPSBfbHpfcmVxKGRsLCBkbF9oZWFkZXJzLCBmb2xsb3c9RmFsc2UsIHRpbWVvdXQ9dGltZW91dCkKICAgICAgICBmb3IgXyBpbiByYW5nZSg4KToKICAgICAgICAgICAgbSA9IHJlLnNlYXJjaChyImFyZzE9JyhbMC05QS1aXSspJyIsIGI0LmRlY29kZSgidXRmLTgiLCAicmVwbGFjZSIpKQogICAgICAgICAgICBpZiBub3QgbToKICAgICAgICAgICAgICAgIGJyZWFrCiAgICAgICAgICAgIHZhbCA9IF9sel9hY3cobS5ncm91cCgxKSkKICAgICAgICAgICAgaW1wb3J0IGh0dHAuY29va2llamFyCiAgICAgICAgICAgIGRob3N0ID0gZGwuc3BsaXQoIi8iKVsyXQogICAgICAgICAgICBjayA9IGh0dHAuY29va2llamFyLkNvb2tpZSh2ZXJzaW9uPTAsIG5hbWU9ImFjd19zY19fdjIiLCB2YWx1ZT12YWwsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIHBvcnQ9Tm9uZSwgcG9ydF9zcGVjaWZpZWQ9RmFsc2UsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIGRvbWFpbj1kaG9zdCwgZG9tYWluX3NwZWNpZmllZD1UcnVlLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBkb21haW5faW5pdGlhbF9kb3Q9RmFsc2UsIHBhdGg9Ii8iLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBwYXRoX3NwZWNpZmllZD1UcnVlLCBzZWN1cmU9RmFsc2UsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIGV4cGlyZXM9Tm9uZSwgZGlzY2FyZD1GYWxzZSwgY29tbWVudD1Ob25lLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBjb21tZW50X3VybD1Ob25lLCByZXN0PXsiSHR0cE9ubHkiOiBOb25lfSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgcmZjMjEwOT1GYWxzZSkKICAgICAgICAgICAgX0xaX0pBUi5zZXRfY29va2llKGNrKQogICAgICAgICAgICBzdDQsIGg0LCBiNCA9IF9sel9yZXEoZGwsIGRsX2hlYWRlcnMsIGZvbGxvdz1GYWxzZSwgdGltZW91dD10aW1lb3V0KQogICAgICAgIGxvYyA9IGg0LmdldCgibG9jYXRpb24iLCAiIikKICAgICAgICBpZiBsb2M6CiAgICAgICAgICAgIHJldHVybiBUcnVlLCB7InVybCI6IGxvYywgImh0dHAiOiBzdDR9CiAgICAgICAgdDQgPSBiNC5kZWNvZGUoInV0Zi04IiwgInJlcGxhY2UiKQogICAgICAgICMg4oCc572R57uc5byC5bi46ZyA6aqM6K+B4oCd5oum5oiq6aG177yaUE9TVCB7YmFzZX1hamF4LnBocChmaWxlLCBlbCwgc2lnbikg4oaSIHt6dDoxLCB1cmw6IOecn+WunuebtOmTvn0KICAgICAgICBpZiAiZG93bl9yIiBpbiB0NCBhbmQgImFqYXgucGhwIiBpbiB0NDoKICAgICAgICAgICAgbWYgPSByZS5zZWFyY2gociInZmlsZSdccyo6XHMqJyhbXiddKyknIiwgdDQpCiAgICAgICAgICAgIG1zaWcgPSByZS5zZWFyY2gociInc2lnbidccyo6XHMqJyhbXiddKyknIiwgdDQpCiAgICAgICAgICAgIG1lbCA9IHJlLnNlYXJjaChyImRvd25fclwoKFxkKylcKSIsIHQ0KQogICAgICAgICAgICBpZiBtZiBhbmQgbXNpZzoKICAgICAgICAgICAgICAgIGF1cmwgPSBkbC5zcGxpdCgiPyIpWzBdLnJzdHJpcCgiLyIpICsgIi9hamF4LnBocCIKICAgICAgICAgICAgICAgIHN0NSwgaDUsIGI1ID0gX2x6X3JlcShhdXJsLCB7IlJlZmVyZXIiOiBkbCwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIlgtUmVxdWVzdGVkLVdpdGgiOiAiWE1MSHR0cFJlcXVlc3QifSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBkYXRhPXsiZmlsZSI6IG1mLmdyb3VwKDEpLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICJlbCI6IG1lbC5ncm91cCgxKSBpZiBtZWwgZWxzZSAiMiIsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgInNpZ24iOiBtc2lnLmdyb3VwKDEpfSwgdGltZW91dD10aW1lb3V0KQogICAgICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgICAgIGozID0ganNvbi5sb2FkcyhiNS5kZWNvZGUoInV0Zi04IiwgInJlcGxhY2UiKSkKICAgICAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICAgICAgajMgPSB7fQogICAgICAgICAgICAgICAgaWYgc3RyKGozLmdldCgienQiKSkgPT0gIjEiIGFuZCBqMy5nZXQoInVybCIpOgogICAgICAgICAgICAgICAgICAgIHJldHVybiBUcnVlLCB7InVybCI6IGozWyJ1cmwiXSwgImh0dHAiOiBzdDV9CiAgICAgICAgICAgICAgICBsYXN0X2VyciA9ICLpqozor4HpobUgYWpheCDlpLHotKU6ICVzIiAlIGI1WzoxNjBdLmRlY29kZSgidXRmLTgiLCAicmVwbGFjZSIpCiAgICAgICAgICAgICAgICBjb250aW51ZQogICAgICAgICMg6Kem5Y+R6aqM6K+BCiAgICAgICAgdHJ5OgogICAgICAgICAgICBqMiA9IGpzb24ubG9hZHModDQpCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgajIgPSB7fQogICAgICAgIGlmIGlzaW5zdGFuY2UoajIsIGRpY3QpIGFuZCBqMi5nZXQoInVybCIpOgogICAgICAgICAgICByZXR1cm4gVHJ1ZSwgeyJ1cmwiOiBqMlsidXJsIl0sICJodHRwIjogc3Q0fQogICAgICAgIGxhc3RfZXJyID0gImRvd25sb2FkIHBhZ2UgaHR0cD0lcyBib2R5PSVzIiAlIChzdDQsIGI0WzoxNjBdLmRlY29kZSgidXRmLTgiLCAicmVwbGFjZSIpKQogICAgcmV0dXJuIEZhbHNlLCB7ImVyciI6IGxhc3RfZXJyIG9yICLlhajpg6jln5/lkI3lpLHotKUifQoKCmNsYXNzIExhbnpvdURyaXZlOgogICAgIiIi6JOd5aWP5LqR77yIbGFuem91Ki5jb23vvInlhY3nmbvnm7Tpk77jgIIKCiAgICDljY/orq7vvIjliIbkuqvpobXliY3nq68gSlMg5a6e5rWL77yJ77yaCiAgICAgIOaPkOWPlueggemhtSDihpIgUE9TVCAvZmlsZW1vcmVhamF4LnBocD9maWxlPXtmaWR977yIZm9ybSBseCxmaWQsdWlkLHB1aWQscGcscmVwLHQsayx1cCxscyxwd2TvvIkKICAgICAgICAgICAgICAgIOKGkiB7enQ6IjEiLCB0ZXh0Olt7aWQsbmFtZV9hbGwsc2l6ZSwuLi59XX0KICAgICAg5paH5Lu26aG1IOKGkiA8aWZyYW1lIHNyYz0iL2ZuPy4uLiI+IOKGkiBQT1NUIHtkb21haW4xfGRvbWFpbjJ977yIYWN0aW9uPWRvd25wcm9jZXNz77yJCiAgICAgICAgICAgICAgICDihpIge2RvbSx1cmx9IOKGkiBHRVQge2RvbX0vZmlsZS97dXJsfe+8iOWFiOmBhyBhY3dfc2NfX3YyIOaMkeaImO+8jOmcgOmHjeivleWkmuasoe+8iQogICAg4piFIGFjd19zY19fdjLvvJphcmcxIOKGkiBib3gg6YeN5o6SIOKGkiDkuI4gIjMwMDAxNzYwMDA4NTYwMDYwNjE1MDE1MzMwMDM2OTAwMjc4MDAzNzUiIOmAkOWtl+iKgiBYT1IKICAgICIiIgogICAgU0hBUkVfUkUgPSByZS5jb21waWxlKHIiaHR0cHM/Oi8vKFthLXowLTkuXC1dKmxhbnpvdVthLXpdKlwuKD86Y29tfG5ldHxvcmd8Y24pKS8oW14vXHNcIic8Pl0rKSIpCgogICAgZGVmIF9faW5pdF9fKHNlbGYpOgogICAgICAgIHNlbGYuX3Nlc3MgPSByZXF1ZXN0cy5TZXNzaW9uKCkKICAgICAgICBzZWxmLl9zZXNzLnRydXN0X2VudiA9IEZhbHNlCgogICAgZGVmIGxpc3RfdmlkZW9zKHNlbGYsIHNoYXJlX3VybCwgbGltaXQ9MCwgY29kZT1Ob25lLCB0aW1lb3V0PTIwKToKICAgICAgICAiIiLliJfliIbkuqvlhoXmlofku7Yg4oaSIFt7J2ZpbGVfbmFtZScsJ2ZpZCcsJ3NpemUnLCdob3N0Jywnc2hhcmVfaWQnfV0KICAgICAgICDimIUg5o+Q5Y+W56CB77ya5LyY5YWI55SoIGNvZGUg5Y+C5pWw77yb5rKh5pyJ5bCx5LuO6ZO+5o6l55qEID9wd2Q9IOmHjOWPlgogICAgICAgICAg77yI6JOd5aWP55qE5bim56CB5YiG5Lqr5Zyo5pCc57Si57uT5p6c6YeM5bCx5pivID9wd2Q9eHh4IOW9ouW8j++8jOS4jeWPluWwseawuOi/nOWIl+S4jeWHuuaWh+S7tu+8iSIiIgogICAgICAgIGlmIG5vdCBjb2RlOgogICAgICAgICAgICBtID0gcmUuc2VhcmNoKHIiWz8mXXB3ZD0oW0EtWmEtejAtOV0rKSIsIHNoYXJlX3VybCBvciAiIikKICAgICAgICAgICAgaWYgbToKICAgICAgICAgICAgICAgIGNvZGUgPSBtLmdyb3VwKDEpCiAgICAgICAgb2ssIGluZm8gPSBfbHpfbGlzdF9maWxlcyhzaGFyZV91cmwsIHB3ZD1jb2RlLCB0aW1lb3V0PXRpbWVvdXQpCiAgICAgICAgaWYgbm90IG9rOgogICAgICAgICAgICByZXR1cm4gW10KICAgICAgICBvdXQgPSBbXQogICAgICAgIGZvciBmIGluIChpbmZvLmdldCgiZmlsZXMiKSBvciBbXSk6CiAgICAgICAgICAgIG91dC5hcHBlbmQoeyJmaWxlX25hbWUiOiBmLmdldCgibmFtZSIpLCAiZmlkIjogZi5nZXQoImlkIiksCiAgICAgICAgICAgICAgICAgICAgICAgICJzaXplIjogZi5nZXQoInNpemUiKSwgImhvc3QiOiBpbmZvLmdldCgiaG9zdCIpLAogICAgICAgICAgICAgICAgICAgICAgICAic2hhcmVfaWQiOiBpbmZvLmdldCgic2hhcmVfaWQiKX0pCiAgICAgICAgICAgIGlmIGxpbWl0IGFuZCBsZW4ob3V0KSA+PSBsaW1pdDoKICAgICAgICAgICAgICAgIGJyZWFrCiAgICAgICAgcmV0dXJuIG91dAoKICAgIGRlZiBwbGF5KHNlbGYsIGZpZCwgaG9zdCwgc2hhcmVfaWQ9Tm9uZSwgdGltZW91dD0yMCk6CiAgICAgICAgIiIiZmlkPeiTneWlj+aWh+S7tiBpZO+8m+i/lOWbniB7J3BhcnNlJzowLCd1cmwnOi4ufSIiIgogICAgICAgIG9rLCB1ID0gX2x6X2ZpbGVfdXJsKGhvc3QsIGZpZCwgdGltZW91dD10aW1lb3V0KQogICAgICAgIGlmIG9rIGFuZCB1LmdldCgidXJsIik6CiAgICAgICAgICAgIHJldHVybiB7InBhcnNlIjogMCwgInVybCI6IHVbInVybCJdfQogICAgICAgIHJldHVybiB7InBhcnNlIjogMCwgIm1zZyI6IHUuZ2V0KCJlcnIiKSBvciAi6JOd5aWP55u06ZO+6I635Y+W5aSx6LSlIn0KCgpjbGFzcyBZaWRvbmdEcml2ZToKICAgICIiIuenu+WKqOS6keebmO+8iDEzOSAvIOWSjOW9qeS6ke+8ieWFjeeZu+ebtOmTvuOAggoKICAgIOWNj+iuru+8iHl1bi4xMzkuY29tL3NoYXJld2ViIOWJjeerryArIOWunua1i++8ie+8mgogICAgICBiYXNlIGh0dHBzOi8vc2hhcmUta2QtbmpzLnl1bi4xMzkuY29tL3l1bi1zaGFyZQogICAgICDor7fmsYIv5ZON5bqUID0gQUVTLTEyOC1DQkMgKyBiYXNlNjTvvIxrZXk9YiJQVkdEd21jdmZzMXVWM2QxIu+8jOmaj+acuiBJViDliY3nva4KICAgICAgUE9TVCAvcmljaGxpZmVBcHAvZGV2YXBwL0lPdXRMaW5rL2dldE91dExpbmtHZW5lcmFsICAgICAgICAgIOWIhuS6q+WFg+S/oeaBrwogICAgICBQT1NUIC9yaWNobGlmZUFwcC9kZXZhcHAvSU91dExpbmsvZ2V0T3V0TGlua0luZm9WNiAgICAgICAgICDliJfnm67lvZXvvIhwQ2FJRCDpgJLlvZLvvIkKICAgICAgUE9TVCAvcmljaGxpZmVBcHAvZGV2YXBwL0lPdXRMaW5rL2dldENvbnRlbnRJbmZvRnJvbU91dExpbmsg5paH5Lu25L+h5oGvICsg5pKt5pS+55u06ZO+CiAgICDimIUgYWNjb3VudCDkvKDnqbrkuLLljbPlj6/vvIzlrozlhajljL/lkI3vvIjkuI3pnIDopoEgQXV0aG9yaXphdGlvbiAvIENvb2tpZe+8iQogICAg4piFIOebtOmTvuaYryBjb250ZW50SW5mby5wcmVzZW50VVJM77yISExTIG0zdTjvvInvvIzluKbml7bmlYggc2lnbu+8jOmhu+aSreaUvuaXtueOsOWPlgogICAgIiIiCiAgICBTSEFSRV9SRSA9IHJlLmNvbXBpbGUociJ5dW5cLjEzOVwuY29tL3NoYXJld2ViLyM/Lz93Py9pLyhbQS1aYS16MC05XSspIikKICAgIEJBU0UgPSAiaHR0cHM6Ly9zaGFyZS1rZC1uanMueXVuLjEzOS5jb20veXVuLXNoYXJlIgogICAgS0VZID0gYiJQVkdEd21jdmZzMXVWM2QxIgogICAgX0hFQURFUlMgPSB7CiAgICAgICAgIlVzZXItQWdlbnQiOiAiTW96aWxsYS81LjAgKFgxMTsgTGludXggeDg2XzY0OyBydjoxNDAuMCkgR2Vja28vMjAxMDAxMDEgRmlyZWZveC8xNDAuMCIsCiAgICAgICAgIkFjY2VwdCI6ICJhcHBsaWNhdGlvbi9qc29uLCB0ZXh0L3BsYWluLCAqLyoiLAogICAgICAgICJDb250ZW50LVR5cGUiOiAiYXBwbGljYXRpb24vanNvbjtjaGFyc2V0PVVURi04IiwKICAgICAgICAiWC1EZXZpY2VpbmZvIjogKCJ8fDl8MTIuMjcuMHxmaXJlZm94fDE0MC4wfDEyYjc4MDAzNzIyMWFiNTQ3YzY4MjIyMzMyN2RjOWNkIgogICAgICAgICAgICAgICAgICAgICAgICAgInx8bGludXggdW5rbm93fDE5MjBYNTI2fHpoLUNOfHx8IiksCiAgICAgICAgImhjeS1jb29sLWZsYWciOiAiMSIsICJDTVMtREVWSUNFIjogImRlZmF1bHQiLCAieC1tNGMtY2FsbGVyIjogIlBDIiwKICAgICAgICAiWC1ZdW4tQXBpLVZlcnNpb24iOiAidjEiLAogICAgICAgICJPcmlnaW4iOiAiaHR0cHM6Ly95dW4uMTM5LmNvbSIsICJSZWZlcmVyIjogImh0dHBzOi8veXVuLjEzOS5jb20vIiwKICAgIH0KCiAgICBkZWYgX19pbml0X18oc2VsZik6CiAgICAgICAgc2VsZi5fc2VzcyA9IHJlcXVlc3RzLlNlc3Npb24oKQogICAgICAgIHNlbGYuX3Nlc3MudHJ1c3RfZW52ID0gRmFsc2UKCiAgICBkZWYgX3Bvc3Qoc2VsZiwgcGF0aCwgcGF5bG9hZCwgdGltZW91dD0yNSk6CiAgICAgICAgaW1wb3J0IG9zIGFzIF9vcwogICAgICAgIGltcG9ydCBqc29uIGFzIF9qc29uCiAgICAgICAgcmF3ID0gX2pzb24uZHVtcHMocGF5bG9hZCwgc2VwYXJhdG9ycz0oIiwiLCAiOiIpLCBlbnN1cmVfYXNjaWk9RmFsc2UpLmVuY29kZSgidXRmLTgiKQogICAgICAgIGl2ID0gX29zLnVyYW5kb20oMTYpCiAgICAgICAgYm9keSA9IF9hZXNfY2JjX2VuY3J5cHRfYjY0KHNlbGYuS0VZLCBpdiwgcmF3KS5lbmNvZGUoKQogICAgICAgIGxhc3QgPSBOb25lCiAgICAgICAgZm9yIF8gaW4gcmFuZ2UoMyk6CiAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgIHIgPSBzZWxmLl9zZXNzLnBvc3Qoc2VsZi5CQVNFICsgcGF0aCwgZGF0YT1ib2R5LCBoZWFkZXJzPXNlbGYuX0hFQURFUlMsIHRpbWVvdXQ9dGltZW91dCkKICAgICAgICAgICAgICAgIHR4dCA9IGdldGF0dHIociwgInRleHQiLCAiIikgb3IgIiIKICAgICAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgICAgICByZXR1cm4gVHJ1ZSwgX2pzb24ubG9hZHMoX2Flc19jYmNfZGVjcnlwdF9iNjQoc2VsZi5LRVksIHR4dCkpCiAgICAgICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgICAgIHJldHVybiBGYWxzZSwgeyJyYXciOiB0eHRbOjIwMF19CiAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb24gYXMgZToKICAgICAgICAgICAgICAgIGxhc3QgPSBlCiAgICAgICAgcmV0dXJuIEZhbHNlLCB7InJhdyI6ICIlczogJXMiICUgKHR5cGUobGFzdCkuX19uYW1lX18sIGxhc3QpfQoKICAgIGRlZiBfZ2VuZXJhbChzZWxmLCBsaW5rX2lkKToKICAgICAgICByZXR1cm4gc2VsZi5fcG9zdCgiL3JpY2hsaWZlQXBwL2RldmFwcC9JT3V0TGluay9nZXRPdXRMaW5rR2VuZXJhbCIsCiAgICAgICAgICAgICAgICAgICAgICAgICAgIHsiZ2V0T3V0TGlua0dlbmVyYWxSZXEiOiB7ImxpbmtJRCI6IGxpbmtfaWQsICJhY2NvdW50IjogIiIsICJwQ2FJRCI6ICJyb290In19KQoKICAgIGRlZiBfbGlzdChzZWxmLCBsaW5rX2lkLCBwX2NhX2lkPSIiLCB0aW1lb3V0PTI1LCBwYXNzd2Q9IiIpOgogICAgICAgIHJlcSA9IHsiYWNjb3VudCI6ICIiLCAibGlua0lEIjogbGlua19pZCwgInBDYUlEIjogcF9jYV9pZCBvciAicm9vdCJ9CiAgICAgICAgaWYgcGFzc3dkOiAgICAgICAgICAgICAgICAgICAgICAjIOW4puaPkOWPlueggeeahOWIhuS6q++8mnBhc3N3ZCDlrZfmrrXkvKDnoIHvvIjlrp7mtYvlrZfmrrXlkI3lsLHmmK8gcGFzc3dk77yJCiAgICAgICAgICAgIHJlcVsicGFzc3dkIl0gPSBwYXNzd2QKICAgICAgICByZXR1cm4gc2VsZi5fcG9zdCgiL3JpY2hsaWZlQXBwL2RldmFwcC9JT3V0TGluay9nZXRPdXRMaW5rSW5mb1Y2IiwKICAgICAgICAgICAgICAgICAgICAgICAgICAgeyJnZXRPdXRMaW5rSW5mb1JlcSI6IHJlcX0sIHRpbWVvdXQ9dGltZW91dCkKCiAgICBkZWYgX2NvbnRlbnQoc2VsZiwgbGlua19pZCwgY29udGVudF9pZCwgdGltZW91dD0yNSk6CiAgICAgICAgcmV0dXJuIHNlbGYuX3Bvc3QoIi9yaWNobGlmZUFwcC9kZXZhcHAvSU91dExpbmsvZ2V0Q29udGVudEluZm9Gcm9tT3V0TGluayIsCiAgICAgICAgICAgICAgICAgICAgICAgICAgIHsiZ2V0Q29udGVudEluZm9Gcm9tT3V0TGlua1JlcSI6IHsiYWNjb3VudCI6ICIiLCAibGlua0lEIjogbGlua19pZCwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICJjb250ZW50SWQiOiBjb250ZW50X2lkfX0sIHRpbWVvdXQ9dGltZW91dCkKCiAgICBAc3RhdGljbWV0aG9kCiAgICBkZWYgX29rKGQpOgogICAgICAgIHJldHVybiBpc2luc3RhbmNlKGQsIGRpY3QpIGFuZCBzdHIoZC5nZXQoInJlc3VsdENvZGUiKSkgPT0gIjAiCgogICAgZGVmIGxpc3RfdmlkZW9zKHNlbGYsIHNoYXJlX3VybCwgbGltaXQ9MCwgY29kZT1Ob25lLCBkZXB0aD00LCB0aW1lb3V0PTI1KToKICAgICAgICAiIiLpgJLlvZLkuIvpkrvliJfmlofku7bvvIjliIbkuqvluLjmmK/lpJrlsYLnm67lvZXvvInihpIgW3snZmlsZV9uYW1lJywnZmlkJywnc2l6ZScsJ2xpbmtfaWQnfV0KICAgICAgICDimIUgZGVwdGgg6buY6K6kIDMg5bGC44CB5q+P5bGC5pyA5aSa5LiL6ZK7IDQg5Liq55uu5b2V77yI5YiG5Lqr5bi46KeBIDQg5bGC5rex77yJ77yaCiAgICAgICAgICDlhajph4/kuIvpkrvopoEgMjUrIOasoeivt+axgiDiiYggMzBz77yM6K+m5oOF6aG15Lya5Y2h5q2777yb5Y+X6ZmQ5ZCOIDkg5qyh6K+35rGCIOKJiCAzc+OAgiIiIgogICAgICAgIG0gPSBzZWxmLlNIQVJFX1JFLnNlYXJjaChzaGFyZV91cmwgb3IgIiIpCiAgICAgICAgaWYgbm90IG06CiAgICAgICAgICAgIHJldHVybiBbXQogICAgICAgIGlmIG5vdCBjb2RlOgogICAgICAgICAgICBtcCA9IHJlLnNlYXJjaChyIls/Jl1wd2Q9KFtBLVphLXowLTldKykiLCBzaGFyZV91cmwgb3IgIiIpCiAgICAgICAgICAgIGlmIG1wOgogICAgICAgICAgICAgICAgY29kZSA9IG1wLmdyb3VwKDEpCiAgICAgICAgbGlua19pZCA9IG0uZ3JvdXAoMSkKICAgICAgICBvdXQsIGZpbGVzLCBmcm9udGllciA9IFtdLCBbXSwgWyIiXQogICAgICAgIGZvciBfIGluIHJhbmdlKG1heCgxLCBkZXB0aCkpOiAgICAgICAgICAgIyDmnIDlpJrkuIvpkrsgZGVwdGgg5bGCCiAgICAgICAgICAgIG54dCA9IFtdCiAgICAgICAgICAgIGZvciBwaWQgaW4gZnJvbnRpZXI6CiAgICAgICAgICAgICAgICBvaywgZCA9IHNlbGYuX2xpc3QobGlua19pZCwgcGlkLCB0aW1lb3V0PXRpbWVvdXQsIHBhc3N3ZD1jb2RlIG9yICIiKQogICAgICAgICAgICAgICAgaWYgbm90IG9rIG9yIG5vdCBzZWxmLl9vayhkKToKICAgICAgICAgICAgICAgICAgICBjb250aW51ZQogICAgICAgICAgICAgICAgZGF0YSA9IGQuZ2V0KCJkYXRhIikgb3Ige30KICAgICAgICAgICAgICAgIGZvciBjIGluIChkYXRhLmdldCgiY2FMc3QiKSBvciBbXSk6CiAgICAgICAgICAgICAgICAgICAgb3V0LmFwcGVuZChjKQogICAgICAgICAgICAgICAgZm9yIGYgaW4gKGRhdGEuZ2V0KCJjb0xzdCIpIG9yIFtdKToKICAgICAgICAgICAgICAgICAgICBmaWxlcy5hcHBlbmQoZikKICAgICAgICAgICAgICAgIGlmIGxpbWl0IGFuZCBsZW4oZmlsZXMpID49IGxpbWl0OgogICAgICAgICAgICAgICAgICAgIGJyZWFrCiAgICAgICAgICAgICAgICBueHQgKz0gW2MuZ2V0KCJjYUlEIikgZm9yIGMgaW4gKGRhdGEuZ2V0KCJjYUxzdCIpIG9yIFtdKVs6M10gaWYgYy5nZXQoImNhSUQiKV0KICAgICAgICAgICAgaWYgbGltaXQgYW5kIGxlbihmaWxlcykgPj0gbGltaXQ6CiAgICAgICAgICAgICAgICBicmVhawogICAgICAgICAgICBpZiBub3Qgbnh0OgogICAgICAgICAgICAgICAgYnJlYWsKICAgICAgICAgICAgZnJvbnRpZXIgPSBueHRbOjhdCiAgICAgICAgcmVzID0gW10KICAgICAgICBmb3IgZiBpbiBmaWxlczoKICAgICAgICAgICAgcmVzLmFwcGVuZCh7ImZpbGVfbmFtZSI6IGYuZ2V0KCJjb05hbWUiKSBvciBmLmdldCgiY29JRCIpLAogICAgICAgICAgICAgICAgICAgICAgICAiZmlkIjogZi5nZXQoImNvSUQiKSwgInNpemUiOiBmLmdldCgiY29TaXplIiksCiAgICAgICAgICAgICAgICAgICAgICAgICJsaW5rX2lkIjogbGlua19pZCwgInN1ZmZpeCI6IGYuZ2V0KCJjb1N1ZmZpeCIpfSkKICAgICAgICAgICAgaWYgbGltaXQgYW5kIGxlbihyZXMpID49IGxpbWl0OgogICAgICAgICAgICAgICAgYnJlYWsKICAgICAgICByZXR1cm4gcmVzCgogICAgZGVmIF9mb3JjZV9ocShzZWxmLCB1cmwsIHRpbWVvdXQ9MTUpOgogICAgICAgICIiInByZXNlbnRVUkwg5piv5aSa56CB546HIEhMUyDkuLvmuIXljZXvvIzmkq3mlL7lmajpu5jorqTpgInmnIDkvY7noIHnjocoODU0eDM2MC80ODAp44CCCiAgICAgICAg5oqT5Li75riF5Y2V6ZSB5a6a5pyA6auY5YiG6L6o546H5a2Q5riF5Y2V77yI56e75YqoNEsg5ZCM5qy+5L+u5aSN77yM5by65Yi25pyA6auY55S76LSo77yJ44CCIiIiCiAgICAgICAgdSA9IHN0cih1cmwgb3IgIiIpCiAgICAgICAgaWYgIi5tM3U4IiBub3QgaW4gdToKICAgICAgICAgICAgcmV0dXJuIHUKICAgICAgICB0cnk6CiAgICAgICAgICAgIHIgPSBzZWxmLl9zZXNzLmdldCh1LCBoZWFkZXJzPXsiVXNlci1BZ2VudCI6IHNlbGYuX0hFQURFUlNbIlVzZXItQWdlbnQiXSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICJSZWZlcmVyIjogImh0dHBzOi8veXVuLjEzOS5jb20vIn0sIHRpbWVvdXQ9dGltZW91dCkKICAgICAgICAgICAgdHh0ID0gci50ZXh0IG9yICIiCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgcmV0dXJuIHUKICAgICAgICBpZiAiI0VYVC1YLVNUUkVBTS1JTkYiIG5vdCBpbiB0eHQ6CiAgICAgICAgICAgIHJldHVybiB1ICAgICAgICAgICAgICAgICAgICAgICAjIOS4jeaYr+S4u+a4heWNle+8jOebtOaOpeaSrQogICAgICAgIGJlc3QsIGJlc3RfYXJlYSA9IE5vbmUsIC0xCiAgICAgICAgbGluZXMgPSBbbC5zdHJpcCgpIGZvciBsIGluIHR4dC5zcGxpdGxpbmVzKCkgaWYgbC5zdHJpcCgpXQogICAgICAgIGZvciBpLCBsIGluIGVudW1lcmF0ZShsaW5lcyk6CiAgICAgICAgICAgIGlmIGwuc3RhcnRzd2l0aCgiI0VYVC1YLVNUUkVBTS1JTkYiKToKICAgICAgICAgICAgICAgIG1yZXMgPSByZS5zZWFyY2gociJSRVNPTFVUSU9OPShcZCspeChcZCspIiwgbCkKICAgICAgICAgICAgICAgIGlmIGkgKyAxIDwgbGVuKGxpbmVzKSBhbmQgbm90IGxpbmVzW2kgKyAxXS5zdGFydHN3aXRoKCIjIik6CiAgICAgICAgICAgICAgICAgICAgdyA9IGludChtcmVzLmdyb3VwKDEpKSBpZiBtcmVzIGVsc2UgMAogICAgICAgICAgICAgICAgICAgIGggPSBpbnQobXJlcy5ncm91cCgyKSkgaWYgbXJlcyBlbHNlIDAKICAgICAgICAgICAgICAgICAgICBpZiB3ICogaCA+IGJlc3RfYXJlYToKICAgICAgICAgICAgICAgICAgICAgICAgYmVzdF9hcmVhLCBiZXN0ID0gdyAqIGgsIGxpbmVzW2kgKyAxXQogICAgICAgIGlmIG5vdCBiZXN0OgogICAgICAgICAgICByZXR1cm4gdQogICAgICAgIGZyb20gdXJsbGliLnBhcnNlIGltcG9ydCB1cmxqb2luCiAgICAgICAgY2hpbGQgPSB1cmxqb2luKHUsIGJlc3QpCiAgICAgICAgaWYgIj8iIG5vdCBpbiBiZXN0IGFuZCAiPyIgaW4gdTogICAjIOWtkOa4heWNleebuOWvuei3r+W+hOS4jeW4piBxdWVyeSDml7bluKbkuIrkuLvmuIXljZXml7bmlYggc2lnbgogICAgICAgICAgICBjaGlsZCArPSAiPyIgKyB1LnNwbGl0KCI/IiwgMSlbMV0KICAgICAgICByZXR1cm4gY2hpbGQKCiAgICBkZWYgcGxheShzZWxmLCBmaWQsIGxpbmtfaWQsIGNvZGU9Tm9uZSwgdGltZW91dD0yNSk6CiAgICAgICAgIiIi5Y+WIG0zdTgg5pKt5pS+55u06ZO+77yIcHJlc2VudFVSTO+8ie+8jOW8uuWItuacgOmrmOeUu+i0qOWtkOa4heWNlSIiIgogICAgICAgIG9rLCBkID0gc2VsZi5fY29udGVudChsaW5rX2lkLCBmaWQsIHRpbWVvdXQ9dGltZW91dCkKICAgICAgICBpZiBub3Qgb2sgb3Igbm90IHNlbGYuX29rKGQpOgogICAgICAgICAgICByZXR1cm4geyJwYXJzZSI6IDAsICJtc2ciOiAi56e75Yqo5LqR55uY55u06ZO+6I635Y+W5aSx6LSl77yI5YiG5Lqr5Y+v6IO95bey5aSx5pWI77yJIn0KICAgICAgICBjaSA9IChkLmdldCgiZGF0YSIpIG9yIHt9KS5nZXQoImNvbnRlbnRJbmZvIikgb3Ige30KICAgICAgICB1cmwgPSBjaS5nZXQoInByZXNlbnRIVVJMIikgb3IgY2kuZ2V0KCJwcmVzZW50VVJMIikgb3IgY2kuZ2V0KCJwcmVzZW50TFVSTCIpCiAgICAgICAgaWYgbm90IHVybDoKICAgICAgICAgICAgcmV0dXJuIHsicGFyc2UiOiAwLCAibXNnIjogIuenu+WKqOS6keebmOacqui/lOWbnuaSreaUvuWcsOWdgO+8iOWPr+iDvemdnuinhumikeaIlumcgOeZu+W9le+8iSJ9CiAgICAgICAgdXJsID0gc2VsZi5fZm9yY2VfaHEodXJsKQogICAgICAgIHJldHVybiB7InBhcnNlIjogMCwgInVybCI6IHVybCwgImhlYWRlciI6IHsiVXNlci1BZ2VudCI6IHNlbGYuX0hFQURFUlNbIlVzZXItQWdlbnQiXX19CgoKIyA9PT09PT09PT09PT09PT09PT09PT0g5paw5aKe5q6157uT5p2fID09PT09PT09PT09PT09PT09PT09PQoKCiMgLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tCiMg56uZ54K56YWN572u77yIMTgg56uZ77yM6ZWc5YOP5p2l6IeqIGphciDphY3nva7vvIkKIyAtLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0KU0lURVMgPSBbCiAgICB7ImlkIjogIueOqeWBtiIsICAibmFtZSI6ICLnjqnlgbYiLCAidHlwZSI6ICJ3b2dnIiwKICAgICAic2l0ZSI6IFsiaHR0cHM6Ly93d3cud29nZy5uZXQiLCAiaHR0cHM6Ly93b2dnLnh4b29vLmNmIiwgImh0dHBzOi8vd29nZ3Bhbi54eG9vby5jZiJdfSwKICAgIHsiaWQiOiAi5pyo5YG2IiwgICJuYW1lIjogIuacqOWBtiIsICJ0eXBlIjogIndlYnNoYXJlIiwKICAgICAic2l0ZSI6IFsiaHR0cHM6Ly8xMjMuNjY2MjkxLnh5eiIsICJodHRwczovLzY2Ni42NjYyOTEueHl6IiwKICAgICAgICAgICAgICAiaHR0cHM6Ly93d3cubXVvdS5zaXRlIiwgImh0dHBzOi8vd3d3Lm11b3UuYXNpYSJdfSwKICAgIHsiaWQiOiAi5aSa5aSaIiwgICJuYW1lIjogIuWkmuWkmiIsICJ0eXBlIjogIndlYnNoYXJlIiwKICAgICAic2l0ZSI6IFsiaHR0cHM6Ly90di55eWRzeXMudG9wIiwgImh0dHBzOi8vdHYueXlkc3lzLmNjIiwgImh0dHBzOi8vdHYuMjE0NTIxLnh5eiJdfSwKICAgIHsiaWQiOiAi5qyn5q2MIiwgICJuYW1lIjogIuasp+atjCIsICJ0eXBlIjogIndlYnNoYXJlIiwKICAgICAic2l0ZSI6IFsiaHR0cHM6Ly93b29nLm54b2cuZXUub3JnIiwgImh0dHBzOi8vd29vZy5ueG9nLmZ1biIsICJodHRwczovL3dvb2cuNDMwNTIwLnh5eiJdfSwKICAgIHsiaWQiOiAi5LqM5bCPIiwgICJuYW1lIjogIuS6jOWwjyIsICJ0eXBlIjogIndlYnNoYXJlIiwKICAgICAic2l0ZSI6IFsiaHR0cHM6Ly93d3cuMnhpYW9wYW4udG9wIiwgImh0dHBzOi8vMnhpYW9wYW4udG9wIiwKICAgICAgICAgICAgICAiaHR0cHM6Ly93d3cuZXJ4aWFvemhhbi50b3AiLCAiaHR0cHM6Ly93d3cuMnhpYW96aGFuLnRvcCIsICJodHRwczovL3dleHdwLmNjIl19LAogICAgeyJpZCI6ICLomY7mlpEiLCAgIm5hbWUiOiAi6JmO5paRIiwgInR5cGUiOiAid2Vic2hhcmUiLCAic2l0ZSI6IFsiaHR0cDovLzM4Ljc2LjE5Ny4xNzI6MTY5NjkiXX0sCiAgICB7ImlkIjogIuW/q+aYoCIsICAibmFtZSI6ICLlv6vmmKAiLCAidHlwZSI6ICJ3ZWJzaGFyZSIsICJzaXRlIjogWyJodHRwOi8vMzguNzYuMTk3LjE3MjoxMjUyMSJdfSwKICAgIHsiaWQiOiAi6Iqx5Y23IiwgICJuYW1lIjogIuiKseWNtyIsICJ0eXBlIjogIndlYnNoYXJlIiwgInNpdGUiOiBbImh0dHBzOi8vd3d3LmhqemhlbmNhaS50b3AiXX0sCiAgICB7ImlkIjogIuWNoeWNoSIsICAibmFtZSI6ICLljaHljaEiLCAidHlwZSI6ICJra3BhbiIsICJzaXRlIjogWyJodHRwczovL3d3dy5ra3BhbnMuY29tIl19LAogICAgeyJpZCI6ICLljbPliLsiLCAgIm5hbWUiOiAi5Y2z5Yi7IiwgInR5cGUiOiAiamlrZSIsICJzaXRlIjogWyJodHRwczovL2FwaS51dXVrYS5jb20iXX0sCiAgICAjIDRreGMuY29tIOW3suWPquWBmui3s+i9rOWvvOiIqumhte+8jOecn+WunuS5puW6k+WcqCA0a3puLmNvbe+8iDIwMjYtMTIg5a6e5rWLIC9ib29rcy96dWl4aW4g5Ye6IDEwMCDmnKzkuabvvIkKICAgIHsiaWQiOiAi5oyH5Y2XIiwgICJuYW1lIjogIuaMh+WNlyIsICJ0eXBlIjogInpoaW5hbiIsICJzaXRlIjogWyJodHRwczovLzRrem4uY29tIiwgImh0dHBzOi8vNGt4Yy5jb20iXX0sCiAgICB7ImlkIjogIuWPjOaYnyIsICAibmFtZSI6ICLlj4zmmJ8iLCAidHlwZSI6ICJzaHVhbmd4aW5nIiwgInNpdGUiOiBbImh0dHBzOi8vMS5zdGFyMi5jbiJdfSwKICAgIHsiaWQiOiAi54ix55u8IiwgICJuYW1lIjogIueIseebvCIsICJ0eXBlIjogImFpcGFuIiwgInNpdGUiOiBbImh0dHBzOi8vd3d3LmFpcGFuLm1lIl19LAogICAgeyJpZCI6ICLop4Xnm5giLCAgIm5hbWUiOiAi6KeF55uYIiwgInR5cGUiOiAibWlwYW4iLCAic2l0ZSI6IFsiaHR0cHM6Ly93d3cubWlwYW4uc28iXX0sCiAgICB7ImlkIjogIui2o+ebmCIsICAibmFtZSI6ICLotqPnm5giLCAidHlwZSI6ICJxdXBhbiIsICJzaXRlIjogWyJodHRwczovL2IuZnVubGV0dS5jb20iXX0sCiAgICB7ImlkIjogIuebmOaQnCIsICAibmFtZSI6ICLnm5jmkJwiLCAidHlwZSI6ICJwYW5zb3UiLCAic2l0ZSI6IFsiaHR0cHM6Ly9wYW5zb3Uubm9pc2V3b3JrLmNuIl19LAogICAgeyJpZCI6ICLnm5jmkJwyIiwgIm5hbWUiOiAi55uY5pCcMiIsICJ0eXBlIjogInBhbnNvdSIsICJzaXRlIjogWyJodHRwczovL3NvLjI1MjAzNS54eXoiXX0sCiAgICB7ImlkIjogIuebmOaQnDMiLCAibmFtZSI6ICLnm5jmkJwzIiwgInR5cGUiOiAicGFuc291IiwgInNpdGUiOiBbImh0dHBzOi8vcGFuLmFpbGludXguZGUiXX0sCiAgICB7ImlkIjogIuWkp+ebmOaQnCIsICJuYW1lIjogIuWkp+ebmOaQnCIsICJ0eXBlIjogImRhcGFuc28iLCAic2l0ZSI6IFsiaHR0cHM6Ly9kYXBhbnNvLmNvbSJdfSwKICAgICMgPT09PT0g5paw5aKe77ya6JOd5aWPL+Wwj+mjnuacui/np7vliqjkupHnm5gg6ZO+5o6l6IGa5ZCI5pCc57Si56uZ77yIMjAyNi0xMSDlrp7mtYvlj6/orr/pl67vvIkgPT09PT0KICAgIHsiaWQiOiAi55qu5pCcIiwgICJuYW1lIjogIuearuaQnCIsICJ0eXBlIjogInBzb3UiLCAic2l0ZSI6IFsiaHR0cHM6Ly9wc291LmNjIl19LAogICAgeyJpZCI6ICLlsI/kupHmkJwiLCAibmFtZSI6ICLlsI/kupHmkJwiLCAidHlwZSI6ICJ5dW5zbyIsICJzaXRlIjogWyJodHRwczovL3d3dy55dW5zby5uZXQiXX0sCiAgICB7ImlkIjogIuiKseWbrSIsICJuYW1lIjogIuiKseWbrSIsICJ0eXBlIjogImdhcmRlbm1peCIsCiAgICAgInNpdGUiOiBbImh0dHBzOi8vYXBpLmFuaW1lcy5nYXJkZW4iXSwKICAgICAiZG1oeV9zaXRlIjogWyJodHRwczovL2RtaHkuZmFuYWNnLmNvbSIsICJodHRwczovL3NoYXJlLmRtaHkub3JnIl0sCiAgICAgInRpbWVvdXQiOiAxMiwgInJldHJ5IjogMSwKICAgICAiY2F0cyI6IFt7Im4iOiAi5YWo6YOoIiwgInYiOiAiYWxsIn0sIHsibiI6ICLliqjnlLsiLCAidiI6ICJnOuWKqOeUuyJ9LAogICAgICAgICAgICAgIHsibiI6ICLliaflnLrniYgiLCAidiI6ICJnOuWJp+WcuueJiCJ9LCB7Im4iOiAi5Ymn6ZuGIiwgInYiOiAiZzrliafpm4YifSwKICAgICAgICAgICAgICB7Im4iOiAi57u86Im6IiwgInYiOiAiZzrnu7zoiboifSwgeyJuIjogIumfs+S5kCIsICJ2IjogImc66Z+z5LmQIn0sCiAgICAgICAgICAgICAgeyJuIjogIua8q+eUuyIsICJ2IjogImc65ryr55S7In0sIHsibiI6ICLmuLjmiI8iLCAidiI6ICJnOua4uOaIjyJ9LAogICAgICAgICAgICAgIHsibiI6ICLnibnmkYQiLCAidiI6ICJnOueJueaRhCJ9LAogICAgICAgICAgICAgIHsibiI6ICLliqjmvKvCt+WKqOeUuyIsICJ2IjogImQ6MiJ9LCB7Im4iOiAi5Yqo5ryrwrfmvKvnlLsiLCAidiI6ICJkOjMifSwKICAgICAgICAgICAgICB7Im4iOiAi5Yqo5ryrwrfpn7PkuZAiLCAidiI6ICJkOjQifSwgeyJuIjogIuWKqOa8q8K35pel5YmnIiwgInYiOiAiZDo2In1dfSwKXQoKRklMVEVSU19XRUJTSEFSRSA9IHsKICAgICJjYXRlSWQiOiBbeyJuIjogIueUteW9sSIsICJ2IjogIjEifSwgeyJuIjogIuWJp+mbhiIsICJ2IjogIjIifSwgeyJuIjogIue7vOiJuiIsICJ2IjogIjMifSwKICAgICAgICAgICAgICAgeyJuIjogIuWKqOa8qyIsICJ2IjogIjQifSwgeyJuIjogIue6quW9leeJhyIsICJ2IjogIjUifSwgeyJuIjogIuefreWJpyIsICJ2IjogIjI2In1dLAogICAgImNsYXNzIjogW3sibiI6ICLlhajpg6giLCAidiI6ICIifSwgeyJuIjogIk5ldGZsaXgiLCAidiI6ICJOZXRmbGl4In0sCiAgICAgICAgICAgICAgeyJuIjogIuaDiuaCmiIsICJ2IjogIuaDiuaCmiJ9LCB7Im4iOiAi5oKs55aRIiwgInYiOiAi5oKs55aRIn0sIHsibiI6ICLliafmg4UiLCAidiI6ICLliafmg4UifSwKICAgICAgICAgICAgICB7Im4iOiAi54G+6Zq+IiwgInYiOiAi54G+6Zq+In0sIHsibiI6ICLlhpLpmakiLCAidiI6ICLlhpLpmakifSwgeyJuIjogIuWKqOS9nCIsICJ2IjogIuWKqOS9nCJ9LAogICAgICAgICAgICAgIHsibiI6ICLnp5HlubsiLCAidiI6ICLnp5HlubsifSwgeyJuIjogIuWWnOWJpyIsICJ2IjogIuWWnOWJpyJ9LCB7Im4iOiAi54ix5oOFIiwgInYiOiAi54ix5oOFIn0sCiAgICAgICAgICAgICAgeyJuIjogIuWlh+W5uyIsICJ2IjogIuWlh+W5uyJ9LCB7Im4iOiAi5oGQ5oCWIiwgInYiOiAi5oGQ5oCWIn0sIHsibiI6ICLmiJjkuokiLCAidiI6ICLmiJjkuokifSwKICAgICAgICAgICAgICB7Im4iOiAi54qv572qIiwgInYiOiAi54qv572qIn0sIHsibiI6ICLliqjnlLsiLCAidiI6ICLliqjnlLsifSwgeyJuIjogIuWPpOijhSIsICJ2IjogIuWPpOijhSJ9LAogICAgICAgICAgICAgIHsibiI6ICLmrabkvqAiLCAidiI6ICLmrabkvqAifSwgeyJuIjogIuadg+iwiyIsICJ2IjogIuadg+iwiyJ9LCB7Im4iOiAi5a625bqtIiwgInYiOiAi5a625bqtIn0sCiAgICAgICAgICAgICAgeyJuIjogIuWOhuWPsiIsICJ2IjogIuWOhuWPsiJ9LCB7Im4iOiAi5Lyg6K6wIiwgInYiOiAi5Lyg6K6wIn0sIHsibiI6ICLorabljKoiLCAidiI6ICLorabljKoifSwKICAgICAgICAgICAgICB7Im4iOiAi5rGf5rmWIiwgInYiOiAi5rGf5rmWIn0sIHsibiI6ICLogYzlnLoiLCAidiI6ICLogYzlnLoifSwgeyJuIjogIumfs+S5kCIsICJ2IjogIumfs+S5kCJ9LAogICAgICAgICAgICAgIHsibiI6ICLmrYzoiJ4iLCAidiI6ICLmrYzoiJ4ifSwgeyJuIjogIui/kOWKqCIsICJ2IjogIui/kOWKqCJ9LCB7Im4iOiAi5Yqx5b+XIiwgInYiOiAi5Yqx5b+XIn0sCiAgICAgICAgICAgICAgeyJuIjogIuWQjHhpbmciLCAidiI6ICLlkIx4aW5nIn0sIHsibiI6ICLmjaLouqsiLCAidiI6ICLmjaLouqsifV0sCiAgICAiYXJlYSI6IFt7Im4iOiAi5YWo6YOoIiwgInYiOiAiIn0sIHsibiI6ICLlpKfpmYYiLCAidiI6ICLlpKfpmYYifSwgeyJuIjogIummmea4ryIsICJ2IjogIummmea4ryJ9LAogICAgICAgICAgICAgeyJuIjogIuWPsOa5viIsICJ2IjogIuWPsOa5viJ9LCB7Im4iOiAi576O5Zu9IiwgInYiOiAi576O5Zu9In0sIHsibiI6ICLpn6nlm70iLCAidiI6ICLpn6nlm70ifSwKICAgICAgICAgICAgIHsibiI6ICLml6XmnKwiLCAidiI6ICLml6XmnKwifSwgeyJuIjogIuiLseWbvSIsICJ2IjogIuiLseWbvSJ9LCB7Im4iOiAi5rOw5Zu9IiwgInYiOiAi5rOw5Zu9In0sCiAgICAgICAgICAgICB7Im4iOiAi5rOV5Zu9IiwgInYiOiAi5rOV5Zu9In0sIHsibiI6ICLljbDluqYiLCAidiI6ICLljbDluqYifSwgeyJuIjogIuilv+ePreeJmSIsICJ2IjogIuilv+ePreeJmSJ9LAogICAgICAgICAgICAgeyJuIjogIuS/hOe9l+aWryIsICJ2IjogIuS/hOe9l+aWryJ9LCB7Im4iOiAi5Yqg5ou/5aSnIiwgInYiOiAi5Yqg5ou/5aSnIn0sCiAgICAgICAgICAgICB7Im4iOiAi5r6z5aSn5Yip5LqaIiwgInYiOiAi5r6z5aSn5Yip5LqaIn0sIHsibiI6ICLmhI/lpKfliKkiLCAidiI6ICLmhI/lpKfliKkifSwKICAgICAgICAgICAgIHsibiI6ICLlvrflm70iLCAidiI6ICLlvrflm70ifSwgeyJuIjogIuWFtuS7liIsICJ2IjogIuWFtuS7liJ9XSwKICAgICJ5ZWFyIjogW3sibiI6ICLlhajpg6giLCAidiI6ICIifV0gKyBbeyJuIjogc3RyKHkpLCAidiI6IHN0cih5KX0gZm9yIHkgaW4gcmFuZ2UoMjAyNiwgMTk5OSwgLTEpXSwKICAgICJieSI6IFt7Im4iOiAi5pyA5pawIiwgInYiOiAidGltZSJ9LCB7Im4iOiAi5pyA54OtIiwgInYiOiAiaGl0cyJ9LCB7Im4iOiAi6auY5YiG5aW96K+EIiwgInYiOiAic2NvcmUifV0sCn0KCkZJTFRFUlNfV09HRyA9IHsKICAgICJjYXRlSWQiOiBbeyJuIjogIueUteW9sSIsICJ2IjogIjEifSwgeyJuIjogIuWJp+mbhiIsICJ2IjogIjIifSwKICAgICAgICAgICAgICAgeyJuIjogIue7vOiJuiIsICJ2IjogIjMifSwgeyJuIjogIuWKqOa8qyIsICJ2IjogIjQifSwKICAgICAgICAgICAgICAgeyJuIjogIue6quW9leeJhyIsICJ2IjogIjUifSwgeyJuIjogIuefreWJpyIsICJ2IjogIjI2In1dLAogICAgImNsYXNzIjogW3sibiI6ICLlhajpg6giLCAidiI6ICIifSwgeyJuIjogIuWKqOS9nCIsICJ2IjogIuWKqOS9nCJ9LCB7Im4iOiAi5Zac5YmnIiwgInYiOiAi5Zac5YmnIn0sCiAgICAgICAgICAgICAgeyJuIjogIueIseaDhSIsICJ2IjogIueIseaDhSJ9LCB7Im4iOiAi56eR5bm7IiwgInYiOiAi56eR5bm7In0sIHsibiI6ICLmgZDmgJYiLCAidiI6ICLmgZDmgJYifSwKICAgICAgICAgICAgICB7Im4iOiAi5Ymn5oOFIiwgInYiOiAi5Ymn5oOFIn0sIHsibiI6ICLmiJjkuokiLCAidiI6ICLmiJjkuokifSwgeyJuIjogIuitpuWMqiIsICJ2IjogIuitpuWMqiJ9LAogICAgICAgICAgICAgIHsibiI6ICLniq/nvaoiLCAidiI6ICLniq/nvaoifSwgeyJuIjogIuWKqOeUuyIsICJ2IjogIuWKqOeUuyJ9LCB7Im4iOiAi5aWH5bm7IiwgInYiOiAi5aWH5bm7In0sCiAgICAgICAgICAgICAgeyJuIjogIuatpuS+oCIsICJ2IjogIuatpuS+oCJ9LCB7Im4iOiAi5YaS6ZmpIiwgInYiOiAi5YaS6ZmpIn0sIHsibiI6ICLmnqrmiJgiLCAidiI6ICLmnqrmiJgifSwKICAgICAgICAgICAgICB7Im4iOiAi5oKs55aRIiwgInYiOiAi5oKs55aRIn0sIHsibiI6ICLmg4rmgpoiLCAidiI6ICLmg4rmgpoifSwgeyJuIjogIue7j+WFuCIsICJ2IjogIue7j+WFuCJ9LAogICAgICAgICAgICAgIHsibiI6ICLpnZLmmKUiLCAidiI6ICLpnZLmmKUifSwgeyJuIjogIuaWh+iJuiIsICJ2IjogIuaWh+iJuiJ9LCB7Im4iOiAi5Y+k6KOFIiwgInYiOiAi5Y+k6KOFIn0sCiAgICAgICAgICAgICAgeyJuIjogIuWOhuWPsiIsICJ2IjogIuWOhuWPsiJ9LCB7Im4iOiAi6L+Q5YqoIiwgInYiOiAi6L+Q5YqoIn0sIHsibiI6ICLnuqrlvZXniYciLCAidiI6ICLnuqrlvZXniYcifV0sCiAgICAiYXJlYSI6IFt7Im4iOiAi5YWo6YOoIiwgInYiOiAiIn0sIHsibiI6ICLlpKfpmYYiLCAidiI6ICLlpKfpmYYifSwgeyJuIjogIummmea4ryIsICJ2IjogIummmea4ryJ9LAogICAgICAgICAgICAgeyJuIjogIuWPsOa5viIsICJ2IjogIuWPsOa5viJ9LCB7Im4iOiAi576O5Zu9IiwgInYiOiAi576O5Zu9In0sIHsibiI6ICLms5Xlm70iLCAidiI6ICLms5Xlm70ifSwKICAgICAgICAgICAgIHsibiI6ICLoi7Hlm70iLCAidiI6ICLoi7Hlm70ifSwgeyJuIjogIuaXpeacrCIsICJ2IjogIuaXpeacrCJ9LCB7Im4iOiAi6Z+p5Zu9IiwgInYiOiAi6Z+p5Zu9In0sCiAgICAgICAgICAgICB7Im4iOiAi5b635Zu9IiwgInYiOiAi5b635Zu9In0sIHsibiI6ICLms7Dlm70iLCAidiI6ICLms7Dlm70ifSwgeyJuIjogIuWNsOW6piIsICJ2IjogIuWNsOW6piJ9LAogICAgICAgICAgICAgeyJuIjogIuaEj+Wkp+WIqSIsICJ2IjogIuaEj+Wkp+WIqSJ9LCB7Im4iOiAi6KW/54+t54mZIiwgInYiOiAi6KW/54+t54mZIn0sCiAgICAgICAgICAgICB7Im4iOiAi5Yqg5ou/5aSnIiwgInYiOiAi5Yqg5ou/5aSnIn0sIHsibiI6ICLlhbbku5YiLCAidiI6ICLlhbbku5YifV0sCiAgICAieWVhciI6IFt7Im4iOiAi5YWo6YOoIiwgInYiOiAiIn1dICsgW3sibiI6IHN0cih5KSwgInYiOiBzdHIoeSl9IGZvciB5IGluIHJhbmdlKDIwMjYsIDE5OTksIC0xKV0sCiAgICAiYnkiOiBbeyJuIjogIuacgOaWsCIsICJ2IjogInRpbWUifSwgeyJuIjogIuacgOeDrSIsICJ2IjogImhpdHMifSwgeyJuIjogIumrmOWIhuWlveivhCIsICJ2IjogInNjb3JlIn1dLAp9CgoKIyAtLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0KIyDlkITnq5nngrnpgILphY3lmajvvIjovpPlhaUgc2l0ZSDphY3nva4gKyBzZXNzaW9u77yM6L6T5Ye657uf5LiA57uT5p6E77yJCiMgLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tCmRlZiBfYWJzKGJhc2UsIGhyZWYpOgogICAgaWYgbm90IGhyZWY6CiAgICAgICAgcmV0dXJuICIiCiAgICBpZiBocmVmLnN0YXJ0c3dpdGgoIi8vIik6CiAgICAgICAgcmV0dXJuICJodHRwczoiICsgaHJlZgogICAgaWYgaHJlZi5zdGFydHN3aXRoKCIvIik6CiAgICAgICAgcmV0dXJuIGJhc2UgKyBocmVmCiAgICBpZiBocmVmLnN0YXJ0c3dpdGgoImh0dHAiKToKICAgICAgICByZXR1cm4gaHJlZgogICAgcmV0dXJuIGJhc2UgKyAiLyIgKyBocmVmCgoKUExBWTJERVRBSUxfUkUgPSByZS5jb21waWxlKHIiLyg/OmluZGV4XC5waHAvKT92b2QvcGxheS9pZC8oXGQrKVteXCInXSoiKQoKCmRlZiBfdG9fZGV0YWlsX3VybCh1cmwpOgogICAgIiIi6Iu55p6cQ01TIOaSreaUvumhtemTvuaOpSDihpIg6K+m5oOF6aG16ZO+5o6lIiIiCiAgICBtID0gUExBWTJERVRBSUxfUkUuc2VhcmNoKHVybCBvciAiIikKICAgIGlmIG5vdCBtOgogICAgICAgIHJldHVybiB1cmwKICAgIGJhc2UgPSB1cmwuc3BsaXQoIi9pbmRleC5waHAiKVswXS5zcGxpdCgiL3ZvZC8iKVswXQogICAgcmV0dXJuIGYie2Jhc2V9L2luZGV4LnBocC92b2QvZGV0YWlsL2lkL3ttLmdyb3VwKDEpfS5odG1sIgoKCmRlZiBfZXh0cmFjdF9wYW5zKHRleHQpOgogICAgIiIi5LuO5Lu75oSPIEhUTUwvSlNPTiDmlofmnKzph4zmj5Dlj5bnvZHnm5jpk77mjqUg4oaSIHtwYW7lkI06IFt1cmwsLi4uXX0iIiIKICAgIGZvdW5kID0ge30KICAgIGZvciBuYW1lLCByeCBpbiBQQU5fUkVTOgogICAgICAgIGZvciBtIGluIHJ4LmZpbmRpdGVyKHRleHQgb3IgIiIpOgogICAgICAgICAgICB1ID0gbS5ncm91cCgwKS5yc3RyaXAoIlxcXCInLiw7KSIpCiAgICAgICAgICAgIGlmIHUgbm90IGluIGZvdW5kLnNldGRlZmF1bHQobmFtZSwgW10pOgogICAgICAgICAgICAgICAgZm91bmRbbmFtZV0uYXBwZW5kKHUpCiAgICByZXR1cm4gZm91bmQKCgojIC0tLS0tIOiLueaenENNUyDmqKHmnb/vvIh3ZWJzaGFyZSAvIHdvZ2fvvIkgLS0tLS0KZGVmIG1hY2Ntc19jYXRlZ29yaWVzKHNpdGUpOgogICAgaWYgc2l0ZVsidHlwZSJdID09ICJ3b2dnIjoKICAgICAgICByZXR1cm4gRklMVEVSU19XT0dHWyJjYXRlSWQiXQogICAgcmV0dXJuIEZJTFRFUlNfV0VCU0hBUkVbImNhdGVJZCJdCgoKIyDmoIflh4bliIbnsbsgaWQg4oaSIOWQjeensOWIq+WQje+8iOeUqOS6juWMuemFjeWQhOermeWvvOiIqumHjOeahOecn+WunuWIhuexu+WQje+8iQpDQVRfQUxJQVNFUyA9IHsKICAgICIxIjogICgi55S15b2xIiwgIuW9seeJhyIpLAogICAgIjIiOiAgKCLliafpm4YiLCAi55S16KeG5YmnIiwgIui/nue7reWJpyIpLAogICAgIjMiOiAgKCLnu7zoiboiLCAi5aix5LmQIiksCiAgICAiNCI6ICAoIuWKqOa8qyIsICLliqjnlLsiLCAi5Y2h6YCaIiksCiAgICAiNSI6ICAoIue6quW9leeJhyIsICLnuqrlvZUiKSwKICAgICIyNiI6ICgi55+t5YmnIiwgIuW+ruefreWJpyIpLAp9Cl9DQVRfU0tJUF9QUkVGSVggPSAoIuabtOWkmiIsICLlhajpg6giLCAi5p+l55yLIiwgIummlumhtSIpCgoKZGVmIHdlYnNoYXJlX3R5cGVfbWFwKHNpdGUpOgogICAgIiIi5oeS5o6i5rWLIHdlYnNoYXJlIOermeecn+WunuWIhuexu+ihqCB75qCH5YeGY2F0ZUlkOiDnnJ/lrp5pZH3jgIIKICAgIOWQhOiLueaenENNU+ermeWIhuexuyBpZCDmmK/lkI7lj7Doh6rphY3nmoTvvIzlhajkuI3kuIDmoLfvvIjlpoLmnKjlgbYg57u86Im6PTI5L+efreWJp+aXoO+8jOWkmuWkmiDnn63liac9NS/nuqrlvZU9MjDvvInjgIIKICAgIOi/lOWbniBOb25lPeaOoua1i+Wksei0pe+8iOmAgOWbnumdmeaAgeihqO+8ie+8m2RpY3Q95o6i5rWL5oiQ5Yqf77yI57y655qE5qCH5YeG5YiG57G7Peivpeermeayoeacie+8ieOAgiIiIgogICAgaWYgIl90eXBlbWFwIiBpbiBzaXRlOgogICAgICAgIHJldHVybiBzaXRlWyJfdHlwZW1hcCJdCiAgICB0bWFwID0gTm9uZQogICAgdHJ5OgogICAgICAgIF9lbnN1cmVfdXJsKHNpdGUpCiAgICAgICAgcGFpcnMgPSBbXQogICAgICAgIGZvciBwYXRoIGluICgiLyIsICIvaW5kZXgucGhwL3ZvZC9zaG93L2lkLzEuaHRtbCIpOgogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICBodG1sID0gaHR0cF9nZXQoc2l0ZVsic2Vzc2lvbiJdLCBzaXRlWyJ1cmwiXSArIHBhdGgsIHRpbWVvdXQ9OCkKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgICAgIGlmIEJlYXV0aWZ1bFNvdXAgaXMgbm90IE5vbmU6CiAgICAgICAgICAgICAgICBzb3VwID0gQmVhdXRpZnVsU291cChodG1sLCAiaHRtbC5wYXJzZXIiKQogICAgICAgICAgICAgICAgZm9yIGEgaW4gc291cC5zZWxlY3QoImFbaHJlZio9Jy92b2QvdHlwZS9pZC8nXSwgYVtocmVmKj0nL3ZvZC9zaG93L2lkLyddIik6CiAgICAgICAgICAgICAgICAgICAgbSA9IHJlLnNlYXJjaChyIi9pZC8oXGQrKSIsIGEuZ2V0KCJocmVmIiwgIiIpKQogICAgICAgICAgICAgICAgICAgIG5hbWUgPSAoYS5nZXQoInRpdGxlIikgb3IgYS5nZXRfdGV4dChzdHJpcD1UcnVlKSBvciAiIikuc3RyaXAoKQogICAgICAgICAgICAgICAgICAgIGlmIG0gYW5kIG5hbWU6CiAgICAgICAgICAgICAgICAgICAgICAgIHBhaXJzLmFwcGVuZCgobS5ncm91cCgxKSwgbmFtZSkpCiAgICAgICAgICAgIGVsc2U6CiAgICAgICAgICAgICAgICBmb3IgbSBpbiByZS5maW5kaXRlcihyJzxhW14+XSpocmVmPSJbXiJdKi92b2QvKD86dHlwZXxzaG93KS9pZC8oXGQrKVteIl0qIltePl0qPiguKj8pPC9hPicsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBodG1sLCByZS5TKToKICAgICAgICAgICAgICAgICAgICBuYW1lID0gcmUuc3ViKHIiPFtePl0rPiIsICIiLCBtLmdyb3VwKDIpKS5zdHJpcCgpCiAgICAgICAgICAgICAgICAgICAgaWYgbmFtZToKICAgICAgICAgICAgICAgICAgICAgICAgcGFpcnMuYXBwZW5kKChtLmdyb3VwKDEpLCBuYW1lKSkKICAgICAgICAgICAgaWYgcGFpcnM6CiAgICAgICAgICAgICAgICBicmVhawogICAgICAgIGNsZWFuLCBzZWVuID0gW10sIHNldCgpCiAgICAgICAgZm9yIHJpZCwgbmFtZSBpbiBwYWlyczoKICAgICAgICAgICAgbmFtZSA9IG5hbWUucmVwbGFjZSgiXHhhMCIsICIiKS5yZXBsYWNlKCImbmJzcDsiLCAiIikuc3RyaXAoKQogICAgICAgICAgICBpZiBub3QgbmFtZSBvciBuYW1lLnN0YXJ0c3dpdGgoX0NBVF9TS0lQX1BSRUZJWCkgb3IgKHJpZCwgbmFtZSkgaW4gc2VlbjoKICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgICAgIHNlZW4uYWRkKChyaWQsIG5hbWUpKQogICAgICAgICAgICBjbGVhbi5hcHBlbmQoKHJpZCwgbmFtZSkpCiAgICAgICAgaWYgY2xlYW46CiAgICAgICAgICAgIHRtYXAgPSB7fQogICAgICAgICAgICBmb3Igc3RkLCBhbGlhc2VzIGluIENBVF9BTElBU0VTLml0ZW1zKCk6CiAgICAgICAgICAgICAgICBmb3IgcmlkLCBuYW1lIGluIGNsZWFuOiAgIyDpobXpnaLpobrluo/vvIzpppbkuKrlkb3kuK3kvJjlhYgKICAgICAgICAgICAgICAgICAgICBpZiBhbnkoYSBpbiBuYW1lIGZvciBhIGluIGFsaWFzZXMpOgogICAgICAgICAgICAgICAgICAgICAgICB0bWFwLnNldGRlZmF1bHQoc3RkLCByaWQpCiAgICAgICAgICAgICAgICAgICAgICAgIGJyZWFrCiAgICAgICAgICAgIGlmIG5vdCB0bWFwOgogICAgICAgICAgICAgICAgIyDliIbnsbvlkI3ooqvmt7fmt4bvvIjomY7mlpHnmoTpo47oirHpm6rmnIggLyDlv6vmmKDnmoTmooXlhbDnq7noj4rvvInvvJrmjInmg6/kvosgMS8yLzMvND3nlLXlvbEv5Ymn6ZuGL+e7vOiJui/liqjmvKsKICAgICAgICAgICAgICAgIGlkcyA9IHtyaWQgZm9yIHJpZCwgXyBpbiBjbGVhbn0KICAgICAgICAgICAgICAgIGlmIHsiMSIsICIyIiwgIjMiLCAiNCJ9IDw9IGlkczoKICAgICAgICAgICAgICAgICAgICB0bWFwID0geyIxIjogIjEiLCAiMiI6ICIyIiwgIjMiOiAiMyIsICI0IjogIjQifQogICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICB0bWFwID0gTm9uZQogICAgc2l0ZVsiX3R5cGVtYXAiXSA9IHRtYXAKICAgIHJldHVybiB0bWFwCgoKZGVmIHJlc29sdmVfd2Vic2hhcmVfY2F0KHNpdGUsIHN0ZF9pZCk6CiAgICAiIiLmoIflh4bliIbnsbsgaWQg4oaSIOivpeermeecn+WuniBpZO+8m05vbmUg6KGo56S66K+l56uZ5peg5q2k5YiG57G777yI5a6B57y65q+L6ZSZ77yM5LiN5YaN6ZSZ5pi+77yJIiIiCiAgICB0bWFwID0gd2Vic2hhcmVfdHlwZV9tYXAoc2l0ZSkKICAgIGlmIHRtYXAgaXMgTm9uZToKICAgICAgICByZXR1cm4gc3RyKHN0ZF9pZCkgICMg5o6i5rWL5aSx6LSl77yM6YCA5Zue5pen6KGM5Li6CiAgICByZXR1cm4gdG1hcC5nZXQoc3RyKHN0ZF9pZCkpCgoKIyDnjqnlgbbvvIh3b2dn77yJ55yf5a6e5YiG57G75oeS5o6i5rWL77yadm9kc2hvdyDot6/nlLHopoHmlbDlrZcgaWTvvIzlkITmnJ/mqKHmnb8gaWQg5ryC56e75Lil6YeNCiMg77yI57u86Im6IDMvNC8yOOOAgeWKqOa8qyAyNC8zIOmDveWHuueOsOi/h++8ie+8jOi/kOihjOaXtuivu+mmlumhteWvvOiIquacgOeos++8m+Wksei0pemAgOWbnuWGhee9ruaYoOWwhOOAggpXT0dHX0ZBTExCQUNLX01BUCA9IHsiMSI6ICIxIiwgIjIiOiAiMiIsICIzIjogIjQiLCAiNCI6ICIzIiwgIjI2IjogIjYifQoKZGVmIHdvZ2dfdHlwZV9tYXAoc2l0ZSk6CiAgICAiIiLmh5LmjqLmtYsgd29nZyDnq5npppbpobXlr7zoiKrnmoTnnJ/lrp7liIbnsbsgaWTvvJvmiJDlip8gZGljdCAvIOWksei0pSBOb25l44CCIiIiCiAgICBpZiAiX3dvZ2dtYXAiIGluIHNpdGU6CiAgICAgICAgcmV0dXJuIHNpdGVbIl93b2dnbWFwIl0KICAgIHRtYXAgPSBOb25lCiAgICB0cnk6CiAgICAgICAgX2Vuc3VyZV91cmwoc2l0ZSkKICAgICAgICBodG1sID0gaHR0cF9nZXQoc2l0ZVsic2Vzc2lvbiJdLCBzaXRlWyJ1cmwiXSArICIvIiwgdGltZW91dD04KQogICAgICAgIHBhaXJzID0gW10KICAgICAgICBpZiBodG1sOgogICAgICAgICAgICBpZiBCZWF1dGlmdWxTb3VwIGlzIG5vdCBOb25lOgogICAgICAgICAgICAgICAgc291cCA9IEJlYXV0aWZ1bFNvdXAoaHRtbCwgImh0bWwucGFyc2VyIikKICAgICAgICAgICAgICAgIGZvciBhIGluIHNvdXAuc2VsZWN0KCJhW2hyZWZdIik6CiAgICAgICAgICAgICAgICAgICAgaHJlZiA9IGEuZ2V0KCJocmVmIiwgIiIpIG9yICIiCiAgICAgICAgICAgICAgICAgICAgbSA9IHJlLnNlYXJjaChyInZvZHNob3cvKFxkKykiLCBocmVmKSBvciByZS5zZWFyY2gociIvdm9kL3Nob3cvaWQvKFxkKykiLCBocmVmKQogICAgICAgICAgICAgICAgICAgIGlmIG5vdCBtOgogICAgICAgICAgICAgICAgICAgICAgICBjb250aW51ZQogICAgICAgICAgICAgICAgICAgIG5hbWUgPSAoYS5nZXQoInRpdGxlIikgb3IgYS5nZXRfdGV4dChzdHJpcD1UcnVlKSBvciAiIikuc3RyaXAoKQogICAgICAgICAgICAgICAgICAgIGlmIG5vdCBuYW1lOgogICAgICAgICAgICAgICAgICAgICAgICBpbWcgPSBhLnNlbGVjdF9vbmUoImltZyIpCiAgICAgICAgICAgICAgICAgICAgICAgIGlmIGltZyBpcyBub3QgTm9uZToKICAgICAgICAgICAgICAgICAgICAgICAgICAgIG5hbWUgPSAoaW1nLmdldCgiYWx0Iikgb3IgIiIpLnN0cmlwKCkKICAgICAgICAgICAgICAgICAgICBpZiBuYW1lOgogICAgICAgICAgICAgICAgICAgICAgICBwYWlycy5hcHBlbmQoKG0uZ3JvdXAoMSksIG5hbWUpKQogICAgICAgICAgICBlbHNlOgogICAgICAgICAgICAgICAgZm9yIG0gaW4gcmUuZmluZGl0ZXIoCiAgICAgICAgICAgICAgICAgICAgICAgIHInPGFbXj5dKmhyZWY9IlteIl0qPyg/OnZvZHNob3cvKFxkKyl8L3ZvZC9zaG93L2lkLyhcZCspKVteIl0qIltePl0qPiguKj8pPC9hPicsCiAgICAgICAgICAgICAgICAgICAgICAgIGh0bWwsIHJlLlMpOgogICAgICAgICAgICAgICAgICAgIGcgPSBtLmdyb3VwKDEpIG9yIG0uZ3JvdXAoMikKICAgICAgICAgICAgICAgICAgICBuYW1lID0gcmUuc3ViKHIiPFtePl0rPiIsICIiLCBtLmdyb3VwKDMpKS5zdHJpcCgpCiAgICAgICAgICAgICAgICAgICAgaWYgZyBhbmQgbmFtZToKICAgICAgICAgICAgICAgICAgICAgICAgcGFpcnMuYXBwZW5kKChnLCBuYW1lKSkKICAgICAgICBjbGVhbiwgc2VlbiA9IFtdLCBzZXQoKQogICAgICAgIGZvciByaWQsIG5hbWUgaW4gcGFpcnM6CiAgICAgICAgICAgIG5hbWUgPSBuYW1lLnJlcGxhY2UoIlx4YTAiLCAiIikucmVwbGFjZSgiJm5ic3A7IiwgIiIpLnN0cmlwKCkKICAgICAgICAgICAgaWYgbm90IG5hbWUgb3IgbmFtZS5zdGFydHN3aXRoKF9DQVRfU0tJUF9QUkVGSVgpIG9yIChyaWQsIG5hbWUpIGluIHNlZW46CiAgICAgICAgICAgICAgICBjb250aW51ZQogICAgICAgICAgICBzZWVuLmFkZCgocmlkLCBuYW1lKSkKICAgICAgICAgICAgY2xlYW4uYXBwZW5kKChyaWQsIG5hbWUpKQogICAgICAgIGlmIGNsZWFuOgogICAgICAgICAgICB0bWFwID0ge30KICAgICAgICAgICAgZm9yIHN0ZCwgYWxpYXNlcyBpbiBDQVRfQUxJQVNFUy5pdGVtcygpOgogICAgICAgICAgICAgICAgZm9yIHJpZCwgbmFtZSBpbiBjbGVhbjoKICAgICAgICAgICAgICAgICAgICBpZiBhbnkoYSBpbiBuYW1lIGZvciBhIGluIGFsaWFzZXMpOgogICAgICAgICAgICAgICAgICAgICAgICB0bWFwLnNldGRlZmF1bHQoc3RkLCByaWQpCiAgICAgICAgICAgICAgICAgICAgICAgIGJyZWFrCiAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgIHRtYXAgPSBOb25lCiAgICBzaXRlWyJfd29nZ21hcCJdID0gdG1hcAogICAgcmV0dXJuIHRtYXAKCgpkZWYgcmVzb2x2ZV93b2dnX2NhdChzaXRlLCBzdGRfaWQpOgogICAgIiIi5qCH5YeG5YiG57G7IGlkIOKGkiB3b2dnIOecn+WuniBpZO+8m05vbmUgPSDnjqnlgbbmsqHmnInor6XliIbnsbsiIiIKICAgIHRtYXAgPSB3b2dnX3R5cGVfbWFwKHNpdGUpCiAgICBpZiB0bWFwIGlzIE5vbmU6CiAgICAgICAgdG1hcCA9IFdPR0dfRkFMTEJBQ0tfTUFQCiAgICByZXR1cm4gdG1hcC5nZXQoc3RyKHN0ZF9pZCkpCgoKCmRlZiBtYWNjbXNfY2F0ZWdvcnlfdXJsKHNpdGUsIGNhdF9pZCwgcGcsIGV4dGVuZCwgaW5kZXhfcGhwPUZhbHNlKToKICAgIGV4dGVuZCA9IGV4dGVuZCBvciB7fQogICAgY2xzID0gcXVvdGUoZXh0ZW5kLmdldCgiY2xhc3MiLCAiIikgb3IgIiIpCiAgICBhcmVhID0gcXVvdGUoZXh0ZW5kLmdldCgiYXJlYSIsICIiKSBvciAiIikKICAgIHllYXIgPSBleHRlbmQuZ2V0KCJ5ZWFyIiwgIiIpIG9yICIiCiAgICBieSA9IGV4dGVuZC5nZXQoImJ5IiwgIiIpIG9yICIiCiAgICBpZiBzaXRlWyJ0eXBlIl0gPT0gIndvZ2ciOgogICAgICAgICMg5qCH5YeGIHZvZHNob3cg5L2N5bqP77yaaWQtYXJlYS1ieS1jbGFzcy1sYW5nLWxldHRlci1sZXZlbC1wYWdlLXllYXIKICAgICAgICBwcmUgPSAiL2luZGV4LnBocCIgaWYgaW5kZXhfcGhwIGVsc2UgIiIKICAgICAgICByZXR1cm4gZiJ7c2l0ZVsndXJsJ119e3ByZX0vdm9kc2hvdy97Y2F0X2lkfS17YXJlYX0te2J5fS17Y2xzfS0tLS0te3BnfS0tLXt5ZWFyfS5odG1sIgogICAgaWYgY2xzIG9yIGFyZWEgb3IgeWVhciBvciBieToKICAgICAgICAjIOiLueaenENNUyDlkb3lkI3mrrXot6/nlLHvvIznqbrmrrXnnIHnlaXvvIjlrp7mtYvmnInmlYjvvInvvIzop4TojIPpobrluo8gYXJlYS9ieS9jbGFzcy9pZC9wYWdlL3llYXIKICAgICAgICB1ID0gZiJ7c2l0ZVsndXJsJ119L2luZGV4LnBocC92b2Qvc2hvdyIKICAgICAgICBpZiBhcmVhOgogICAgICAgICAgICB1ICs9IGYiL2FyZWEve2FyZWF9IgogICAgICAgIGlmIGJ5OgogICAgICAgICAgICB1ICs9IGYiL2J5L3tieX0iCiAgICAgICAgaWYgY2xzOgogICAgICAgICAgICB1ICs9IGYiL2NsYXNzL3tjbHN9IgogICAgICAgIHUgKz0gZiIvaWQve2NhdF9pZH0vcGFnZS97cGd9IgogICAgICAgIGlmIHllYXI6CiAgICAgICAgICAgIHUgKz0gZiIveWVhci97eWVhcn0iCiAgICAgICAgcmV0dXJuIHUgKyAiLmh0bWwiCiAgICByZXR1cm4gZiJ7c2l0ZVsndXJsJ119L2luZGV4LnBocC92b2Qvc2hvdy9pZC97Y2F0X2lkfS9wYWdlL3twZ30uaHRtbCIKCgpkZWYgbWFjY21zX3BhcnNlX2xpc3Qoc2l0ZSwgaHRtbCk6CiAgICBpZiBCZWF1dGlmdWxTb3VwIGlzIE5vbmU6CiAgICAgICAgcmV0dXJuIFtdCiAgICBzb3VwID0gQmVhdXRpZnVsU291cChodG1sLCAiaHRtbC5wYXJzZXIiKQogICAgdm9kcyA9IFtdCiAgICBmb3IgaXRlbSBpbiBzb3VwLnNlbGVjdCgiLm1vZHVsZS1pdGVtIik6CiAgICAgICAgbGluayA9IGl0ZW0uc2VsZWN0X29uZSgiLm1vZHVsZS1pdGVtLXBpYyBhIikgb3IgaXRlbS5zZWxlY3Rfb25lKCJhIikKICAgICAgICBpZiBsaW5rIGlzIE5vbmUgYW5kIGl0ZW0ubmFtZSA9PSAiYSIgYW5kIGl0ZW0uZ2V0KCJocmVmIik6CiAgICAgICAgICAgIGxpbmsgPSBpdGVtICAjIOiKseWNt+etieaooeadv++8mi5tb2R1bGUtaXRlbSDnm7TmjqXmjILlnKggPGE+IOS4igogICAgICAgIHRpdGxlID0gaXRlbS5zZWxlY3Rfb25lKCIubW9kdWxlLWl0ZW0tdGl0bGUiKSBvciBpdGVtLnNlbGVjdF9vbmUoIi5tb2R1bGUtcG9zdGVyLWl0ZW0tdGl0bGUiKQogICAgICAgIHBpYyA9IGl0ZW0uc2VsZWN0X29uZSgiLm1vZHVsZS1pdGVtLXBpYyBpbWciKSBvciBpdGVtLnNlbGVjdF9vbmUoImltZyIpCiAgICAgICAgcmVtYXJrID0gaXRlbS5zZWxlY3Rfb25lKCIubW9kdWxlLWl0ZW0tdGV4dCIpIG9yIGl0ZW0uc2VsZWN0X29uZSgiLm1vZHVsZS1pdGVtLW5vdGUiKQogICAgICAgIGlmIGxpbmsgYW5kICh0aXRsZSBvciBsaW5rLmdldCgidGl0bGUiKSk6CiAgICAgICAgICAgIHZvZHMuYXBwZW5kKHsKICAgICAgICAgICAgICAgICJ2b2RfaWQiOiBfdG9fZGV0YWlsX3VybChfYWJzKHNpdGVbInVybCJdLCBsaW5rLmdldCgiaHJlZiIsICIiKSkpLAogICAgICAgICAgICAgICAgInZvZF9uYW1lIjogKHRpdGxlLmdldF90ZXh0KHN0cmlwPVRydWUpIGlmIHRpdGxlIGVsc2UgIiIpIG9yIGxpbmsuZ2V0KCJ0aXRsZSIsICIiKSwKICAgICAgICAgICAgICAgICJ2b2RfcGljIjogKHBpYy5nZXQoImRhdGEtc3JjIikgb3IgcGljLmdldCgiZGF0YS1vcmlnaW5hbCIpIG9yIHBpYy5nZXQoInNyYyIpKSBpZiBwaWMgZWxzZSAiIiwKICAgICAgICAgICAgICAgICJ2b2RfcmVtYXJrcyI6IHJlbWFyay5nZXRfdGV4dChzdHJpcD1UcnVlKSBpZiByZW1hcmsgZWxzZSAiIiwKICAgICAgICAgICAgfSkKICAgIGlmIG5vdCB2b2RzOiAgIyB3b2dnIOW4g+WxgOW3ruW8guWFnOW6lQogICAgICAgIGZvciBpdGVtIGluIHNvdXAuc2VsZWN0KCIubW9kdWxlLWNhcmQtaXRlbSwgLm1vZHVsZS1zZWFyY2gtaXRlbSwgLm1vZHVsZS1pdGVtcyAubW9kdWxlLWl0ZW0iKToKICAgICAgICAgICAgbGluayA9IGl0ZW0uc2VsZWN0X29uZSgiYSIpCiAgICAgICAgICAgIHBpYyA9IGl0ZW0uc2VsZWN0X29uZSgiaW1nIikKICAgICAgICAgICAgaWYgbGluayBhbmQgbGluay5nZXQoImhyZWYiKToKICAgICAgICAgICAgICAgIG5hbWUgPSBsaW5rLmdldCgidGl0bGUiKSBvciAocGljLmdldCgiYWx0IikgaWYgcGljIGVsc2UgIiIpIG9yIGxpbmsuZ2V0X3RleHQoc3RyaXA9VHJ1ZSkKICAgICAgICAgICAgICAgIHZvZHMuYXBwZW5kKHsidm9kX2lkIjogX3RvX2RldGFpbF91cmwoX2FicyhzaXRlWyJ1cmwiXSwgbGlua1siaHJlZiJdKSksCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgInZvZF9uYW1lIjogbmFtZSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAidm9kX3BpYyI6IChwaWMuZ2V0KCJkYXRhLXNyYyIpIG9yIHBpYy5nZXQoInNyYyIpKSBpZiBwaWMgZWxzZSAiIiwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAidm9kX3JlbWFya3MiOiAiIn0pCiAgICByZXR1cm4gdm9kcwoKCmRlZiBtYWNjbXNfY2F0ZWdvcnkoc2l0ZSwgdGlkLCBwZywgZXh0ZW5kKToKICAgIGNhdF9pZCA9IChleHRlbmQgb3Ige30pLmdldCgiY2F0ZUlkIikgb3IgbWFjY21zX2NhdGVnb3JpZXMoc2l0ZSlbMF1bInYiXQogICAgaWYgc2l0ZVsidHlwZSJdID09ICJ3ZWJzaGFyZSI6CiAgICAgICAgY2F0X2lkID0gcmVzb2x2ZV93ZWJzaGFyZV9jYXQoc2l0ZSwgY2F0X2lkKQogICAgICAgIGlmIGNhdF9pZCBpcyBOb25lOgogICAgICAgICAgICByZXR1cm4gW10gICMg6K+l56uZ5rKh5pyJ6L+Z5Liq5YiG57G777yI5aaC5pyo5YG25peg55+t5Ymn77yJ77yM5LiN5YaN6ZSZ5pi+5YW25LuW5YaF5a65CiAgICBlbGlmIHNpdGVbInR5cGUiXSA9PSAid29nZyI6CiAgICAgICAgY2F0X2lkID0gcmVzb2x2ZV93b2dnX2NhdChzaXRlLCBjYXRfaWQpCiAgICAgICAgaWYgY2F0X2lkIGlzIE5vbmU6CiAgICAgICAgICAgIHJldHVybiBbXSAgIyDnjqnlgbbml6DmraTliIbnsbvvvIjmjqLmtYvlpLHotKXpgIDlhoXnva7mmKDlsITvvIznvLo95peg77yM5a6B57y65q+L6ZSZ77yJCiAgICBodG1sID0gaHR0cF9nZXQoc2l0ZVsic2Vzc2lvbiJdLCBtYWNjbXNfY2F0ZWdvcnlfdXJsKHNpdGUsIGNhdF9pZCwgcGcsIGV4dGVuZCBvciB7fSkpCiAgICB2b2RzID0gbWFjY21zX3BhcnNlX2xpc3Qoc2l0ZSwgaHRtbCkKICAgIGlmIG5vdCB2b2RzIGFuZCBzaXRlWyJ0eXBlIl0gPT0gIndvZ2ciOgogICAgICAgICMg5qih5p2/6Lev55Sx5beu5byC5YWc5bqV77yaL3ZvZHNob3cvIOS4jeWHuuWNoeeJh+aXtuaNoiAvaW5kZXgucGhwL3ZvZHNob3cvIOWGjeivlQogICAgICAgIGh0bWwgPSBodHRwX2dldChzaXRlWyJzZXNzaW9uIl0sIG1hY2Ntc19jYXRlZ29yeV91cmwoc2l0ZSwgY2F0X2lkLCBwZywgZXh0ZW5kIG9yIHt9LCBpbmRleF9waHA9VHJ1ZSkpCiAgICAgICAgdm9kcyA9IG1hY2Ntc19wYXJzZV9saXN0KHNpdGUsIGh0bWwpCiAgICByZXR1cm4gdm9kcwoKCmRlZiBtYWNjbXNfc2VhcmNoKHNpdGUsIGtleSwgcGcpOgogICAgaWYgc2l0ZVsidHlwZSJdID09ICJ3b2dnIjoKICAgICAgICB1cmwgPSBmIntzaXRlWyd1cmwnXX0vdm9kc2VhcmNoLy0tLS0tLS0tLS0tLS0uaHRtbD93ZD17cXVvdGUoa2V5KX0mc3VibWl0PSIKICAgICAgICBodG1sID0gaHR0cF9nZXQoc2l0ZVsic2Vzc2lvbiJdLCB1cmwpCiAgICAgICAgcmV0dXJuIG1hY2Ntc19wYXJzZV9saXN0KHNpdGUsIGh0bWwpCiAgICB1cmwgPSBmIntzaXRlWyd1cmwnXX0vaW5kZXgucGhwL3ZvZC9zZWFyY2gvcGFnZS97cGd9L3dkL3txdW90ZShrZXkpfS5odG1sIgogICAgaHRtbCA9IGh0dHBfZ2V0KHNpdGVbInNlc3Npb24iXSwgdXJsKQogICAgaWYgQmVhdXRpZnVsU291cCBpcyBOb25lOgogICAgICAgIHJldHVybiBbXQogICAgc291cCA9IEJlYXV0aWZ1bFNvdXAoaHRtbCwgImh0bWwucGFyc2VyIikKICAgIHZvZHMgPSBbXQogICAgZm9yIGNhcmQgaW4gc291cC5zZWxlY3QoIi5tb2R1bGUtc2VhcmNoLWl0ZW0iKToKICAgICAgICBsaW5rID0gY2FyZC5zZWxlY3Rfb25lKCJhIikKICAgICAgICB0aXRsZSA9IGNhcmQuc2VsZWN0X29uZSgiaDMiKSBvciBjYXJkLnNlbGVjdF9vbmUoIi5tb2R1bGUtaXRlbS10aXRsZSIpCiAgICAgICAgcGljID0gY2FyZC5zZWxlY3Rfb25lKCJpbWciKQogICAgICAgIHJlbWFyayA9IGNhcmQuc2VsZWN0X29uZSgiLnZpZGVvLWluZm8tYXV4Iikgb3IgY2FyZC5zZWxlY3Rfb25lKCIubW9kdWxlLWl0ZW0tdGV4dCIpCiAgICAgICAgaWYgbGluayBhbmQgdGl0bGU6CiAgICAgICAgICAgIHZvZHMuYXBwZW5kKHsKICAgICAgICAgICAgICAgICJ2b2RfaWQiOiBfdG9fZGV0YWlsX3VybChfYWJzKHNpdGVbInVybCJdLCBsaW5rLmdldCgiaHJlZiIsICIiKSkpLAogICAgICAgICAgICAgICAgInZvZF9uYW1lIjogdGl0bGUuZ2V0X3RleHQoc3RyaXA9VHJ1ZSksCiAgICAgICAgICAgICAgICAidm9kX3BpYyI6IChwaWMuZ2V0KCJkYXRhLXNyYyIpIG9yIHBpYy5nZXQoInNyYyIpKSBpZiBwaWMgZWxzZSAiIiwKICAgICAgICAgICAgICAgICJ2b2RfcmVtYXJrcyI6IHJlbWFyay5nZXRfdGV4dChzdHJpcD1UcnVlKSBpZiByZW1hcmsgZWxzZSAiIiwKICAgICAgICAgICAgfSkKICAgIGlmIG5vdCB2b2RzOgogICAgICAgIHZvZHMgPSBtYWNjbXNfcGFyc2VfbGlzdChzaXRlLCBodG1sKQogICAgcmV0dXJuIHZvZHMKCgpkZWYgbWFjY21zX2RldGFpbF9wYW5zKHNpdGUsIGRldGFpbF91cmwpOgogICAgIiIi5LuO6K+m5oOF6aG15o+Q5Y+W5ZCE572R55uY5YiG5Lqr6ZO+5o6lIiIiCiAgICBodG1sID0gaHR0cF9nZXQoc2l0ZVsic2Vzc2lvbiJdLCBfdG9fZGV0YWlsX3VybChkZXRhaWxfdXJsKSwgdGltZW91dD0xMCkKICAgIGZvdW5kID0ge30KICAgIGlmIEJlYXV0aWZ1bFNvdXAgaXMgbm90IE5vbmU6CiAgICAgICAgc291cCA9IEJlYXV0aWZ1bFNvdXAoaHRtbCwgImh0bWwucGFyc2VyIikKICAgICAgICBmb3Igcm93IGluIHNvdXAuc2VsZWN0KCIubW9kdWxlLXJvdy10ZXh0Iik6CiAgICAgICAgICAgIGxpbmtfZWxlbSA9IHJvdy5zZWxlY3Rfb25lKCJbZGF0YS1jbGlwYm9hcmQtdGV4dF0iKQogICAgICAgICAgICBpZiBsaW5rX2VsZW06CiAgICAgICAgICAgICAgICB1cmwgPSBsaW5rX2VsZW0uZ2V0KCJkYXRhLWNsaXBib2FyZC10ZXh0IiwgIiIpCiAgICAgICAgICAgICAgICBmb3IgbmFtZSwgcnggaW4gUEFOX1JFUzoKICAgICAgICAgICAgICAgICAgICBpZiByeC5zZWFyY2godXJsKToKICAgICAgICAgICAgICAgICAgICAgICAgZm91bmQuc2V0ZGVmYXVsdChuYW1lLCBbXSkKICAgICAgICAgICAgICAgICAgICAgICAgaWYgdXJsIG5vdCBpbiBmb3VuZFtuYW1lXToKICAgICAgICAgICAgICAgICAgICAgICAgICAgIGZvdW5kW25hbWVdLmFwcGVuZCh1cmwpCiAgICBpZiBub3QgZm91bmQ6ICAjIOWFnOW6le+8muaVtOmhteato+WImQogICAgICAgIGZvdW5kID0gX2V4dHJhY3RfcGFucyhodG1sKQogICAgcmV0dXJuIGZvdW5kLCBodG1sCgoKIyAtLS0tLSDljaHljaHvvIhra3BhbnMgQVBJ77yJIC0tLS0tCmRlZiBra3Bhbl9zZWFyY2goc2l0ZSwga2V5LCBwZyk6CiAgICB1cmwgPSBmIntzaXRlWyd1cmwnXX0vYXBpL3Jlc291cmNlcy9wdWJsaWM/cGFnZT17cGd9JmxpbWl0PTI0JnNlYXJjaD17cXVvdGUoa2V5KX0iCiAgICBkYXRhID0ganNvbi5sb2FkcyhodHRwX2dldChzaXRlWyJzZXNzaW9uIl0sIHVybCkpCiAgICByZXR1cm4gW3sidm9kX2lkIjogZiJrazp7aXQuZ2V0KCdpZCcpfSIsCiAgICAgICAgICAgICAidm9kX25hbWUiOiBpdC5nZXQoImZpbGVfbmFtZSIsICIiKSwKICAgICAgICAgICAgICJ2b2RfcGljIjogIiIsCiAgICAgICAgICAgICAidm9kX3JlbWFya3MiOiBzdHIocm91bmQoKGl0LmdldCgiZmlsZV9zaXplIikgb3IgMCkgLyAxMDczNzQxODI0LCAxKSkgKyAiRyJ9CiAgICAgICAgICAgIGZvciBpdCBpbiAoZGF0YS5nZXQoImRhdGEiKSBvciBbXSldCgoKZGVmIGtrcGFuX2NhdGVnb3J5KHNpdGUsIHRpZCwgcGcsIGV4dGVuZCk6CiAgICB1cmwgPSBmIntzaXRlWyd1cmwnXX0vYXBpL3Jlc291cmNlcy9wdWJsaWM/cGFnZT17cGd9JmxpbWl0PTI0IgogICAgZGF0YSA9IGpzb24ubG9hZHMoaHR0cF9nZXQoc2l0ZVsic2Vzc2lvbiJdLCB1cmwpKQogICAgcmV0dXJuIFt7InZvZF9pZCI6IGYia2s6e2l0LmdldCgnaWQnKX0iLAogICAgICAgICAgICAgInZvZF9uYW1lIjogaXQuZ2V0KCJmaWxlX25hbWUiLCAiIiksCiAgICAgICAgICAgICAidm9kX3BpYyI6ICIiLAogICAgICAgICAgICAgInZvZF9yZW1hcmtzIjogKGl0LmdldCgiY3JlYXRlZF9hdCIpIG9yICIiKVs6MTBdfQogICAgICAgICAgICBmb3IgaXQgaW4gKGRhdGEuZ2V0KCJkYXRhIikgb3IgW10pXQoKCmRlZiBra3Bhbl9kZXRhaWwoc2l0ZSwgcmVhbF9pZCk6CiAgICByaWQgPSByZWFsX2lkLnNwbGl0KCI6IiwgMSlbLTFdCiAgICBkYXRhID0ganNvbi5sb2FkcyhodHRwX2dldChzaXRlWyJzZXNzaW9uIl0sIGYie3NpdGVbJ3VybCddfS9hcGkvcmVzb3VyY2VzL3B1YmxpYy97cmlkfSIpKQogICAgZCA9IGRhdGEuZ2V0KCJkYXRhIikgb3Ige30KICAgIHBhbnMgPSB7fQogICAgbGluayA9IGQuZ2V0KCJzaGFyZV9saW5rIiwgIiIpCiAgICBpZiBsaW5rOgogICAgICAgIGZvciBuYW1lLCByeCBpbiBQQU5fUkVTOgogICAgICAgICAgICBpZiByeC5zZWFyY2gobGluayk6CiAgICAgICAgICAgICAgICBwYW5zW25hbWVdID0gW2xpbmtdCiAgICBpZiBub3QgcGFuczoKICAgICAgICBwYW5zID0gX2V4dHJhY3RfcGFucyhqc29uLmR1bXBzKGQsIGVuc3VyZV9hc2NpaT1GYWxzZSkpCiAgICByZXR1cm4gcGFucywgZC5nZXQoImRlc2NyaXB0aW9uIiwgIiIpIG9yIGQuZ2V0KCJmaWxlX25hbWUiLCAiIikKCgojIC0tLS0tIOWNs+WIu++8iHV1dWthIEFQSe+8iSAtLS0tLQpfSktfU1RSSVBfUkUgPSByZS5jb21waWxlKHIiW1xzXC1fwrc677yaLO+8jC7jgIIh77yBP++8nydcIuKAnOKAneKAmOKAmSgp77yI77yJXFtcXeOAkOOAkeOAiuOAizw+XSsiKQoKCmRlZiBfamtfbm9ybShzKToKICAgICIiIuagh+mimC/lhbPplK7or43lvZLkuIDljJbvvJrljrvmoIfngrnnqbrnmb3ovazlsI/lhpnvvIznlKjkuo7nm7jlhbPmgKfmr5Tlr7kiIiIKICAgIHJldHVybiBfSktfU1RSSVBfUkUuc3ViKCIiLCBzdHIocyBvciAiIikpLmxvd2VyKCkKCgpkZWYgamlrZV9zZWFyY2goc2l0ZSwga2V5LCBwZyk6CiAgICAiIiLljbPliLvmkJzntKLjgIIKICAgIOKYhSDkuI3lh4bnmoTmoLnlm6DvvJpBUEkg5piv5YiG6K+N5qih57OK5Yy56YWN77yI5ZG95Lit5Lu75LiA6K+N5Y2z6L+U5Zue77yJ5LiU5oyJ5pu05paw5pe26Ze05o6S5bqP4oCU4oCUCiAgICAgIOaQnCLluobkvZnlubQi5pe2IuS9meW5tCLns7vnn63liacgc3BhbSDmjpLliY3vvIzlrozmlbTlkb3kuK3nmoTmraPniYfooqvln4vlnKjnrKwgNSDmnaHlvoDlkI7jgIIKICAgIOKYhSDkv67ms5XvvJpsaW1pdCDmj5DliLAgNTAg5oqK5YCZ6YCJ5Y+W5YWo77yM5a6i5oi356uv5oyJ55u45YWz5oCn6YeN5o6S4oCU4oCUCiAgICAgIOWujOaVtOWFs+mUruivje+8iOWOu+agh+eCueWQju+8ieaYr+agh+mimOWtkOS4sueahOaOkuacgOWJje+8iOWQjOWRveS4reaXtuefreagh+mimOabtOeyvuehruOAgemdoOWJje+8ie+8mwogICAgICDmnKrlrozmlbTlkb3kuK3nmoTmjInlhbPplK7or43mnIDplb/ov57nu63opobnm5bnjofmjpLvvIznn63liacgc3BhbSDoh6rnhLbmsonlupXjgIIiIiIKICAgIGRhdGEgPSBqc29uLmxvYWRzKGh0dHBfZ2V0KHNpdGVbInNlc3Npb24iXSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIGYie3NpdGVbJ3VybCddfS9hcGkvc2VhcmNoP2tleXdvcmQ9e3F1b3RlKGtleSl9JmxpbWl0PTUwIikpCiAgICBpdGVtcyA9ICgoZGF0YS5nZXQoImRhdGEiKSBvciB7fSkuZ2V0KCJpdGVtcyIpKSBvciBbXQogICAgdm9kcyA9IFt7InZvZF9pZCI6IGl0LmdldCgic291cmNlX2xpbmsiLCAiIiksCiAgICAgICAgICAgICAidm9kX25hbWUiOiByZS5zdWIociI8Lz9lbT4iLCAiIiwgaXQuZ2V0KCJ0aXRsZSIsICIiKSksCiAgICAgICAgICAgICAidm9kX3BpYyI6ICIiLAogICAgICAgICAgICAgInZvZF9yZW1hcmtzIjogaXQuZ2V0KCJ1cGRhdGVfdGltZSIsICIiKVs6MTZdfQogICAgICAgICAgICBmb3IgaXQgaW4gaXRlbXMgaWYgaXQuZ2V0KCJzb3VyY2VfbGluayIpXQogICAgZm9yIHYgaW4gdm9kczogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICMg5Ymn5ZCN5YWl57yT5a2Y77yM6K+m5oOF6aG15pi+56S655SoCiAgICAgICAgX2NhY2hlX2xpbmtfdGl0bGUodlsidm9kX2lkIl0sIHZbInZvZF9uYW1lIl0pCiAgICBrdyA9IF9qa19ub3JtKGtleSkKCiAgICBkZWYgc2NvcmUodik6CiAgICAgICAgdCA9IF9qa19ub3JtKHZbInZvZF9uYW1lIl0pCiAgICAgICAgaWYga3cgYW5kIGt3IGluIHQ6CiAgICAgICAgICAgIHJldHVybiAoMCwgbGVuKHQpKSAgICAgICAgICAjIOWujOaVtOWRveS4re+8muacgOS8mOWFiO+8jOefreagh+mimO+8iOabtOeyvuehru+8ieWcqOWJjQogICAgICAgIGNvdmVyID0gZGlmZmxpYi5TZXF1ZW5jZU1hdGNoZXIoTm9uZSwga3csIHQpLmZpbmRfbG9uZ2VzdF9tYXRjaCgpLnNpemUgaWYga3cgZWxzZSAwCiAgICAgICAgcmV0dXJuICgxLCAtY292ZXIpICAgICAgICAgICAgICAjIOmDqOWIhuWRveS4re+8muimhueblueOh+mrmOeahOWcqOWJjQoKICAgIHZvZHMuc29ydChrZXk9c2NvcmUpCiAgICByZXR1cm4gdm9kcwoKCiMg5YWN55m75Y+v5pKt55qE572R55uY57G75Z6LIOKGkiDliKTlrprnlKjmraPliJnvvIjpobrluo/mnInmhI/kuYnvvJrlhYjljLnphY3mm7TlhbfkvZPnmoTvvIkKUEFOU09VX0tJTkRTID0gWwogICAgKCJVQyIsICAgICAgcmUuY29tcGlsZShyImh0dHBzPzovL2RyaXZlXC51Y1wuY24vcy8iKSksCiAgICAoIuWkuOWFiyIsICAgIHJlLmNvbXBpbGUociJodHRwcz86Ly9wYW5cLnF1YXJrXC5jbi9zLyIpKSwKICAgICgi5bCP6aOe5py6IiwgIHJlLmNvbXBpbGUociJodHRwcz86Ly9zaGFyZVwuZmVpamlwYW5cLmNvbS9zLyIpKSwKICAgICgi6JOd5aWPIiwgICAgcmUuY29tcGlsZShyImh0dHBzPzovL1thLXowLTkuXC1dKmxhbnpvdVthLXpdKlwuKD86Y29tfG5ldHxvcmd8Y24pLyIpKSwKICAgICgi56e75Yqo5LqR55uYIiwgcmUuY29tcGlsZShyImh0dHBzPzovL3l1blwuMTM5XC5jb20vc2hhcmV3ZWIvIikpLApdCgoKIyAtLS0tLSDlpKfnm5jmkJzvvIhkYXBhbnNvLmNvbe+8ie+8mkFzdHJvIFNTUu+8jOaQnOe0oumhteebtOWHuue9keebmOmTvuaOpSAtLS0tLQpfREFQQU5TT19MSU5LID0gcmUuY29tcGlsZShyJ2hyZWY9IihodHRwcz86Ly8oPzpwYW5cLnF1YXJrXC5jbnxkcml2ZVwudWNcLmNufGNhaXl1blwuMTM5XC5jb20pL3M/L1tcdz89JlwtXSspIicpCgoKZGVmIGRhcGFuc29fc2VhcmNoKHNpdGUsIGtleSwgcGcpOgogICAgIiIi5aSn55uY5pCc77yaR0VUIC9zZWFyY2g/a2V5d29yZD0mcGFnZT0g4oaSIOWNoeeJh+WGheebtOaOpeW4pue9keebmOaMiemSrumTvuOAggogICAg5Y+q5pS25YWN55m75byV5pOO55uY77yIVUMv5aS45YWLL+enu+WKqOS6keebmO+8ie+8m+avj+mhtSAxNSDmnaHjgIIiIiIKICAgIHBnID0gaW50KHBnIG9yIDEpCiAgICB0cnk6CiAgICAgICAgdCA9IGh0dHBfZ2V0KHNpdGVbInNlc3Npb24iXSwKICAgICAgICAgICAgICAgICAgICAgIGYie3NpdGVbJ3VybCddfS9zZWFyY2g/a2V5d29yZD17cXVvdGUoa2V5KX0mcGFnZT17cGd9IiwgdGltZW91dD0xMikKICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgcmV0dXJuIFtdCiAgICBpZiBub3QgdDoKICAgICAgICByZXR1cm4gW10KICAgIHZvZHMgPSBbXQogICAgZm9yIGMgaW4gcmUuc3BsaXQocic8ZGl2IGNsYXNzPSJpdGVtKD86IHwiKScsIHQpWzE6XToKICAgICAgICBtMiA9IHJlLnNlYXJjaChyJ2NsYXNzPSJ0aXRsZSJbXj5dKj4oKD86KD8hPC9hPikuKSopPC9hPicsIGMpCiAgICAgICAgaWYgbm90IG0yOgogICAgICAgICAgICBjb250aW51ZQogICAgICAgIHRpdGxlID0gcmUuc3ViKHInPFtePl0rPicsICcnLCBtMi5ncm91cCgxKSkuc3RyaXAoKVs6NDBdCiAgICAgICAgaWYgbm90IHRpdGxlOgogICAgICAgICAgICBjb250aW51ZQogICAgICAgIGxpbmtzID0gbGlzdChkaWN0LmZyb21rZXlzKF9EQVBBTlNPX0xJTksuZmluZGFsbChjKSkpCiAgICAgICAgZm9yIHUgaW4gbGlua3M6CiAgICAgICAgICAgIGtpbmQgPSAi5aS45YWLIiBpZiAicXVhcmsiIGluIHUgZWxzZSAoIlVDIiBpZiAidWMuY24iIGluIHUgZWxzZSAi56e75Yqo5LqR55uYIikKICAgICAgICAgICAgX2NhY2hlX2xpbmtfdGl0bGUodSwgdGl0bGUpCiAgICAgICAgICAgIHZvZHMuYXBwZW5kKHsidm9kX2lkIjogdSwgInZvZF9uYW1lIjogdGl0bGUsICJ2b2RfcGljIjogIiIsCiAgICAgICAgICAgICAgICAgICAgICAgICAidm9kX3JlbWFya3MiOiBraW5kICsgIuWFjeeZuyJ9KQogICAgcmV0dXJuIHZvZHMKCgpkZWYgcGFuc291X3NlYXJjaChzaXRlLCBrZXksIHBnKToKICAgICIiIuebmOaQnOaQnOe0ou+8muaUtumbhuOAkOaJgOacieWFjeeZu+WPr+aSree9keebmOOAkeeahOWIhuS6q+mTvuaOpeOAggogICAg4piFIOaXp+eJiOWPquaUtiBVQyDkuJTkuKLlvIPluKbmj5Dlj5bnoIHnmoTvvJvnjrDlnKjmnIkgNSDkuKrlhY3nmbvlvJXmk47vvIhVQy/lpLjlhYsv5bCP6aOe5py6L+iTneWljy/np7vliqjkupHnm5jvvInvvIwKICAgICAg5bim5o+Q5Y+W56CB55qE5Lmf6IO96Kej5p6QIOKHkiDmj5Dlj5bnoIHnlKggP3B3ZD0g5ou85Zue6ZO+5o6l77yI5ZCE5byV5pOO6YO96K6k77yJ44CCIiIiCiAgICBkYXRhID0ganNvbi5sb2FkcyhodHRwX2dldChzaXRlWyJzZXNzaW9uIl0sIGYie3NpdGVbJ3VybCddfS9hcGkvc2VhcmNoP2t3PXtxdW90ZShrZXkpfSIpKQogICAgbWJ0ID0gKChkYXRhLmdldCgiZGF0YSIpIG9yIHt9KS5nZXQoIm1lcmdlZF9ieV90eXBlIikpIG9yIHt9CiAgICB2b2RzID0gW10KICAgIHBlcl9raW5kID0ge30KICAgIGZvciBraW5kX2xpc3QgaW4gbWJ0LnZhbHVlcygpOgogICAgICAgIGZvciBpdCBpbiAoa2luZF9saXN0IG9yIFtdKToKICAgICAgICAgICAgdSA9IChpdC5nZXQoInVybCIpIG9yICIiKS5zdHJpcCgpCiAgICAgICAgICAgIGlmIG5vdCB1OgogICAgICAgICAgICAgICAgY29udGludWUKICAgICAgICAgICAga2luZCA9IE5vbmUKICAgICAgICAgICAgZm9yIG5hbWUsIHJ4IGluIFBBTlNPVV9LSU5EUzoKICAgICAgICAgICAgICAgIGlmIHJ4LnNlYXJjaCh1KToKICAgICAgICAgICAgICAgICAgICBraW5kID0gbmFtZQogICAgICAgICAgICAgICAgICAgIGJyZWFrCiAgICAgICAgICAgIGlmIG5vdCBraW5kOgogICAgICAgICAgICAgICAgY29udGludWUKICAgICAgICAgICAgaWYgcGVyX2tpbmQuZ2V0KGtpbmQsIDApID49IDMwOiAgICAgICMg5q+P57G75pyA5aSaIDMwIOadoe+8jOmBv+WFjeivpuaDhemhteWxleW8gOi/h+aFogogICAgICAgICAgICAgICAgY29udGludWUKICAgICAgICAgICAgcHdkID0gKGl0LmdldCgicGFzc3dvcmQiKSBvciAiIikuc3RyaXAoKQogICAgICAgICAgICBpZiBwd2QgYW5kICI/IiBub3QgaW4gdToKICAgICAgICAgICAgICAgIHUgPSB1ICsgIj9wd2Q9IiArIHF1b3RlKHB3ZCkKICAgICAgICAgICAgcGVyX2tpbmRba2luZF0gPSBwZXJfa2luZC5nZXQoa2luZCwgMCkgKyAxCiAgICAgICAgICAgIG5vdGUgPSAoaXQuZ2V0KCJub3RlIikgb3IgIiIpLnN0cmlwKCkKICAgICAgICAgICAgX2NhY2hlX2xpbmtfdGl0bGUodSwgbm90ZSkgICAgICAgICAgICMg5Ymn5ZCN5YWl57yT5a2Y77yM6K+m5oOF6aG15pi+56S655SoCiAgICAgICAgICAgIHZvZHMuYXBwZW5kKHsidm9kX2lkIjogdSwgInZvZF9uYW1lIjogbm90ZSBvciB1LAogICAgICAgICAgICAgICAgICAgICAgICAgInZvZF9waWMiOiAiIiwgInZvZF9yZW1hcmtzIjoga2luZCArICLlhY3nmbsifSkKICAgIHJldHVybiB2b2RzCgoKIyDlhY3nmbvlj6/mkq3nmoTnvZHnm5jvvIjmlrDlop7mkJzntKLnq5nlj6rmlLbov5nlh6DnsbvvvIzlhbbkvZnpnIDnmbvlvZXovazlrZjnmoTkuI3lh7rvvIkKRlJFRV9LSU5EUyA9ICgiVUMiLCAi5aS45YWLIiwgIuWwj+mjnuacuiIsICLok53lpY8iLCAi56e75Yqo5LqR55uYIikKCgpkZWYgX2ZyZWVfa2luZCh1KToKICAgICIiIuaVtOadoeWIhuS6qyBVUkwg4oaSIOWFjeeZu+ebmOexu+Wei+WQje+8iOeUqCBQQU5fUkVTIOWFqFVSTOato+WImeWIpOWumu+8jOavlCBQQU5TT1VfS0lORFMg5YmN57yA5pu05YeG77yJIiIiCiAgICBmb3IgbmFtZSwgcnggaW4gUEFOX1JFUzoKICAgICAgICBpZiBuYW1lIGluIEZSRUVfS0lORFMgYW5kIHJ4LnNlYXJjaCh1IG9yICIiKToKICAgICAgICAgICAgcmV0dXJuIG5hbWUKICAgIHJldHVybiAiIgoKCiMgLS0tLS0g6ZO+5o6l56uZ5Ymn5ZCN57yT5a2Y77ya5pCc57Si57uT5p6cIHZvZF9pZCDmmK/oo7jliIbkuqvpk77mjqXvvIzor6bmg4XpobXmi7/kuI3liLDlkI3lrZcgLS0tLS0KIyDmkJzntKLml7bmiooge+mTvuaOpTog5Ymn5ZCNfSDlrZjkuIvmnaXvvIxkZXRhaWxDb250ZW50IOebtOaOpeafpeihqO+8jOmTvuaOpeermeivpuaDhemhteS4jeWGjeaYvuekuiBVUkwKX0xJTktfVElUTEVTID0ge30KCgpkZWYgX2NhY2hlX2xpbmtfdGl0bGUodXJsLCBuYW1lKToKICAgIG5hbWUgPSByZS5zdWIociI8Lz9lbT4iLCAiIiwgc3RyKG5hbWUgb3IgIiIpKS5zdHJpcCgpCiAgICBpZiBub3QgdXJsIG9yIG5vdCBuYW1lIG9yIG5hbWUuc3RhcnRzd2l0aCgiaHR0cCIpOgogICAgICAgIHJldHVybgogICAgX0xJTktfVElUTEVTW3VybF0gPSBuYW1lCiAgICBpZiBsZW4oX0xJTktfVElUTEVTKSA+IDYwMDogICAgICAgICAgIyDmnInnlYzvvJrlhYjov5vlhYjlh7rvvIzpmLLml6DpmZDlop7plb8KICAgICAgICBfTElOS19USVRMRVMucG9wKG5leHQoaXRlcihfTElOS19USVRMRVMpKSkKCgpkZWYgX2d1ZXNzX3Nob3dfbmFtZShmbmFtZSk6CiAgICAiIiLku47liIbkuqvph4znmoTmlofku7blkI3lhZzlupXliaflkI3vvIjnvJPlrZggbWlzcyAvIOaUtuiXj+WkueWbnuaUvuaXtuivpuaDhemhteS4jeiHs+S6juaYvuekuumTvuaOpe+8ieOAggogICAgJ+iXj+a1t+S8oC5TMDFFMDEuMjE2MHAuV0VCLURMLm1rdicg4oaSICfol4/mtbfkvKAn77yb6K6k5LiN5Ye66L+U5ZueICcnIiIiCiAgICBiYXNlID0gcmUuc3ViKHIiXC5bYS16QS1aMC05XXsyLDR9JCIsICIiLCAoZm5hbWUgb3IgIiIpLnN0cmlwKCkpCiAgICBiYXNlID0gcmUuc3BsaXQociJbKFxb44CQXSIsIGJhc2UpWzBdICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAjIOegjeaLrOWPt+WwvuW3tAogICAgYmFzZSA9IHJlLnNwbGl0KHIiKD9pKVsuIF9cLV1zXGR7MSwyfSg/OmVcZHsxLDN9KT9cYiIsIGJhc2UpWzBdICAgICAgICAjIOegjSAuUzAxRTAxIOWwvuW3tAogICAgYmFzZSA9IHJlLnNwbGl0KHIiKD9pKVsuIF9cLV1lXGR7MSwzfVxiIiwgYmFzZSlbMF0gICAgICAgICAgICAgICAgICAgICAjIOegjSAuRTA2IOWwvuW3tAogICAgYmFzZSA9IHJlLnNwbGl0KHIi56ysXHMqXGR7MSwzfVxzKlvpm4bmnJ/or53lm55dIiwgYmFzZSlbMF0KICAgIGJhc2UgPSByZS5zcGxpdChyIig/aSlcYig/OjIxNjBwfDEwODBwfDcyMHB8WzQ4XWt8d2ViWy0uIF0/ZGx8d2VicmlwfGhkcnxoZXZjfCIKICAgICAgICAgICAgICAgICAgICByIngyNls0NV18aFwuPzI2WzQ1XXxhYWN8ZHRzfG1hXGR8cmVtdXh8Ymx1Wy0uIF0/cmF5KVxiLioiLCBiYXNlKVswXQogICAgYmFzZSA9IHJlLnNwbGl0KHIiKD88IVxkKSg/OjE5fDIwKVxkezJ9KD8hXGQpLioiLCBiYXNlKVswXSAgICAgICAgICAgICAjIOegjeW5tOS7veWPiuS5i+WQjgogICAgYmFzZSA9IGJhc2Uuc3RyaXAoIiAuXy3igJTjgIEiKQogICAgYmFzZSA9IHJlLnN1YihyIl5cZHsxLDN9WyAuX1wt44CBXSsiLCAiIiwgYmFzZSkgICAgICAgICAgICAgICAgICAgICAgICAgIyDnoI3lvIDlpLTnmoQgIjAxICIKICAgIGJhc2UgPSByZS5zdWIociJbIC5fXC1dXGR7MSwzfSQiLCAiIiwgYmFzZSkgICAgICAgICAgICAgICAgICAgICAgICAgICAgIyDnoI3nu5PlsL7nmoQgIiAwMSIKICAgIGJhc2UgPSBiYXNlLnN0cmlwKCIgLl8t4oCU44CBIikKICAgIHJldHVybiBiYXNlIGlmIDIgPD0gbGVuKGJhc2UpIDw9IDI0IGVsc2UgIiIKCgpkZWYgX2Jlc3Rfc2hvd19uYW1lKGZuYW1lcyk6CiAgICAiIiLliY3lh6DkuKrmlofku7blkI3lkITnjJzkuIDmrKHvvIzmjJHmnIDlpb3nmoTvvJrlkKvkuK3mlofkvJjlhYjvvIzlkIznuqflj5bmm7Tplb/vvIjpmLIgJ0xCSicg57G75rC05Y2w5YmN57yA77yJIiIiCiAgICBiZXN0ID0gIiIKICAgIGZvciBmbiBpbiBsaXN0KGZuYW1lcyBvciBbXSlbOjVdOgogICAgICAgIGcgPSBfZ3Vlc3Nfc2hvd19uYW1lKGZuKQogICAgICAgIGlmIG5vdCBnOgogICAgICAgICAgICBjb250aW51ZQogICAgICAgIGlmIG5vdCBiZXN0OgogICAgICAgICAgICBiZXN0ID0gZwogICAgICAgIGVsaWYgcmUuc2VhcmNoKHIiW+S4gC3pv79dIiwgZykgYW5kIG5vdCByZS5zZWFyY2gociJb5LiALem/v10iLCBiZXN0KToKICAgICAgICAgICAgYmVzdCA9IGcKICAgICAgICBlbGlmIGxlbihnKSA+IGxlbihiZXN0KSBhbmQgYm9vbChyZS5zZWFyY2gociJb5LiALem/v10iLCBnKSkgPT0gYm9vbChyZS5zZWFyY2gociJb5LiALem/v10iLCBiZXN0KSk6CiAgICAgICAgICAgIGJlc3QgPSBnCiAgICByZXR1cm4gYmVzdAoKCiMg55qu5pCc77yIcHNvdS5jY++8jDIwMjYtMTEg5a6e5rWL5L+u5q2j77yaL2FwaS9zZWFyY2gg5piv54Ot6Zeo5qac5o6l5Y+j44CB5peg6KeG5YWz6ZSu6K+N77ybCiMgICAgICAg55yf5a6e5pCc57SiID0gUE9TVCAvYXBpL2Zyb250L3NlYXJjaF9zdGFydO+8iGZvcm0gdGl0bGU95YWz6ZSu6K+N77yJ77yMCiMgICAgICAg5ZON5bqUIGRhdGEubG9jYWwg5Y2z5pe26L+U5Zue5pys56uZ5pS25b2V57uT5p6c77yIdXJsIOS4juaPkOWPlueggSBjb2RlIOWIhuW8gO+8jOWFqOmDqOWRveS4reWFs+mUruivje+8ieOAggojICAgICAgIHNlYXJjaF9wb2xsIOeahOaPkuS7tuiBmuWQiOe7k+aenOmcgOmAkOadoSBleHRyYWN0IOino+WvhuS4lOS4jeeos+Wumu+8iOW4uOepuui3ke+8ie+8jOaUvuW8g+OAgu+8iSAtLS0tLQpkZWYgcHNvdV9zZWFyY2goc2l0ZSwga2V5LCBwZyk6CiAgICAiIiLnmq7mkJzvvJp2NyDotbfmkJzntKLpk77ot6/mlLnkuLogc2VhcmNoX3Rva2VuKHRrKSDihpIgc2VhcmNoX3N0YXJ0IOKGkiBleHRyYWN0IOino+WvhuOAggogICAg5pen54mI55u05o6lIFBPU1Qgc2VhcmNoX3N0YXJ0IOWPquW4piB0aXRsZe+8jOiiq+acjeWKoeerr+WIpOKAnOacquWIt+aWsOmhtemdouKAnei/lOWbniA0MDPvvIjmlbTnq5nmkJzkuI3liLDvvInjgIIKICAgIHNlYXJjaF9zdGFydCDov5Tlm57nmoQgdXJsIOaYr+aVtOS4suWvhuaWh++8jOimgemAkOadoei1sCAvYXBpL2Zyb250L2V4dHJhY3Qg5o2i5oiQ55yf5a6e572R55uY6ZO+5o6l44CCCiAgICBuZXR3b3JrIOS4gOe7hOWKqOi+hOaVsOeZvuadoe+8jOWPquWPluWJjSAyNCDmnaHlubblj5Hop6Plr4bvvIzlpJ/lh7rlhY3nmbvnm7Tpk77ljbPlj6/jgIIiIiIKICAgIHMgPSBzaXRlWyJzZXNzaW9uIl0KICAgIGhkciA9IHsiWC1SZXF1ZXN0ZWQtV2l0aCI6ICJYTUxIdHRwUmVxdWVzdCIsICJSZWZlcmVyIjogc2l0ZVsidXJsIl0gKyAiLyJ9CiAgICB0cnk6CiAgICAgICAgcy5nZXQoc2l0ZVsidXJsIl0sIHRpbWVvdXQ9MTApCiAgICAgICAgdGsgPSAocy5wb3N0KGYie3NpdGVbJ3VybCddfS9hcGkvZnJvbnQvc2VhcmNoX3Rva2VuIiwgZGF0YT17fSwKICAgICAgICAgICAgICAgICAgICAgdGltZW91dD04LCBoZWFkZXJzPWhkcikuanNvbigpLmdldCgiZGF0YSIpIG9yIHt9KS5nZXQoInRrIiwgIiIpCiAgICAgICAgciA9IHMucG9zdChmIntzaXRlWyd1cmwnXX0vYXBpL2Zyb250L3NlYXJjaF9zdGFydCIsCiAgICAgICAgICAgICAgICAgICBkYXRhPXsidGl0bGUiOiBrZXksICJ0ayI6IHRrLCAibG90X251bWJlciI6ICIiLCAiY2FwdGNoYV9vdXRwdXQiOiAiIiwKICAgICAgICAgICAgICAgICAgICAgICAgICJnZW5fdGltZSI6ICIiLCAicGFzc190b2tlbiI6ICIifSwgdGltZW91dD0xNSwgaGVhZGVycz1oZHIpCiAgICAgICAgZGF0YSA9IHIuanNvbigpLmdldCgiZGF0YSIpIG9yIHt9CiAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgIHJldHVybiBbXQogICAgaXRlbXMgPSAoZGF0YS5nZXQoIm5ldHdvcmsiKSBvciBbXSlbOjI0XSArIChkYXRhLmdldCgibG9jYWwiKSBvciBbXSlbOjEyXQogICAgaWYgbm90IGl0ZW1zOgogICAgICAgIHJldHVybiBbXQoKICAgIGRlZiBvbmUoaXQpOgogICAgICAgIHUgPSAoaXQuZ2V0KCJ1cmwiKSBvciAiIikuc3RyaXAoKQogICAgICAgIGlmIG5vdCB1OgogICAgICAgICAgICByZXR1cm4gTm9uZQogICAgICAgIGlmIG5vdCB1LnN0YXJ0c3dpdGgoImh0dHAiKTogICAgICAgICAgICAjIOWvhuaWh++8muino+WvhuaNouecn+WunumTvuaOpQogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICBkID0gcy5wb3N0KGYie3NpdGVbJ3VybCddfS9hcGkvZnJvbnQvZXh0cmFjdCIsCiAgICAgICAgICAgICAgICAgICAgICAgICAgIGRhdGE9eyJ1cmwiOiBxdW90ZSh1LCBzYWZlPSIiKSwgInRpdGxlIjogaXQuZ2V0KCJ0aXRsZSIpIG9yICIiLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAiY29kZSI6IGl0LmdldCgiY29kZSIpIG9yICIifSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgdGltZW91dD04LCBoZWFkZXJzPWhkcikuanNvbigpLmdldCgiZGF0YSIpIG9yIHt9CiAgICAgICAgICAgICAgICB1ID0gKGQuZ2V0KCJ1cmwiKSBvciAiIikuc3RyaXAoKQogICAgICAgICAgICAgICAgaXQgPSBkaWN0KGl0LCBjb2RlPWQuZ2V0KCJjb2RlIikgb3IgaXQuZ2V0KCJjb2RlIikgb3IgIiIpCiAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICByZXR1cm4gTm9uZQogICAgICAgIGtpbmQgPSBfZnJlZV9raW5kKHUpCiAgICAgICAgaWYgbm90IGtpbmQ6CiAgICAgICAgICAgIHJldHVybiBOb25lCiAgICAgICAgcHdkID0gKGl0LmdldCgiY29kZSIpIG9yICIiKS5zdHJpcCgpCiAgICAgICAgaWYgcHdkIGFuZCAiPyIgbm90IGluIHU6CiAgICAgICAgICAgIHUgPSB1ICsgIj9wd2Q9IiArIHF1b3RlKHB3ZCkgICAgICMg5o+Q5Y+W56CB5ou85Zue6ZO+5o6l77yM5ZCE5byV5pOO6YO96K6kCiAgICAgICAgbmFtZSA9IHJlLnN1YihyIjwvP2VtPiIsICIiLCBpdC5nZXQoInRpdGxlIikgb3IgIiIpLnN0cmlwKCkKICAgICAgICBfY2FjaGVfbGlua190aXRsZSh1LCBuYW1lKSAgICAgICAgICAgICAgICMg5Ymn5ZCN5YWl57yT5a2Y77yM6K+m5oOF6aG15pi+56S655SoCiAgICAgICAgcmV0dXJuIHsidm9kX2lkIjogdSwgInZvZF9uYW1lIjogbmFtZSBvciB1LCAidm9kX3BpYyI6ICIiLAogICAgICAgICAgICAgICAgInZvZF9yZW1hcmtzIjogZiJ7a2luZH3lhY3nmbsgeyhpdC5nZXQoJ2RhdGV0aW1lJykgb3IgJycpWzoxMF19Ii5zdHJpcCgpfQoKICAgIHRyeToKICAgICAgICB3aXRoIFRocmVhZFBvb2xFeGVjdXRvcihtYXhfd29ya2Vycz04KSBhcyBleDoKICAgICAgICAgICAgZ290ID0gbGlzdChleC5tYXAob25lLCBpdGVtcykpCiAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgIGdvdCA9IFtdCiAgICByZXR1cm4gW3YgZm9yIHYgaW4gZ290IGlmIHZdCgoKIyAtLS0tLSDlsI/kupHmkJzvvIh5dW5zby5uZXTvvIwyMDI2LTExIOWunua1i+S/ruato++8muaQnOe0ouWPguaVsOWQjeaYryB3ZCDkuI3mmK8ga2V5d29yZO+8jAojICAgICAgIOS8oCBrZXl3b3JkIOS8muiiq+W/veeVpeW5tui/lOWbnum7mOiupOeDremXqOamnCA9IOKAnOaQnOe0ouS4jeWHhuKAneeahOagueWboO+8mwojICAgICAgIC9hcGkvQ29yZS9zZWFyY2gyIOi/lOWbniBKU09OIOWMhSBIVE1MIOWNoeeJh++8mjxhIC4uLiB1cmw9Iue9keebmOmTvuaOpSIgcGE9IuaPkOWPlueggSIgLi4uPuagh+mimDwvYT7vvIkgLS0tLS0KZGVmIHl1bnNvX3NlYXJjaChzaXRlLCBrZXksIHBnKToKICAgIGRhdGEgPSBqc29uLmxvYWRzKGh0dHBfZ2V0KHNpdGVbInNlc3Npb24iXSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIGYie3NpdGVbJ3VybCddfS9hcGkvQ29yZS9zZWFyY2gyP3dkPXtxdW90ZShrZXkpfSIpKQogICAgaHRtbCA9IChkYXRhLmdldCgiZGF0YSIpIG9yICIiKS5yZXBsYWNlKCJcXC8iLCAiLyIpCiAgICB2b2RzLCBzZWVuID0gW10sIHNldCgpCiAgICBmcm9tIGh0bWwgaW1wb3J0IHVuZXNjYXBlIGFzIF91bmVzYwogICAgZm9yIG0gaW4gcmUuZmluZGl0ZXIocic8YVxiW14+XSo/dXJsPSIoW14iXSspIihbXj5dKik+KC4qPyk8L2E+JywgaHRtbCwgcmUuUyk6CiAgICAgICAgdSA9IG0uZ3JvdXAoMSkuc3RyaXAoKS5yc3RyaXAoIj8mIikKICAgICAgICBraW5kID0gX2ZyZWVfa2luZCh1KQogICAgICAgIGlmIG5vdCBraW5kIG9yIHUgaW4gc2VlbjoKICAgICAgICAgICAgY29udGludWUKICAgICAgICBzZWVuLmFkZCh1KQogICAgICAgIHBtID0gcmUuc2VhcmNoKHInXGJwYT0iKFteIl0qKSInLCBtLmdyb3VwKDIpIG9yICIiKQogICAgICAgIHB3ZCA9IChwbS5ncm91cCgxKS5zdHJpcCgpIGlmIHBtIGVsc2UgIiIpCiAgICAgICAgaWYgcHdkIGFuZCAiPyIgbm90IGluIHU6CiAgICAgICAgICAgIHUgKz0gIj9wd2Q9IiArIHF1b3RlKHB3ZCkgICAgICAgICMg5o+Q5Y+W56CB5ou85Zue6ZO+5o6l77yM5ZCE5byV5pOO6YO96K6kCiAgICAgICAgbmFtZSA9IF91bmVzYyhyZS5zdWIociI8W14+XSs+IiwgIiIsIG0uZ3JvdXAoMykpKS5zdHJpcCgpCiAgICAgICAgX2NhY2hlX2xpbmtfdGl0bGUodSwgbmFtZSkgICAgICAgICAgICAgICAjIOWJp+WQjeWFpee8k+WtmO+8jOivpuaDhemhteaYvuekuueUqAogICAgICAgIHZvZHMuYXBwZW5kKHsidm9kX2lkIjogdSwgInZvZF9uYW1lIjogbmFtZSBvciB1LAogICAgICAgICAgICAgICAgICAgICAidm9kX3BpYyI6ICIiLCAidm9kX3JlbWFya3MiOiBmIntraW5kfeWFjeeZuyJ9KQogICAgICAgIGlmIGxlbih2b2RzKSA+PSA0MDoKICAgICAgICAgICAgYnJlYWsKICAgIHJldHVybiB2b2RzCgoKZGVmIGppa2VfY2F0ZWdvcnkoc2l0ZSwgdGlkLCBwZywgZXh0ZW5kKToKICAgIGRhdGEgPSBqc29uLmxvYWRzKGh0dHBfZ2V0KHNpdGVbInNlc3Npb24iXSwgZiJ7c2l0ZVsndXJsJ119L2FwaS9jb250ZW50cy8/cGFnZT17cGd9IikpCiAgICBpdGVtcyA9ICgoZGF0YS5nZXQoImRhdGEiKSBvciB7fSkuZ2V0KCJpdGVtcyIpKSBvciBbXQogICAgdm9kcyA9IFt7InZvZF9pZCI6IGl0LmdldCgic291cmNlX2xpbmsiLCAiIiksCiAgICAgICAgICAgICAidm9kX25hbWUiOiByZS5zdWIociI8Lz9lbT4iLCAiIiwgaXQuZ2V0KCJ0aXRsZSIsICIiKSksCiAgICAgICAgICAgICAidm9kX3BpYyI6ICIiLAogICAgICAgICAgICAgInZvZF9yZW1hcmtzIjogaXQuZ2V0KCJ1cGRhdGVfdGltZSIsICIiKVs6MTZdfQogICAgICAgICAgICBmb3IgaXQgaW4gaXRlbXMgaWYgaXQuZ2V0KCJzb3VyY2VfbGluayIpXQogICAgZm9yIHYgaW4gdm9kczogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICMg5Ymn5ZCN5YWl57yT5a2Y77yM6K+m5oOF6aG15pi+56S655SoCiAgICAgICAgX2NhY2hlX2xpbmtfdGl0bGUodlsidm9kX2lkIl0sIHZbInZvZF9uYW1lIl0pCiAgICByZXR1cm4gdm9kcwoKCiMgLS0tLS0g6Laj55uY77yIZnVubGV0dSBBUEnvvIkgLS0tLS0KZGVmIHF1cGFuX3NlYXJjaChzaXRlLCBrZXksIHBnKToKICAgIGJvZHkgPSB7ImtleXdvcmQiOiBrZXksICJjYXRlZ29yeWlkIjogMCwgImZpbGV0eXBlaWQiOiAxLCAiY291cnNlaWQiOiAxLAogICAgICAgICAgICAicGFnZSI6IHBnLCAicGFnZVNpemUiOiAxNSwgInNvcnRCeSI6ICJzb3J0IiwgIm9yZGVyIjogImRlc2MiLCAib2Zmc2V0IjogMH0KICAgIHIgPSBzaXRlWyJzZXNzaW9uIl0ucG9zdChmIntzaXRlWyd1cmwnXX0vc2VhcmNoIiwganNvbj1ib2R5LCB0aW1lb3V0PTgsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgaGVhZGVycz17Ik9yaWdpbiI6ICJodHRwczovL2IuZnVubGV0dS5jb20iLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICJSZWZlcmVyIjogImh0dHBzOi8vYi5mdW5sZXR1LmNvbS9zZWFyY2gifSkKICAgIGRhdGEgPSByLmpzb24oKQogICAgaWYgZGF0YS5nZXQoImNvZGUiKSAhPSAyMDA6CiAgICAgICAgcmV0dXJuIFtdCiAgICB2b2RzID0gW10KICAgIGZvciBpdCBpbiAoKGRhdGEuZ2V0KCJkYXRhIikgb3Ige30pLmdldCgibGlzdCIpIG9yIFtdKToKICAgICAgICB1ID0gaXQuZ2V0KCJ1cmwiLCAiIikKICAgICAgICBpZiBub3QgdToKICAgICAgICAgICAgY29udGludWUKICAgICAgICB0aXRsZSA9IHJlLnN1YihyIjwvP2VtPiIsICIiLCBpdC5nZXQoInRpdGxlIiwgIiIpKQogICAgICAgIF9jYWNoZV9saW5rX3RpdGxlKHUsIHRpdGxlKSAgICAgICAgICAgICAgIyDliaflkI3lhaXnvJPlrZjvvIzor6bmg4XpobXmmL7npLrnlKgKICAgICAgICB2b2RzLmFwcGVuZCh7InZvZF9pZCI6IHUsCiAgICAgICAgICAgICAgICAgICAgICJ2b2RfbmFtZSI6IHRpdGxlLAogICAgICAgICAgICAgICAgICAgICAidm9kX3BpYyI6ICIiLAogICAgICAgICAgICAgICAgICAgICAidm9kX3JlbWFya3MiOiBpdC5nZXQoInVwZGF0ZXRpbWUiLCAiIil9KQogICAgcmV0dXJuIHZvZHMKCgojIC0tLS0tIOeIseebvO+8iGFpcGFuIEFQSe+8iSAtLS0tLQpkZWYgYWlwYW5fc2VhcmNoKHNpdGUsIGtleSwgcGcpOgogICAgZGF0YSA9IGpzb24ubG9hZHMoaHR0cF9nZXQoc2l0ZVsic2Vzc2lvbiJdLCBmIntzaXRlWyd1cmwnXX0vYXBpL21vdmllcy9zZWFyY2g/cT17cXVvdGUoa2V5KX0iKSkKICAgIHJldHVybiBbeyJ2b2RfaWQiOiBmImFwOnttLmdldCgnaWQnKX0iLAogICAgICAgICAgICAgInZvZF9uYW1lIjogbS5nZXQoInRpdGxlIiwgIiIpLAogICAgICAgICAgICAgInZvZF9waWMiOiBtLmdldCgiY292ZXIiLCAiIiksCiAgICAgICAgICAgICAidm9kX3JlbWFya3MiOiBtLmdldCgic3VidGl0bGUiLCAiIikgb3Igc3RyKG0uZ2V0KCJyYXRlIiwgIiIpKX0KICAgICAgICAgICAgZm9yIG0gaW4gKGRhdGEuZ2V0KCJtb3ZpZXMiKSBvciBbXSldCgoKZGVmIGFpcGFuX2NhdGVnb3J5KHNpdGUsIHRpZCwgcGcsIGV4dGVuZCk6CiAgICBkYXRhID0ganNvbi5sb2FkcyhodHRwX2dldChzaXRlWyJzZXNzaW9uIl0sCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBmIntzaXRlWyd1cmwnXX0vYXBpL21vdmllcy9saXN0P3BhZ2U9e3BnfSZwYWdlU2l6ZT0zMCIpKQogICAgaXRlbXMgPSBkYXRhLmdldCgibW92aWVzIikgb3IgKGRhdGEuZ2V0KCJkYXRhIikgb3Ige30pLmdldCgibW92aWVzIikgb3IgW10KICAgIHJldHVybiBbeyJ2b2RfaWQiOiBmImFwOnttLmdldCgnaWQnKX0iLAogICAgICAgICAgICAgInZvZF9uYW1lIjogbS5nZXQoInRpdGxlIiwgIiIpLAogICAgICAgICAgICAgInZvZF9waWMiOiBtLmdldCgiY292ZXIiLCAiIiksCiAgICAgICAgICAgICAidm9kX3JlbWFya3MiOiBzdHIobS5nZXQoInJhdGUiLCAiIikpfQogICAgICAgICAgICBmb3IgbSBpbiBpdGVtc10KCgpkZWYgYWlwYW5fZGV0YWlsKHNpdGUsIHJlYWxfaWQpOgogICAgcmlkID0gcmVhbF9pZC5zcGxpdCgiOiIsIDEpWy0xXQogICAgZGF0YSA9IGpzb24ubG9hZHMoaHR0cF9nZXQoc2l0ZVsic2Vzc2lvbiJdLCBmIntzaXRlWyd1cmwnXX0vYXBpL21vdmllcy9kZXRhaWwve3JpZH0iKSkKICAgIHBhbnMgPSB7fQogICAgZm9yIHBsIGluIChkYXRhLmdldCgicGFuTGlua3MiKSBvciBbXSk6CiAgICAgICAgdSA9IHBsLmdldCgidXJsIikgb3IgcGwuZ2V0KCJsaW5rIikgb3IgIiIKICAgICAgICBpZiB1OgogICAgICAgICAgICBmb3IgbmFtZSwgcnggaW4gUEFOX1JFUzoKICAgICAgICAgICAgICAgIGlmIHJ4LnNlYXJjaCh1KToKICAgICAgICAgICAgICAgICAgICBwYW5zLnNldGRlZmF1bHQobmFtZSwgW10pCiAgICAgICAgICAgICAgICAgICAgaWYgdSBub3QgaW4gcGFuc1tuYW1lXToKICAgICAgICAgICAgICAgICAgICAgICAgcGFuc1tuYW1lXS5hcHBlbmQodSkKICAgIGlmIG5vdCBwYW5zOgogICAgICAgIHBhbnMgPSBfZXh0cmFjdF9wYW5zKGpzb24uZHVtcHMoZGF0YSwgZW5zdXJlX2FzY2lpPUZhbHNlKSkKICAgICMg6K+m5oOF5o6l5Y+j6YeM5pyJ54mH5ZCN77yM5L2GIGRldGFpbENvbnRlbnQg5ou/5LiN5Yiw5qCH6aKY77yI5pen54mI5Y+q5ZueIHN5bm9wc2lz77yJ77yMCiAgICAjIOWvvOiHtOWJp+WQjeWPquiDvemdoOaWh+S7tuWQjeeMnOOAgeaYvuekuuaIkCDigJxTMDFFMDHigJ3igJTigJTov5nph4zmiorniYflkI3lhpnlhaXnvJPlrZjkvpvor6bmg4XpobXlj5bnlKgKICAgIF9jYWNoZV9saW5rX3RpdGxlKHJlYWxfaWQsIGRhdGEuZ2V0KCJ0aXRsZSIpIG9yIGRhdGEuZ2V0KCJuYW1lIikgb3IgIiIpCiAgICByZXR1cm4gcGFucywgZGF0YS5nZXQoInN5bm9wc2lzIiwgIiIpCgoKIyAtLS0tLSDop4Xnm5jvvIhtaXBhbu+8jOW3suaNoiBQYW5Tb3Ug57O75ZCO56uv77yM6ZyAIHRva2Vu77yJIC0tLS0tCmRlZiBfbWlwYW5fdG9rZW4oc2l0ZSk6CiAgICBpZiBzaXRlLmdldCgiX3Rva2VuIik6CiAgICAgICAgcmV0dXJuIHNpdGVbIl90b2tlbiJdCiAgICB0cnk6CiAgICAgICAgciA9IHNpdGVbInNlc3Npb24iXS5nZXQoZiJ7c2l0ZVsndXJsJ119L2FwaS90b2tlbiIsIHRpbWVvdXQ9NSkKICAgICAgICBkID0gci5qc29uKCkKICAgICAgICBzaXRlWyJfdG9rZW4iXSA9IGQuZ2V0KCJ0b2tlbiIpIG9yIChkLmdldCgiZGF0YSIpIG9yIHt9KS5nZXQoInRva2VuIiwgIiIpCiAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgIHNpdGVbIl90b2tlbiJdID0gIiIKICAgIHJldHVybiBzaXRlWyJfdG9rZW4iXQoKCmRlZiBtaXBhbl9zZWFyY2goc2l0ZSwga2V5LCBwZyk6CiAgICB0b2tlbiA9IF9taXBhbl90b2tlbihzaXRlKQogICAgaWYgbm90IHRva2VuOgogICAgICAgIHJldHVybiBbXQogICAgIyDmlrDlkI7nq6/lhbPplK7lrZflj4LmlbDmmK8ga3fvvIjml6fnmoQga2V5d29yZCDooqvlv73nlaXkvJrov5Tlm57lhajnq5kgZHVtcO+8ie+8mwogICAgIyDnu5PmnpzmmK8geyJkYXRhIjogeyJ0b3RhbCI6IE4sICJtZXJnZWRfYnlfdHlwZSI6IHt1YzogWy4uLl0sIHF1YXJrOiBbLi4uXSwgLi4ufX19CiAgICByID0gc2l0ZVsic2Vzc2lvbiJdLnBvc3QoZiJ7c2l0ZVsndXJsJ119L2FwaS9zZWFyY2giLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgIGpzb249eyJrdyI6IGtleSwgInBhZ2UiOiBwZ30sCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgaGVhZGVycz17IngtbWlwYW4tdG9rZW4iOiB0b2tlbn0sIHRpbWVvdXQ9OCkKICAgIGRhdGEgPSByLmpzb24oKQogICAgZCA9IGRhdGEuZ2V0KCJkYXRhIikgb3Ige30KICAgIGlmIGlzaW5zdGFuY2UoZCwgbGlzdCk6ICAjIOaXp+eJiOaJgeW5s+WIl+ihqOWFnOW6lQogICAgICAgIHBhaXJzID0gWyhOb25lLCBpdCkgZm9yIGl0IGluIGRdCiAgICBlbHNlOgogICAgICAgIG1idCA9IGQuZ2V0KCJtZXJnZWRfYnlfdHlwZSIpIG9yIHt9CiAgICAgICAgcGFpcnMgPSBbKHR5cCwgaXQpIGZvciB0eXAsIGFyciBpbiBtYnQuaXRlbXMoKSBmb3IgaXQgaW4gKGFyciBvciBbXSldCiAgICB2b2RzLCBzZWVuID0gW10sIHNldCgpCiAgICBmb3IgdHlwLCBpdCBpbiBwYWlyczoKICAgICAgICBpZiBub3QgaXNpbnN0YW5jZShpdCwgZGljdCk6CiAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgcmF3ID0gaXQuZ2V0KCJ1cmwiKSBvciBpdC5nZXQoImxpbmsiKSBvciAiIgogICAgICAgIHB3ZCA9IGl0LmdldCgicGFzc3dvcmQiKSBvciAiIgogICAgICAgIHUsIHBhbiA9ICIiLCAiIgogICAgICAgIGZvciBuYW1lLCByeCBpbiBQQU5fUkVTOgogICAgICAgICAgICBtID0gcnguc2VhcmNoKHJhdykKICAgICAgICAgICAgaWYgbToKICAgICAgICAgICAgICAgIHUsIHBhbiA9IG0uZ3JvdXAoMCksIG5hbWUKICAgICAgICAgICAgICAgIGJyZWFrCiAgICAgICAgaWYgcGFuIG5vdCBpbiAoIlVDIiwgIuWkuOWFiyIsICLlsI/po57mnLoiLCAi6JOd5aWPIiwgIuenu+WKqOS6keebmCIpOgogICAgICAgICAgICBjb250aW51ZSAgIyDlhbbkvZnnvZHnm5jpnIDnmbvlvZXovazlrZjvvIzlhY3nmbvmkq3kuI3kuobvvIzkuI3lh7oKICAgICAgICBpZiBwd2QgYW5kICI/cHdkPSIgbm90IGluIHU6CiAgICAgICAgICAgIHUgKz0gZiI/cHdkPXtwd2R9IiAgIyDmj5Dlj5bnoIHlubbov5vpk77mjqXvvIzkuIvmuLjlkITlvJXmk47op6PmnpAv6aqM5pKt6YO96K6kCiAgICAgICAgaWYgdSBpbiBzZWVuOgogICAgICAgICAgICBjb250aW51ZQogICAgICAgIHNlZW4uYWRkKHUpCiAgICAgICAgdGl0bGUgPSByZS5zdWIociI8Lz9lbT4iLCAiIiwgaXQuZ2V0KCJub3RlIikgb3IgaXQuZ2V0KCJ0aXRsZSIpIG9yIGl0LmdldCgibmFtZSIpIG9yICIiKQogICAgICAgIF9jYWNoZV9saW5rX3RpdGxlKHUsIHRpdGxlKSAgICAgICAgICAgICAgIyDliaflkI3lhaXnvJPlrZjvvIzor6bmg4XpobXmmL7npLrnlKgKICAgICAgICB2b2RzLmFwcGVuZCh7InZvZF9pZCI6IHUsICJ2b2RfbmFtZSI6IHRpdGxlLnN0cmlwKCkgb3IgdSwgInZvZF9waWMiOiAiIiwKICAgICAgICAgICAgICAgICAgICAgInZvZF9yZW1hcmtzIjogKGl0LmdldCgiZGF0ZXRpbWUiKSBvciBpdC5nZXQoInRpbWUiKSBvciAiIilbOjE2XX0pCiAgICAgICAgaWYgbGVuKHZvZHMpID49IDMwOgogICAgICAgICAgICBicmVhawogICAgcmV0dXJuIHZvZHMKCgojIC0tLS0tIOaMh+WNl++8iHdvcmRwcmVzc++8iSAtLS0tLQpaSElOQU5fQ0FUUyA9IFt7Im4iOiAi5pyA5pawIiwgInYiOiAienVpeGluIn0sIHsibiI6ICLnlLXlvbEiLCAidiI6ICJkaWFueWluZyJ9LAogICAgICAgICAgICAgICB7Im4iOiAi5Ymn6ZuGIiwgInYiOiAianVqaSJ9LCB7Im4iOiAiVE9QMjUwIiwgInYiOiAidG9wMjUwIn1dCgoKZGVmIHpoaW5hbl9jYXRlZ29yeShzaXRlLCB0aWQsIHBnLCBleHRlbmQpOgogICAgIyBwZyDnlLEgVFZCb3gg5Lul5a2X56ym5Liy5Lyg5YWl77ya5YWI6L2sIGludO+8jOWQpuWImSBgcGcgPiAxYCDnm7TmjqUgVHlwZUVycm9y77yI5YiG57G7L+aQnOe0ouaVtOermeWkseaViO+8iQogICAgdHJ5OgogICAgICAgIHBnID0gbWF4KDEsIGludChwZyBvciAxKSkKICAgIGV4Y2VwdCAoVHlwZUVycm9yLCBWYWx1ZUVycm9yKToKICAgICAgICBwZyA9IDEKICAgIGNhdCA9IChleHRlbmQgb3Ige30pLmdldCgiY2F0ZUlkIikgb3IgInp1aXhpbiIKICAgIHVybCA9IGYie3NpdGVbJ3VybCddfS9ib29rcy97Y2F0fSIgKyAoZiIvcGFnZS97cGd9IiBpZiBwZyA+IDEgZWxzZSAiIikKICAgIGh0bWwgPSBodHRwX2dldChzaXRlWyJzZXNzaW9uIl0sIHVybCkKICAgIHJldHVybiBfd3BfcGFyc2Uoc2l0ZSwgaHRtbCkKCgpkZWYgemhpbmFuX3NlYXJjaChzaXRlLCBrZXksIHBnKToKICAgIHRyeToKICAgICAgICBwZyA9IG1heCgxLCBpbnQocGcgb3IgMSkpCiAgICBleGNlcHQgKFR5cGVFcnJvciwgVmFsdWVFcnJvcik6CiAgICAgICAgcGcgPSAxCiAgICBodG1sID0gaHR0cF9nZXQoc2l0ZVsic2Vzc2lvbiJdLCBmIntzaXRlWyd1cmwnXX0vP3M9e3F1b3RlKGtleSl9IiArIChmIiZwYWdlZD17cGd9IiBpZiBwZyA+IDEgZWxzZSAiIikpCiAgICByZXR1cm4gX3dwX3BhcnNlKHNpdGUsIGh0bWwpCgoKZGVmIF93cF9wYXJzZShzaXRlLCBodG1sKToKICAgIGlmIEJlYXV0aWZ1bFNvdXAgaXMgTm9uZToKICAgICAgICByZXR1cm4gW10KICAgIHNvdXAgPSBCZWF1dGlmdWxTb3VwKGh0bWwsICJodG1sLnBhcnNlciIpCiAgICB2b2RzID0gW10KICAgIGZvciBhIGluIHNvdXAuc2VsZWN0KCJhW2hyZWYqPScvYm9vayddIik6CiAgICAgICAgaHJlZiA9IGEuZ2V0KCJocmVmIiwgIiIpCiAgICAgICAgaWYgbm90IHJlLnNlYXJjaChyIi9ib29rW14vXSovXGQrW14vXSpcLmh0bWwkfC9ib29rcz8vXGQrIiwgaHJlZik6CiAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgaW1nID0gYS5zZWxlY3Rfb25lKCJpbWciKQogICAgICAgIHRpdGxlID0gYS5nZXQoInRpdGxlIikgb3IgKGltZy5nZXQoImFsdCIpIGlmIGltZyBlbHNlICIiKSBvciBhLmdldF90ZXh0KHN0cmlwPVRydWUpCiAgICAgICAgaWYgbm90IHRpdGxlIG9yIGxlbih0aXRsZSkgPCAyOgogICAgICAgICAgICBjb250aW51ZQogICAgICAgIHZvZHMuYXBwZW5kKHsidm9kX2lkIjogX2FicyhzaXRlWyJ1cmwiXSwgaHJlZiksICJ2b2RfbmFtZSI6IHRpdGxlLAogICAgICAgICAgICAgICAgICAgICAidm9kX3BpYyI6IChpbWcuZ2V0KCJzcmMiKSBvciBpbWcuZ2V0KCJkYXRhLXNyYyIpKSBpZiBpbWcgZWxzZSAiIiwKICAgICAgICAgICAgICAgICAgICAgInZvZF9yZW1hcmtzIjogIiJ9KQogICAgc2Vlbiwgb3V0ID0gc2V0KCksIFtdCiAgICBmb3IgdiBpbiB2b2RzOgogICAgICAgIGlmIHZbInZvZF9pZCJdIG5vdCBpbiBzZWVuOgogICAgICAgICAgICBzZWVuLmFkZCh2WyJ2b2RfaWQiXSkKICAgICAgICAgICAgb3V0LmFwcGVuZCh2KQogICAgcmV0dXJuIG91dAoKCiMgLS0tLS0g6Iqx5Zut77yIQW5pbWUgR2FyZGVu77ya5Yqo5ryr6Iqx5Zut6ZWc5YOP6IGa5ZCIIEFQSe+8jOWtl+W5lee7hOWOi+WItui1hOa6kOerme+8iSAtLS0tLQojIGRtaHkvbnlhYSDogZrlkIjplZzlg4/lrpjmlrnlvIDmlL4gQVBJ77yI5YWN55m75b2V77yJ77yaL3Jlc291cmNlcyDmkJzmoIfpopjvvIjlkKvlrZfluZXnu4Qv56OB5YqbL+Wkp+Wwj++8ie+8jAojIC9kZXRhaWwg5Ye6572R55uY6ZO+5o6l77yIR00tVGVhbSDnrYnlm73mvKvnu4Tmr4/luJbpg73luKblpLjlhYsvVUMv56e75YqoL+eZvuW6pi/ov4Xpm7fvvIkKCiMg5qCH6aKY5riF5rSX55So77ya5Y6L5Yi257uE5qCH6aKY6YeM5bi46KeB55qE6Z2e5Ymn5ZCN5qCH562+6K+N77yI5Ye6546w5Y2z6Lez6L+H6K+l5ous5Y+35q6177yJCl9HX1RBRyA9IHJlLmNvbXBpbGUociJeKD86XGR7NH18XGR7MSw0fVstfl1cZHsxLDR9fFxkezEsM318XGQrWy1dXGQrfFNcZHsyfUVcZHsyLDN9fEVcZHsxLDN9fCIKICAgICAgICAgICAgICAgICAgICByIkFWQ3xIRVZDfEFBQ3xGTEFDfEdCfEJJRzV8Q0hTfENIVHxKUE58RU5HfFdFQlJpcHxCRFJpcHxXRUJETHwiCiAgICAgICAgICAgICAgICAgICAgciIxMDgwUHw3MjBQfDIxNjBQfDQ4MFB8NEt8Mkt8SERSfDYwRlBTfOWbveivrXznsqTor618566A5L2TfOe5geS9k3znroDnuYF85Y+M6K+tfOWGheW1jHzlpJbmjIJ8IgogICAgICAgICAgICAgICAgICAgIHIi5a2X5bmVfOeUn+iCiXznhp/ogol8Q0h8SlB85YWo6ZuGfOWQiOmbhnzlroznu5N86L+e6L29fOeVquWJp3zlm73mvKt85pel5ryrfOWJp+WcuueJiHzliqjnlLt85ryr55S7fCIKICAgICAgICAgICAgICAgICAgICByIueJueaRhHzml6Xliad8576O5YmnfOWJp+mbhnznu7zoibp86Z+z5LmQfOa4uOaIj3zlhbbku5Z8VFZ8T1ZBfE9BRHxTUHxNb3ZpZXxOQ09QfE5DRUQpJCIsIHJlLkkpCiMg57uE5ZCNL+Wto+eVquiBmuWQiOivje+8iOOAkOaCoOWTiOeSg+e+veWtl+W5leekvuOAkeOAkDIwMjbnp4vlraPml6XliafjgJHov5nnsbvmsqHmnInnnJ/liaflkI3nmoTotYTmupDvvIkKX0dfR1JQID0gcmUuY29tcGlsZShyIig/OuWtl+W5leekvnzlrZfluZXnu4R85Yi25L2c57uEfOWOi+WItue7hHxSYXd8U3VifEZhbnN1YnxcZHs0fSg/OuaYpXzlpI9856eLfOWGrCkoPzrlraN85pawKSg/OuaXpeWJp3zml6XmvKt85paw55WqfOahoykpIiwgcmUuSSkKIyDnuq/pm4bmlbDmoIforrDvvIjnrKwwN+ivnS9FUDA1L+esrDE1Nembhu+8ieKAlOKAlOS4jeaYr+WJp+WQjQpfR19FUCA9IHJlLmNvbXBpbGUociJeKD8656ysP1xzKlxkezEsNH1ccypb6K+d6ZuG5pyf5ZueXXxFW1BwXT9cZHsxLDN9KSQiKQoKCmRlZiBfZ2FyZGVuX2NsZWFuX3RpdGxlKHRpdGxlKToKICAgICIiIuWOi+WItue7hOWujOaVtOagh+mimCDihpIg57qv5Ymn5ZCN77yI5Y2h54mHL+ivpuaDheaYvuekuueUqO+8jOWujOaVtOS/oeaBr+i/m+inkuagh+WSjOeugOS7i++8ieOAggogICAgW0dNLVRlYW1dW+Wbvea8q11b5LuZ6YCGXVtSZW5lZ2FkZSBJbW1vcnRhbF1bMjAyM11bLi4uXSDihpIg5LuZ6YCGCiAgICDjgJAyMDI256eL5a2j5pel5Ymn44CR6YCD44GS5aC044Gu44Gq44GE4oCmIOKGkiDpgIPjgZLloLTjga7jgarjgYTigKYKICAgIFtOaXgtUmF3c10g5L2Q5L2Q5pyo5LiO5paH6bif5bCP5ZOUIFNlYXNvbiAyIC8gLi4uIOKGkiDkvZDkvZDmnKjkuI7mlofpuJ/lsI/lk5QgU2Vhc29uIDIKICAgIOKYhSDpobrluo/vvJrikaDmi6zlj7flpJbmlofmnKzkvJjlhYjvvIjml6Xljovnu4TluLjmiorliaflkI3lhpnmi6zlj7flpJbvvInvvJvikaHmi6zlj7fmrrXot7Pov4fpppbkuKrnu4TlkI0r5qCH562+6K+N77ybCiAgICAgIOKRouWFnOW6leWJpeaOieaJgOacieaLrOWPt+Wjs+WGjeWPluWJqeS9meaWh+acrO+8iOadnOe7neWNoeeJh+WQjeW4puOAkOOAkeW8gOWktOeahOeijueJh+inguaEn++8iSIiIgogICAgaWYgbm90IHRpdGxlOgogICAgICAgIHJldHVybiAiIgogICAgcGxhaW4gPSByZS5zcGxpdChyIlxbW15cXV0qXF1844CQW17jgJFdKuOAkSIsIHRpdGxlKQogICAgcGxhaW4gPSBbcC5zdHJpcCgiIC1fwrd8L++9nFx0IikgZm9yIHAgaW4gcGxhaW4gaWYgcC5zdHJpcCgiIC1fwrd8L++9nFx0IildCiAgICBpZiBwbGFpbjoKICAgICAgICBjYW5kID0gcGxhaW5bMF0KICAgICAgICBjYW5kID0gcmUuc3ViKHIiW1xzXC3Ct10qKD86MTl8MjApXGR7Mn0kIiwgIiIsIGNhbmQpLnN0cmlwKCkKICAgICAgICBjYW5kID0gcmUuc3ViKHIiXHMq56ysP1xzKlxkezEsNH1ccypb6K+d6Kmx6ZuG5pyf5Zue5Y23XVxzKiQiLCAiIiwgY2FuZCkuc3RyaXAoKQogICAgICAgIGNhbmQgPSByZS5zcGxpdChyIlxzKlsv772cXVxzKiIsIGNhbmQpWzBdLnN0cmlwKCkKICAgICAgICBpZiBsZW4oY2FuZCkgPj0gMiBhbmQgbm90IF9HX0VQLm1hdGNoKGNhbmQpOgogICAgICAgICAgICByZXR1cm4gY2FuZFs6MzZdCiAgICAjIOaLrOWPt+aute+8muWFqOinkuOAkOOAkeS4jei3s+mmluS4qu+8m+WNiuinkltd6aaW5Liq5piv57uE5ZCN6Lez6L+HCiAgICBzZWdzID0gcmUuZmluZGFsbChyIuOAkChbXuOAkV17MSw0MH0p44CRIiwgdGl0bGUpICsgcmUuZmluZGFsbChyIlxbKFteXFtcXV17MSw0MH0pXF0iLCB0aXRsZSlbMTpdCiAgICBmb3IgcyBpbiBzZWdzOgogICAgICAgIHMgPSBzLnN0cmlwKCkKICAgICAgICBpZiBub3QgcyBvciBfR19UQUcubWF0Y2gocykgb3IgX0dfR1JQLnNlYXJjaChzKSBvciBfR19FUC5tYXRjaChzKToKICAgICAgICAgICAgY29udGludWUKICAgICAgICBpZiByZS5mdWxsbWF0Y2gociJbQS1aYS16MC05IFwtXSsiLCBzKSBhbmQgcGxhaW46CiAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgcmV0dXJuIHNbOjM2XQogICAgIyDlhZzlupXvvJrliaXmjonlvIDlpLTnmoTmi6zlj7flo7PvvIjjgJDnu4TlkI3jgJEvW+e7hOWQjV3vvInlj5bliankvZnmlofmnKwKICAgIHQgPSB0aXRsZS5zdHJpcCgpCiAgICB0ID0gcmUuc3ViKHIiXig/OlxbW15cXV0qXF1844CQW17jgJFdKuOAkSlccyoiLCAiIiwgdCkuc3RyaXAoKQogICAgaWYgdDoKICAgICAgICB0MiA9IHJlLnNwbGl0KHIiXHMqWy/vvZxdXHMqIiwgdClbMF0uc3RyaXAoKQogICAgICAgIGlmIGxlbih0MikgPj0gMiBhbmQgbm90IF9HX0VQLm1hdGNoKHQyKToKICAgICAgICAgICAgcmV0dXJuIHQyWzozNl0KICAgIHJldHVybiByZS5zdWIociJeW+OAkFxbXXxbXeOAkV0kIiwgIiIsIHRpdGxlLnN0cmlwKCkpWzozNl0KCgojIC0tLS0tIOa1t+aKpeS4iea6kO+8iEFuaUxpc3Qg4oaSIEtpdHN1IOKGkiBCYW5ndW1p77yM5YWo6YOoIDMwIOWIhumSn+e8k+WtmOWQq+acquWRveS4rei0n+e8k+WtmO+8iSAtLS0tLQpfR19QT1NURVJfQ0FDSEUgPSB7fQoKCmRlZiBfYWxfY292ZXIobmFtZSk6CiAgICAiIiJBbmlMaXN0IEdyYXBoUUzvvJrlm73mvKvkuK3mlofmoIfpopjlkb3kuK3mnoHkvbPvvIjku5npgIYv5Yeh5Lq65L+u5LuZ5LygL+aXoOiBjOi9rOeUn+mDveacieWumOaWueadoeebru+8iSIiIgogICAgdHJ5OgogICAgICAgIHIgPSByZXF1ZXN0cy5wb3N0KCJodHRwczovL2dyYXBocWwuYW5pbGlzdC5jbyIsIHRpbWVvdXQ9NiwKICAgICAgICAgICAgICAgICAgICAgICAgICBqc29uPXsicXVlcnkiOiAncXVlcnkoJHM6U3RyaW5nKXtQYWdlKHBlclBhZ2U6MSl7bWVkaWEoc2VhcmNoOiRzLHR5cGU6QU5JTUUpe2NvdmVySW1hZ2V7bGFyZ2V9fX19JywKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAidmFyaWFibGVzIjogeyJzIjogbmFtZX19LAogICAgICAgICAgICAgICAgICAgICAgICAgIGhlYWRlcnM9eyJVc2VyLUFnZW50IjogTU9CSUxFX1VBLCAiQ29udGVudC1UeXBlIjogImFwcGxpY2F0aW9uL2pzb24ifSkKICAgICAgICBtZWQgPSByLmpzb24oKVsiZGF0YSJdWyJQYWdlIl1bIm1lZGlhIl0KICAgICAgICBpZiBtZWQ6CiAgICAgICAgICAgIHUgPSAobWVkWzBdLmdldCgiY292ZXJJbWFnZSIpIG9yIHt9KS5nZXQoImxhcmdlIikgb3IgIiIKICAgICAgICAgICAgaWYgdS5zdGFydHN3aXRoKCJodHRwIik6CiAgICAgICAgICAgICAgICByZXR1cm4gdQogICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICBwYXNzCiAgICByZXR1cm4gIiIKCgpkZWYgX2tpdHN1X2NvdmVyKG5hbWUpOgogICAgIiIiS2l0c3XvvJrml6XmvKvkuK3mlofmoIfpopjlkb3kuK3njofkuI3plJnvvIjokazpgIHnmoToipnojonojrIg4oaSIFNvdXNvdSBubyBGcmllcmVuIOWumOaWueadoeebru+8iSIiIgogICAgdHJ5OgogICAgICAgIHIgPSByZXF1ZXN0cy5nZXQoImh0dHBzOi8va2l0c3UuaW8vYXBpL2VkZ2UvYW5pbWUiLCB0aW1lb3V0PTYsCiAgICAgICAgICAgICAgICAgICAgICAgICBwYXJhbXM9eyJmaWx0ZXJbdGV4dF0iOiBuYW1lLCAicGFnZVtsaW1pdF0iOiAxfSwKICAgICAgICAgICAgICAgICAgICAgICAgIGhlYWRlcnM9eyJVc2VyLUFnZW50IjogTU9CSUxFX1VBLCAiQWNjZXB0IjogImFwcGxpY2F0aW9uL3ZuZC5hcGkranNvbiJ9KQogICAgICAgIGQgPSByLmpzb24oKS5nZXQoImRhdGEiKSBvciBbXQogICAgICAgIGlmIGQ6CiAgICAgICAgICAgIHUgPSAoKGRbMF0uZ2V0KCJhdHRyaWJ1dGVzIikgb3Ige30pLmdldCgicG9zdGVySW1hZ2UiKSBvciB7fSkuZ2V0KCJsYXJnZSIpIG9yICIiCiAgICAgICAgICAgIGlmIHUuc3RhcnRzd2l0aCgiaHR0cCIpOgogICAgICAgICAgICAgICAgcmV0dXJuIHUKICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgcGFzcwogICAgcmV0dXJuICIiCgoKZGVmIF9iZ21fY292ZXIobmFtZSk6CiAgICAiIiJCYW5ndW1p77ya5Lit5paH5qCH6aKY6KaG55uW5pyA5YWo77yb6YOo5YiG572R57uc6L+e5LiN5LiK5pe2IDMg56eS5b+r6YCf5pS+5byD5LiN5ouW57SvIiIiCiAgICB0cnk6CiAgICAgICAgciA9IHJlcXVlc3RzLnBvc3QoImh0dHBzOi8vYXBpLmJnbS50di92MC9zZWFyY2gvc3ViamVjdD9wYWdlPTEmbGltaXQ9MyIsIHRpbWVvdXQ9MywKICAgICAgICAgICAgICAgICAgICAgICAgICBqc29uPXsia2V5d29yZCI6IG5hbWUsICJmaWx0ZXIiOiB7InR5cGUiOiAyfX0sCiAgICAgICAgICAgICAgICAgICAgICAgICAgaGVhZGVycz17IlVzZXItQWdlbnQiOiBNT0JJTEVfVUEsICJDb250ZW50LVR5cGUiOiAiYXBwbGljYXRpb24vanNvbiJ9KQogICAgICAgIGl0ZW1zID0gci5qc29uKCkuZ2V0KCJkYXRhIikgb3IgW10KICAgICAgICBpZiBpdGVtczoKICAgICAgICAgICAgaW1nID0gaXRlbXNbMF0uZ2V0KCJpbWFnZXMiKSBvciB7fQogICAgICAgICAgICB1ID0gaW1nLmdldCgibGFyZ2UiKSBvciBpbWcuZ2V0KCJjb21tb24iKSBvciAiIgogICAgICAgICAgICBpZiB1LnN0YXJ0c3dpdGgoImh0dHAiKToKICAgICAgICAgICAgICAgIHJldHVybiB1CiAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgIHBhc3MKICAgIHJldHVybiAiIgoKCmRlZiBfZ2FyZGVuX3Bvc3RlcihuYW1lKToKICAgICIiIuWJp+WQjSDihpIg5rW35oqlIFVSTO+8iOaLv+S4jeWIsOi/lOWbniAiIu+8jOWNoeeJh+mAgOWNoOS9jeWbvu+8jOS4jeaKm+mUmeS4jeaLluaFouWHuuWIl+ihqO+8ieOAggogICAg5YCZ6YCJ6K+N77ya5Y6f5ZCNICsg5Y675o6J44CM56ysWOWtoy9TZWFzb24gTuOAjeWQjue8gOeJiO+8iFMyIOexu+ajgOe0ouW4uOW4puWQjue8gOafpeS4jeWIsO+8iSIiIgogICAgaWYgbm90IG5hbWU6CiAgICAgICAgcmV0dXJuICIiCiAgICBrZXkgPSBzdHIobmFtZSkuc3RyaXAoKQogICAgaWYga2V5IGluIF9HX1BPU1RFUl9DQUNIRToKICAgICAgICByZXR1cm4gX0dfUE9TVEVSX0NBQ0hFW2tleV0KICAgIGNhbmRzID0gW2tleV0KICAgIGtleSA9IHJlLnN1YihyIlxzKuesrD9ccypcZHsxLDR9XHMqW+ivneipsembhuacn+WbnuWNt11ccyokIiwgIiIsIGtleSkuc3RyaXAoKSBvciBrZXkKICAgIHN0ID0gcmUuc3ViKHIiXHMqKD8656ysXHMqXGQrXHMqW+Wto+mDqF18U2Vhc29uXHMqXGQrfFNcZHsxLDJ9KVxzKiQiLCAiIiwga2V5KS5zdHJpcCgpCiAgICBpZiBzdCBhbmQgc3QgIT0ga2V5OgogICAgICAgIGNhbmRzLmFwcGVuZChzdCkKICAgIHBpYyA9ICIiCiAgICBmb3IgY2FuZCBpbiBjYW5kczoKICAgICAgICBmb3IgZm4gaW4gKF9hbF9jb3ZlciwgX2tpdHN1X2NvdmVyLCBfYmdtX2NvdmVyKToKICAgICAgICAgICAgcGljID0gZm4oY2FuZCkKICAgICAgICAgICAgaWYgcGljOgogICAgICAgICAgICAgICAgYnJlYWsKICAgICAgICBpZiBwaWM6CiAgICAgICAgICAgIGJyZWFrCiAgICBfR19QT1NURVJfQ0FDSEVba2V5XSA9IHBpYyAgICAgICAgIyDmnKrlkb3kuK3kuZ/nvJPlrZjvvIjotJ/nvJPlrZggMzAg5YiG6ZKf5YaF5LiN6YeN5p+l77yJCiAgICByZXR1cm4gcGljCgoKZGVmIF9nYXJkZW5fZ2V0KHNpdGUsIHBhdGgsIHRpbWVvdXQ9OCk6CiAgICAiIiLoirHlm60gQVBJIEdFVCDihpIgZGljdCAvIE5vbmXvvIhqc29uIOino+aekOWksei0peaMieWksei0peWkhOeQhu+8iSIiIgogICAgdHJ5OgogICAgICAgIHR4dCA9IGh0dHBfZ2V0KHNpdGVbInNlc3Npb24iXSwgc2l0ZVsidXJsIl0gKyBwYXRoLCB0aW1lb3V0PXRpbWVvdXQsCiAgICAgICAgICAgICAgICAgICAgICAgaGVhZGVycz17IkFjY2VwdCI6ICJhcHBsaWNhdGlvbi9qc29uIn0pCiAgICAgICAgaWYgdHh0OgogICAgICAgICAgICByZXR1cm4ganNvbi5sb2Fkcyh0eHQpCiAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgIHBhc3MKICAgIHJldHVybiBOb25lCgoKZGVmIF9nYXJkZW5fdm9kcyhkYXRhLCBwb3N0ZXI9IiIpOgogICAgIiIi5p2h55uuIOKGkiDlsZXnpLrliJfooajvvJrljaHniYflj6rmmL7liaflkI3vvIjlpb3orqTvvInvvIzlrozmlbTljovliLbkv6Hmga/ov5vop5LmoIfvvJsKICAgIHBvc3Rlcu+8muaQnOe0ouWcuuaZr+S4gOasoeafpeWlveS8oOWFpe+8iOWQjOWJp+i1hOa6kOWFseeUqOS4gOW8oOa1t+aKpe+8iSIiIgogICAgdm9kcyA9IFtdCiAgICBpZiBub3QgZGF0YSBvciBub3QgaXNpbnN0YW5jZShkYXRhLCBkaWN0KToKICAgICAgICByZXR1cm4gdm9kcwogICAgZm9yIGl0IGluIChkYXRhLmdldCgicmVzb3VyY2VzIikgb3IgW10pOgogICAgICAgIGZhbnN1YiA9ICgoaXQuZ2V0KCJmYW5zdWIiKSBvciB7fSkuZ2V0KCJuYW1lIikgb3IgIiIpCiAgICAgICAgc3ogPSAoaXQuZ2V0KCJzaXplIikgb3IgMCkgLyAxMDczNzQxODI0CiAgICAgICAgZnVsbCA9IGl0LmdldCgidGl0bGUiKSBvciAiIgogICAgICAgIGNsZWFuID0gX2dhcmRlbl9jbGVhbl90aXRsZShmdWxsKQogICAgICAgIHJlbWFyayA9ICIlcyB8ICVzIHwgJS4xZkdCIiAlIChmYW5zdWIgb3IgIuWOi+WItue7hCIsIGl0LmdldCgidHlwZSIpIG9yICLliqjnlLsiLCBzeikKICAgICAgICBwcm8gPSBpdC5nZXQoInByb3ZpZGVyIikgb3IgImRtaHkiCiAgICAgICAgcGlkID0gaXQuZ2V0KCJwcm92aWRlcklkIikgb3IgaXQuZ2V0KCJpZCIpCiAgICAgICAgdm9kcy5hcHBlbmQoeyJ2b2RfaWQiOiAiZzolczolcyIgJSAocHJvLCBwaWQpLAogICAgICAgICAgICAgICAgICAgICAidm9kX25hbWUiOiBjbGVhbiBvciBmdWxsWzoyNF0sCiAgICAgICAgICAgICAgICAgICAgICJ2b2RfcGljIjogcG9zdGVyLCAidm9kX3JlbWFya3MiOiByZW1hcmt9KQogICAgcmV0dXJuIHZvZHMKCgpkZWYgZ2FyZGVuX3NlYXJjaChzaXRlLCBrZXksIHBnKToKICAgIHBnID0gaW50KHBnIG9yIDEpCiAgICBkYXRhID0gX2dhcmRlbl9nZXQoc2l0ZSwgZiIvcmVzb3VyY2VzP3NlYXJjaD17cXVvdGUoa2V5KX0mcGFnZVNpemU9MzAmcGFnZT17cGd9IikKICAgICMg5pCc57Si57uT5p6c5Z+65pys5ZCM5YmnIOKGkiDkuIDmrKEgYmFuZ3VtaSDljLnphY3lhajpobXlhbHnlKjmtbfmiqXvvIjlpLHotKXpgIDljaDkvY3vvIkKICAgIHBvc3RlciA9IF9nYXJkZW5fcG9zdGVyKGtleSkgaWYgKGRhdGEgb3Ige30pLmdldCgicmVzb3VyY2VzIikgZWxzZSAiIgogICAgcmV0dXJuIF9nYXJkZW5fdm9kcyhkYXRhIG9yIHt9LCBwb3N0ZXIpCgoKZGVmIGdhcmRlbl9jYXRlZ29yeShzaXRlLCB0aWQsIHBnLCBleHRlbmQpOgogICAgcGcgPSBpbnQocGcgb3IgMSkKICAgIGNhdCA9IChleHRlbmQgb3Ige30pLmdldCgiY2F0ZUlkIikgb3IgIiIKICAgIHEgPSBmIi9yZXNvdXJjZXM/cGFnZVNpemU9MzAmcGFnZT17cGd9IgogICAgaWYgY2F0IGFuZCBjYXQgIT0gImFsbCIgYW5kIHJlLmZ1bGxtYXRjaChyIltcdTRlMDAtXHU5ZmZmXXsyLDR9Iiwgc3RyKGNhdCkpOgogICAgICAgIHEgKz0gIiZ0eXBlPSIgKyBxdW90ZShjYXQpCiAgICBkYXRhID0gX2dhcmRlbl9nZXQoc2l0ZSwgcSkKICAgIHZvZHMgPSBfZ2FyZGVuX3ZvZHMoZGF0YSBvciB7fSkKICAgICMg5YiG57G76aG16YCQ5p2h6KGl5rW35oql77ya5bm25Y+R5p+lICsgNiDnp5Lnoazml7bpmZDvvIjnvJPlrZjlkb3kuK3nmoTnp5Llm57vvIzlm57nnIvnv7vpobXkuI3lho3nrYnlvoXvvIkKICAgIGlmIHZvZHM6CiAgICAgICAgbmFtZXMgPSBbdlsidm9kX25hbWUiXSBmb3IgdiBpbiB2b2RzXQogICAgICAgIHRyeToKICAgICAgICAgICAgZXggPSBUaHJlYWRQb29sRXhlY3V0b3IobWF4X3dvcmtlcnM9NikKICAgICAgICAgICAgZnV0cyA9IHtleC5zdWJtaXQoX2dhcmRlbl9wb3N0ZXIsIG4pOiBuIGZvciBuIGluIGRpY3QuZnJvbWtleXMobmFtZXMpfQogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICBkb25lLCBfID0gd2FpdChsaXN0KGZ1dHMpLCB0aW1lb3V0PTYpCiAgICAgICAgICAgIGZpbmFsbHk6CiAgICAgICAgICAgICAgICBleC5zaHV0ZG93bih3YWl0PUZhbHNlKQogICAgICAgICAgICBwaWNzID0ge2Z1dHNbZl06IGYucmVzdWx0KCkgZm9yIGYgaW4gZG9uZSBpZiBmLmRvbmUoKSBhbmQgbm90IGYuY2FuY2VsbGVkKCl9CiAgICAgICAgICAgIGZvciB2IGluIHZvZHM6CiAgICAgICAgICAgICAgICB2WyJ2b2RfcGljIl0gPSBwaWNzLmdldCh2WyJ2b2RfbmFtZSJdKSBvciAiIgogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHBhc3MKICAgIHJldHVybiB2b2RzCgoKZGVmIGdhcmRlbl9kZXRhaWwoc2l0ZSwgcmVhbF9pZCk6CiAgICAiIiJyZWFsX2lkID0gZzpwcm92aWRlcjpwcm92aWRlcklkIOKGkiAo572R55uY6ZO+5o6l6ZuG5ZCILCDmoIfpopgsIOeugOS7iynjgIIKICAgIOKYhSDnvZHnm5jpk77mjqXnlKggX2V4dHJhY3RfcGFucyDmiavor6bmg4UgSlNPTiDlhajmlofvvIjml6fniYjosIPkuobkuI3lrZjlnKjnmoQgX3BhbnNfZnJvbV9odG1s77yMCiAgICAgIE5hbWVFcnJvciDooqvlkJ4g4oaSIOivpuaDheawuOi/nOepuiDihpIg54K55Y2h54mH5pKt5pS+5LiN5LqG77yJ77yb56e75Yqo5LqR55uY6ZO+IHNoYXJld2ViLyMvdy9pL3h4CiAgICAgIOW4piAjIOWPt++8jFBBTl9SRVMg55qE56e75Yqo5LqR55uY5q2j5YiZ77yIc2hhcmV3ZWIvIz8vP3c/L2kv77yJ6IO95ZCD5LiLIiIiCiAgICBwYXJ0cyA9IHN0cihyZWFsX2lkKS5zcGxpdCgiOiIpCiAgICBpZiBsZW4ocGFydHMpIDwgMzoKICAgICAgICByZXR1cm4ge30sICIiLCAiIgogICAgZGF0YSA9IF9nYXJkZW5fZ2V0KHNpdGUsIGYiL2RldGFpbC97cGFydHNbMV19L3twYXJ0c1syXX0iKQogICAgaWYgbm90IGRhdGE6CiAgICAgICAgcmV0dXJuIHt9LCAiIiwgIiIKICAgIHJlcyA9IGRhdGEuZ2V0KCJyZXNvdXJjZSIpIG9yIHt9CiAgICB0aXRsZSA9IHJlcy5nZXQoInRpdGxlIikgb3IgIiIKICAgIGZhbnN1YiA9ICgocmVzLmdldCgiZmFuc3ViIikgb3Ige30pLmdldCgibmFtZSIpIG9yICIiKQogICAgc3ogPSAocmVzLmdldCgic2l6ZSIpIG9yIDApIC8gMTA3Mzc0MTgyNAogICAgY29udGVudCA9ICIlcyB8ICUuMWZHQlxuJXMiICUgKGZhbnN1YiBvciAi5Y6L5Yi257uEIiwgc3osIHRpdGxlKQogICAgcGFucyA9IF9leHRyYWN0X3BhbnMoanNvbi5kdW1wcyhkYXRhLCBlbnN1cmVfYXNjaWk9RmFsc2UpKQogICAgcmV0dXJuIHBhbnMsIF9nYXJkZW5fY2xlYW5fdGl0bGUodGl0bGUpIG9yIHRpdGxlLCBjb250ZW50CgoKIyAtLS0tLSDliqjmvKvoirHlm63vvIhkbWh5IOWumOaWuemVnOWDj+ebtOi/nu+8muiKseWbrSBBUEkg55qE5Y6f5aeL5rqQ77yM6Zu254is6Jmr5bu26L+f77yJLS0tLS0KIyDoirHlm60oYW5pbWVzLmdhcmRlbinnmoQgZG1oeSDmupDmnInniKzomavlu7bov5/jgIFBUEkg5YG25Y+R5oq96aOO77yb6L+Z6YeM55u06L+eIGRtaHkg5a6Y5pa56ZWc5YOP77yMCiMg5YaF5a655ZCM5rqQ77yIR00tVGVhbSDnrYnnu4TnmoTluJblrZDlhajluKblpLjlhYsvVUMv56e75YqoL+eZvuW6pi/ov4Xpm7fnm5jpk77vvInvvIzmoIfpopjmuIXmtJcv5rW35oql5aSN55So6Iqx5Zut6YC76L6RCmRlZiBfZG1oeV9wYXJzZShzaXRlLCBodG1sLCBwb3N0ZXI9IiIpOgogICAgIiIiZG1oeSDluJblrZDliJfooajpobUg4oaSIHZvZHPvvJrmoIfpopjpk77mjqXlnKggdGQudGl0bGUg55u05LiLIDxhIGhyZWY9L3RvcGljcy92aWV3Lz4iIiIKICAgIHZvZHMgPSBbXQogICAgaWYgbm90IGh0bWwgb3IgQmVhdXRpZnVsU291cCBpcyBOb25lOgogICAgICAgIHJldHVybiB2b2RzCiAgICBzb3VwID0gQmVhdXRpZnVsU291cChodG1sLCAiaHRtbC5wYXJzZXIiKQogICAgZm9yIGEgaW4gc291cC5zZWxlY3QoInRkLnRpdGxlID4gYVtocmVmKj0nL3RvcGljcy92aWV3LyddIik6CiAgICAgICAgdGl0bGUgPSBhLmdldF90ZXh0KHN0cmlwPVRydWUpCiAgICAgICAgaHJlZiA9IGEuZ2V0KCJocmVmIiwgIiIpCiAgICAgICAgaWYgbm90IHRpdGxlIG9yIG5vdCBocmVmOgogICAgICAgICAgICBjb250aW51ZQogICAgICAgIHVybCA9IGhyZWYgaWYgaHJlZi5zdGFydHN3aXRoKCJodHRwIikgZWxzZSBzaXRlWyJ1cmwiXSArIGhyZWYKICAgICAgICB0ciA9IGEuZmluZF9wYXJlbnQoInRyIikKICAgICAgICB0ZHMgPSB0ci5maW5kX2FsbCgidGQiKSBpZiB0ciBlbHNlIFtdCiAgICAgICAgZGF0ZSA9ICh0ZHNbMF0uZ2V0X3RleHQoc3RyaXA9VHJ1ZSkgb3IgIiIpWzoxMF0gaWYgdGRzIGVsc2UgIiIKICAgICAgICB0eXAgPSAodGRzWzFdLmdldF90ZXh0KHN0cmlwPVRydWUpIG9yICIiKSBpZiBsZW4odGRzKSA+IDEgZWxzZSAiIgogICAgICAgIHRlYW0gPSAiIgogICAgICAgIGlmIHRyOgogICAgICAgICAgICB0ZyA9IHRyLnNlbGVjdF9vbmUoInNwYW4udGFnIGEiKQogICAgICAgICAgICB0ZWFtID0gdGcuZ2V0X3RleHQoc3RyaXA9VHJ1ZSkgaWYgdGcgZWxzZSAiIgogICAgICAgIHZvZHMuYXBwZW5kKHsidm9kX2lkIjogdXJsLAogICAgICAgICAgICAgICAgICAgICAidm9kX25hbWUiOiBfZ2FyZGVuX2NsZWFuX3RpdGxlKHRpdGxlKSBvciB0aXRsZVs6MjRdLAogICAgICAgICAgICAgICAgICAgICAidm9kX3BpYyI6IHBvc3RlciwKICAgICAgICAgICAgICAgICAgICAgInZvZF9yZW1hcmtzIjogIiVzIHwgJXMgfCAlcyIgJSAodGVhbSBvciAiLSIsIHR5cCBvciAiLSIsIGRhdGUpfSkKICAgIHJldHVybiB2b2RzWzo0MF0KCgpkZWYgZG1oeV9zZWFyY2goc2l0ZSwga2V5LCBwZyk6CiAgICBodG1sID0gaHR0cF9nZXQoc2l0ZVsic2Vzc2lvbiJdLCBmIntzaXRlWyd1cmwnXX0vdG9waWNzL2xpc3Q/a2V5d29yZD17cXVvdGUoa2V5KX0mcGFnZT17cGd9IiwgdGltZW91dD0xNSkKICAgIHBvc3RlciA9IF9nYXJkZW5fcG9zdGVyKGtleSkgaWYgaHRtbCBlbHNlICIiICAgICMg5ZCM5Ymn5pW06aG15YWx55So5LiA5byg77yI5aSN55So6Iqx5Zut57yT5a2Y77yJCiAgICByZXR1cm4gX2RtaHlfcGFyc2Uoc2l0ZSwgaHRtbCwgcG9zdGVyKQoKCmRlZiBkbWh5X2NhdGVnb3J5KHNpdGUsIHRpZCwgcGcsIGV4dGVuZCk6CiAgICBjYXQgPSAoZXh0ZW5kIG9yIHt9KS5nZXQoImNhdGVJZCIpIG9yICIiCiAgICBpZiBjYXQgYW5kIGNhdCAhPSAiYWxsIjoKICAgICAgICB1cmwgPSBmIntzaXRlWyd1cmwnXX0vdG9waWNzL2xpc3Qvc29ydF9pZC97Y2F0fS9wYWdlL3twZ30iCiAgICBlbHNlOgogICAgICAgIHVybCA9IGYie3NpdGVbJ3VybCddfS90b3BpY3MvbGlzdD9wYWdlPXtwZ30iCiAgICBodG1sID0gaHR0cF9nZXQoc2l0ZVsic2Vzc2lvbiJdLCB1cmwsIHRpbWVvdXQ9MTUpCiAgICByZXR1cm4gX2RtaHlfcGFyc2Uoc2l0ZSwgaHRtbCkKCgpkZWYgZG1oeV9kZXRhaWwoc2l0ZSwgcmVhbF9pZCk6CiAgICAiIiJyZWFsX2lkID0g5biW5a2Q57ud5a+5IFVSTCDihpIgKOebmOmTvumbhuWQiCwg5Ymn5ZCNLCDlrozmlbTmoIfpopjnroDku4spIiIiCiAgICBodG1sID0gaHR0cF9nZXQoc2l0ZVsic2Vzc2lvbiJdLCByZWFsX2lkLCB0aW1lb3V0PTE1KQogICAgaWYgbm90IGh0bWw6CiAgICAgICAgcmV0dXJuIHt9LCAiIiwgIiIKICAgIHRpdGxlID0gIiIKICAgIGlmIEJlYXV0aWZ1bFNvdXAgaXMgbm90IE5vbmU6CiAgICAgICAgc291cCA9IEJlYXV0aWZ1bFNvdXAoaHRtbCwgImh0bWwucGFyc2VyIikKICAgICAgICBoID0gc291cC5zZWxlY3Rfb25lKCJoMyIpIG9yIHNvdXAuc2VsZWN0X29uZSgiaDEiKQogICAgICAgIHRpdGxlID0gaC5nZXRfdGV4dChzdHJpcD1UcnVlKSBpZiBoIGVsc2UgIiIKICAgIHBhbnMgPSBfZXh0cmFjdF9wYW5zKGh0bWwpCiAgICByZXR1cm4gcGFucywgX2dhcmRlbl9jbGVhbl90aXRsZSh0aXRsZSkgb3IgdGl0bGUsIHRpdGxlCgoKCgpkZWYgX21peF9kbWh5X3NpdGUoc2l0ZSk6CiAgICAiIiJnYXJkZW5taXgg55qE5Yqo5ryr6Iqx5Zut5a2Q56uZ77ya5YWx55SoIHNlc3Npb27vvIzmh5LmjqLmtYsgZG1oeSDplZzlg4/vvIjluKbnvJPlrZjvvIkiIiIKICAgIHN1YiA9IHNpdGUuZ2V0KCJfZG1oeV9zdWIiKQogICAgaWYgbm90IHN1YjoKICAgICAgICBzdWIgPSB7ImlkIjogc2l0ZVsiaWQiXSwgInR5cGUiOiAiZG1oeSIsICJzaXRlIjogc2l0ZS5nZXQoImRtaHlfc2l0ZSIpIG9yIFtdLAogICAgICAgICAgICAgICAic2Vzc2lvbiI6IHNpdGVbInNlc3Npb24iXX0KICAgICAgICBfZW5zdXJlX3VybChzdWIpCiAgICAgICAgc2l0ZVsiX2RtaHlfc3ViIl0gPSBzdWIKICAgIHJldHVybiBzdWIKCgpkZWYgZ2FyZGVubWl4X3NlYXJjaChzaXRlLCBrZXksIHBnKToKICAgICIiIuiKseWbrSvliqjmvKvoirHlm63lkIjlubbmkJzntKLvvJrkuKTovrnlubblj5HvvIzliqjmvKvoirHlm63nmoTnu5Pmnpwgdm9kX2lkIOWKoCBkbWh5Ojog5YmN57yA77yI6K+m5oOF5o2u5q2k5YiG5rWB77yJIiIiCiAgICBvdXQgPSBbXQogICAgZGVmIF9kbWh5KCk6CiAgICAgICAgdHJ5OgogICAgICAgICAgICB2cyA9IGRtaHlfc2VhcmNoKF9taXhfZG1oeV9zaXRlKHNpdGUpLCBrZXksIHBnKQogICAgICAgICAgICBmb3IgdiBpbiB2cyBvciBbXToKICAgICAgICAgICAgICAgIHZbInZvZF9pZCJdID0gImRtaHk6OiIgKyBzdHIodi5nZXQoInZvZF9pZCIsICIiKSkKICAgICAgICAgICAgICAgIHZbInZvZF9yZW1hcmtzIl0gPSAi5Yqo5ryr6Iqx5ZutICIgKyAodi5nZXQoInZvZF9yZW1hcmtzIikgb3IgIiIpCiAgICAgICAgICAgIHJldHVybiB2cyBvciBbXQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHJldHVybiBbXQogICAgd2l0aCBUaHJlYWRQb29sRXhlY3V0b3IobWF4X3dvcmtlcnM9MikgYXMgZXg6CiAgICAgICAgZjEgPSBleC5zdWJtaXQoZ2FyZGVuX3NlYXJjaCwgc2l0ZSwga2V5LCBwZykKICAgICAgICBmMiA9IGV4LnN1Ym1pdChfZG1oeSkKICAgICAgICB0cnk6CiAgICAgICAgICAgIG91dCArPSBmMS5yZXN1bHQoKSBvciBbXQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHBhc3MKICAgICAgICBvdXQgKz0gZjIucmVzdWx0KCkKICAgIHJldHVybiBvdXQKCgpkZWYgZ2FyZGVubWl4X2NhdGVnb3J5KHNpdGUsIHRpZCwgcGcsIGV4dGVuZCk6CiAgICAiIiLliIbnsbvmjIkgY2F0ZUlkIOWJjee8gOWIhua1ge+8mmQ6KiDihpIg5Yqo5ryr6Iqx5Zut77ybZzoqIOaIluaXoCDihpIg6Iqx5ZutIiIiCiAgICBleHQgPSBkaWN0KGV4dGVuZCBvciB7fSkKICAgIGNhdCA9IGV4dC5nZXQoImNhdGVJZCIpIG9yICIiCiAgICBpZiBjYXQuc3RhcnRzd2l0aCgiZDoiKToKICAgICAgICBleHRbImNhdGVJZCJdID0gY2F0WzI6XQogICAgICAgIHZzID0gZG1oeV9jYXRlZ29yeShfbWl4X2RtaHlfc2l0ZShzaXRlKSwgdGlkLCBwZywgZXh0KQogICAgICAgIGZvciB2IGluIHZzIG9yIFtdOgogICAgICAgICAgICB2WyJ2b2RfaWQiXSA9ICJkbWh5OjoiICsgc3RyKHYuZ2V0KCJ2b2RfaWQiLCAiIikpCiAgICAgICAgICAgIHZbInZvZF9yZW1hcmtzIl0gPSAi5Yqo5ryr6Iqx5ZutICIgKyAodi5nZXQoInZvZF9yZW1hcmtzIikgb3IgIiIpCiAgICAgICAgcmV0dXJuIHZzIG9yIFtdCiAgICBpZiBjYXQuc3RhcnRzd2l0aCgiZzoiKToKICAgICAgICBleHRbImNhdGVJZCJdID0gY2F0WzI6XQogICAgcmV0dXJuIGdhcmRlbl9jYXRlZ29yeShzaXRlLCB0aWQsIHBnLCBleHQpCgoKIyAtLS0tLSDlj4zmmJ/vvIhzdGFyMi5jbu+8iSAtLS0tLQpkZWYgc2h1YW5neGluZ19zZWFyY2goc2l0ZSwga2V5LCBwZyk6CiAgICBodG1sID0gaHR0cF9nZXQoc2l0ZVsic2Vzc2lvbiJdLCBmIntzaXRlWyd1cmwnXX0vc2VhcmNoLz9rZXl3b3JkPXtxdW90ZShrZXkpfSZwYWdlPXtwZ30iKQogICAgcmV0dXJuIF9odG1sX2xpbmtfcGFyc2Uoc2l0ZSwgaHRtbCkKCgpkZWYgc2h1YW5neGluZ19jYXRlZ29yeShzaXRlLCB0aWQsIHBnLCBleHRlbmQpOgogICAgaHRtbCA9IGh0dHBfZ2V0KHNpdGVbInNlc3Npb24iXSwgZiJ7c2l0ZVsndXJsJ119Lz9wYWdlPXtwZ30iKQogICAgcmV0dXJuIF9odG1sX2xpbmtfcGFyc2Uoc2l0ZSwgaHRtbCkKCgpkZWYgX2h0bWxfbGlua19wYXJzZShzaXRlLCBodG1sKToKICAgIGlmIEJlYXV0aWZ1bFNvdXAgaXMgTm9uZToKICAgICAgICByZXR1cm4gW10KICAgIHNvdXAgPSBCZWF1dGlmdWxTb3VwKGh0bWwsICJodG1sLnBhcnNlciIpCiAgICB2b2RzLCBzZWVuID0gW10sIHNldCgpCiAgICBmb3IgYSBpbiBzb3VwLmZpbmRfYWxsKCJhIiwgaHJlZj1UcnVlKToKICAgICAgICBocmVmID0gYVsiaHJlZiJdCiAgICAgICAgaWYgaHJlZi5zdGFydHN3aXRoKCgiamF2YXNjcmlwdCIsICIjIiwgIm1haWx0byIpKToKICAgICAgICAgICAgY29udGludWUKICAgICAgICAjIOWPquimgeadoeebrumhte+8iC9kbS80ODEuaHRtbCDov5nnsbvluKbmlbDlrZfnmoQgLmh0bWzvvInvvIzlr7zoiKov5qCP55uu6aaW6aG177yIL3hnL+OAgS9qdS/vvInlhajpg6jkuKLmjonvvIwKICAgICAgICAjIOaXp+eJiOaKiuWvvOiIquW9k+e7k+aenO+8jOWHuueOsOS6huKAnOS7iuaXpeabtOaWsOKAnei/meenjeWBh+adoeebrgogICAgICAgIGlmIG5vdCByZS5zZWFyY2gociIvW2EtekEtWl17MSw0fS9cZCtcLmh0bWwkIiwgaHJlZikgYW5kIG5vdCByZS5zZWFyY2gociIvXGQrXC5odG1sJCIsIGhyZWYpOgogICAgICAgICAgICBjb250aW51ZQogICAgICAgIHRpdGxlID0gYS5nZXRfdGV4dChzdHJpcD1UcnVlKQogICAgICAgIGlmIG5vdCB0aXRsZSBvciBsZW4odGl0bGUpIDwgNDoKICAgICAgICAgICAgaW1nID0gYS5maW5kKCJpbWciKQogICAgICAgICAgICB0aXRsZSA9IChpbWcuZ2V0KCJhbHQiKSBvciAiIikgaWYgaW1nIGVsc2UgIiIKICAgICAgICBpZiBub3QgdGl0bGUgb3IgbGVuKHRpdGxlKSA8IDQ6CiAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgZnVsbCA9IF9hYnMoc2l0ZVsidXJsIl0sIGhyZWYpCiAgICAgICAgaWYgZnVsbCBpbiBzZWVuIG9yIGZ1bGwucnN0cmlwKCIvIikgPT0gc2l0ZVsidXJsIl06CiAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgc2Vlbi5hZGQoZnVsbCkKICAgICAgICBpbWcgPSBhLmZpbmQoImltZyIpCiAgICAgICAgdm9kcy5hcHBlbmQoeyJ2b2RfaWQiOiBmdWxsLCAidm9kX25hbWUiOiB0aXRsZVs6ODBdLAogICAgICAgICAgICAgICAgICAgICAidm9kX3BpYyI6IChpbWcuZ2V0KCJzcmMiKSBvciBpbWcuZ2V0KCJkYXRhLXNyYyIpKSBpZiBpbWcgZWxzZSAiIiwKICAgICAgICAgICAgICAgICAgICAgInZvZF9yZW1hcmtzIjogIiJ9KQogICAgcmV0dXJuIHZvZHNbOjYwXQoKCiMgLS0tLS0gWGl1bm8gQkJTIOiuuuWdm+erme+8iOmAmueUqOiuuuWdm+eIrOiZq++8iSAtLS0tLQpCQlNfUkVQTFlfVEVYVFMgPSBbIuaEn+iwoualvOS4u+WIhuS6q++8gSIsICLov5nkuKrotYTmupDlpKrmo5LkuobvvIEiLCAi5bey5pS26JeP77yM6LCi6LCi77yBIiwKICAgICAgICAgICAgICAgICAgICLkuI3plJnnmoTotYTmupDvvIzmlK/mjIHkuIDkuIsiLCAi5qW85Li76L6b6Ium5LqG77yBIiwgIuWGheWuueW+iOacieeUqO+8jOaEn+iwouWIhuS6qyJdCkFMRVJUX1NFTCA9ICgiZGl2Lm1lc3NhZ2UgPiBkaXYgPiBkaXYuYWxlcnQsIGRpdi5tZXNzYWdlID4gZGl2LmFsZXJ0LCAiCiAgICAgICAgICAgICAiZGl2Lm1lc3NhZ2UgPiBzZWN0aW9uID4gZGl2LmFsZXJ0LCBkaXYubWVzc2FnZSA+IGg1ID4gZGl2LmFsZXJ0IikKCgpkZWYgX2Jic19oZWFkZXJzKHNpdGUpOgogICAgaCA9IHsiUmVmZXJlciI6IHNpdGVbInVybCJdLCAiQWNjZXB0LUxhbmd1YWdlIjogInpoLUNOLHpoO3E9MC45In0KICAgIGgudXBkYXRlKHNpdGUuZ2V0KCJleHRyYV9oZWFkZXJzIikgb3Ige30pCiAgICByZXR1cm4gaAoKCmRlZiBiYnNfY2F0ZWdvcnkoc2l0ZSwgdGlkLCBwZywgZXh0ZW5kKToKICAgIGNhdCA9IChleHRlbmQgb3Ige30pLmdldCgiY2F0ZUlkIikgb3Igc2l0ZVsiY2F0cyJdWzBdWyJ2Il0KICAgIGh0bWwgPSBodHRwX2dldChzaXRlWyJzZXNzaW9uIl0sIGYie3NpdGVbJ3VybCddfS9mb3J1bS17Y2F0fS17cGd9Lmh0bSIsCiAgICAgICAgICAgICAgICAgICAgaGVhZGVycz1fYmJzX2hlYWRlcnMoc2l0ZSkpCiAgICByZXR1cm4gX2Jic19wYXJzZShzaXRlLCBodG1sKQoKCmRlZiBiYnNfc2VhcmNoKHNpdGUsIGtleSwgcGcpOgogICAgaWYgc2l0ZS5nZXQoInNlYXJjaF9zdHlsZSIpID09ICJwYXRoIjoKICAgICAgICB1cmwgPSBmIntzaXRlWyd1cmwnXX0vc2VhcmNoLXtxdW90ZShrZXkpfS17cGd9Lmh0bSIKICAgIGVsc2U6CiAgICAgICAgdXJsID0gZiJ7c2l0ZVsndXJsJ119L3NlYXJjaC5odG0/a2V5d29yZD17cXVvdGUoa2V5KX0mcGFnZT17cGd9IgogICAgaHRtbCA9IGh0dHBfZ2V0KHNpdGVbInNlc3Npb24iXSwgdXJsLCBoZWFkZXJzPV9iYnNfaGVhZGVycyhzaXRlKSkKICAgIHJldHVybiBfYmJzX3BhcnNlKHNpdGUsIGh0bWwpCgoKZGVmIF9iYnNfcGFyc2Uoc2l0ZSwgaHRtbCk6CiAgICBpZiBCZWF1dGlmdWxTb3VwIGlzIE5vbmU6CiAgICAgICAgcmV0dXJuIFtdCiAgICBzb3VwID0gQmVhdXRpZnVsU291cChodG1sLCAiaHRtbC5wYXJzZXIiKQogICAgdm9kcyA9IFtdCiAgICBmb3IgbGkgaW4gc291cC5zZWxlY3QoInVsLnRocmVhZGxpc3QgPiBsaSIpOgogICAgICAgIGlmIChsaS5zZWxlY3Rfb25lKCJpIikgb3Ige30pLmdldCgiZGF0YS1wbGFjZW1lbnQiLCAiIikgPT0gInRvcCIgaWYgbGkuc2VsZWN0X29uZSgiaSIpIGVsc2UgRmFsc2U6CiAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgYSA9IGxpLnNlbGVjdF9vbmUoImRpdiA+IGRpdi5zdWJqZWN0ID4gYSwgZGl2ID4gZGl2LnN0eWxlM19zdWJqZWN0ID4gYSIpCiAgICAgICAgaWYgbm90IGE6CiAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgdGl0bGUgPSBhLmdldF90ZXh0KHN0cmlwPVRydWUpCiAgICAgICAgaWYgbm90IHRpdGxlIG9yICLnpo/liKkiIGluIHRpdGxlOgogICAgICAgICAgICBjb250aW51ZQogICAgICAgIGltZyA9IGxpLnNlbGVjdF9vbmUoImEgPiBpbWciKQogICAgICAgIHBpYyA9IGltZy5nZXQoInNyYyIsICIiKSBpZiBpbWcgZWxzZSAiIgogICAgICAgIGlmIHBpYyBhbmQgbm90IHBpYy5zdGFydHN3aXRoKCJodHRwIik6CiAgICAgICAgICAgIHBpYyA9IHNpdGVbInVybCJdICsgIi8iICsgcGljLmxzdHJpcCgiLyIpCiAgICAgICAgdm9kcy5hcHBlbmQoeyJ2b2RfaWQiOiBfYWJzKHNpdGVbInVybCJdLCBhLmdldCgiaHJlZiIsICIiKSksCiAgICAgICAgICAgICAgICAgICAgICJ2b2RfbmFtZSI6IHRpdGxlLCAidm9kX3BpYyI6IHBpYywgInZvZF9yZW1hcmtzIjogIiJ9KQogICAgcmV0dXJuIHZvZHNbOjYwXQoKCmRlZiBfYmJzX3VubG9ja19hbmRfZmV0Y2goc2l0ZSwgcGFnZV91cmwpOgogICAgIiIi5Zue5aSN6Kej6ZSB6ZqQ6JeP5YaF5a655ZCO6L+U5Zue6aG16Z2iIEhUTUzvvIjml6AgY29va2llIOaXtuebtOaOpei/lOWbnuWOn+mhte+8iSIiIgogICAgaHRtbCA9IGh0dHBfZ2V0KHNpdGVbInNlc3Npb24iXSwgcGFnZV91cmwsIHRpbWVvdXQ9MTUsIGhlYWRlcnM9X2Jic19oZWFkZXJzKHNpdGUpKQogICAgaWYgbm90IHNpdGUuZ2V0KCJleHRyYV9oZWFkZXJzIikgb3IgIjznq4vljbPlm57lpI0+IiBub3QgaW4gaHRtbDoKICAgICAgICByZXR1cm4gaHRtbAogICAgbSA9IHJlLnNlYXJjaChyInRocmVhZC0oXGQrKSIsIHBhZ2VfdXJsKQogICAgaWYgbm90IG06CiAgICAgICAgcmV0dXJuIGh0bWwKICAgIGltcG9ydCByYW5kb20KICAgIGJvZHkgPSB7ImRvY3R5cGUiOiAiMSIsICJyZXR1cm5faHRtbCI6ICIwIiwgInF1b3RlcGlkIjogIiIsCiAgICAgICAgICAgICJtZXNzYWdlIjogcmFuZG9tLmNob2ljZShCQlNfUkVQTFlfVEVYVFMpLCAicXVpY2tfcmVwbHlfbWVzc2FnZSI6ICI0In0KICAgIGggPSBfYmJzX2hlYWRlcnMoc2l0ZSkKICAgIGhbIlgtUmVxdWVzdGVkLVdpdGgiXSA9ICJYTUxIdHRwUmVxdWVzdCIKICAgIHRyeToKICAgICAgICBzaXRlWyJzZXNzaW9uIl0ucG9zdChmIntzaXRlWyd1cmwnXX0vcG9zdC1jcmVhdGUte20uZ3JvdXAoMSl9LTEuaHRtIiwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICBkYXRhPWJvZHksIGhlYWRlcnM9aCwgdGltZW91dD0xNSkKICAgICAgICBodG1sID0gaHR0cF9nZXQoc2l0ZVsic2Vzc2lvbiJdLCBwYWdlX3VybCwgdGltZW91dD0xNSwgaGVhZGVycz1fYmJzX2hlYWRlcnMoc2l0ZSkpCiAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgIHBhc3MKICAgIHJldHVybiBodG1sCgoKZGVmIHBhZ2VfZGV0YWlsX3BhbnMoc2l0ZSwgcGFnZV91cmwpOgogICAgaHRtbCA9IF9iYnNfdW5sb2NrX2FuZF9mZXRjaChzaXRlLCBwYWdlX3VybCkKICAgIHRleHQgPSBodG1sCiAgICBpZiBCZWF1dGlmdWxTb3VwIGlzIG5vdCBOb25lOgogICAgICAgIHNvdXAgPSBCZWF1dGlmdWxTb3VwKGh0bWwsICJodG1sLnBhcnNlciIpCiAgICAgICAgYWxlcnRzID0gc291cC5zZWxlY3QoQUxFUlRfU0VMKQogICAgICAgIGlmIGFsZXJ0czoKICAgICAgICAgICAgcGFydHMgPSBbXQogICAgICAgICAgICBmb3IgYWwgaW4gYWxlcnRzOgogICAgICAgICAgICAgICAgZm9yIGEgaW4gYWwuc2VsZWN0KCJhW2hyZWZdIik6CiAgICAgICAgICAgICAgICAgICAgaHJlZiA9IGEuZ2V0KCJocmVmIiwgIiIpCiAgICAgICAgICAgICAgICAgICAgaWYgIi9zLyIgaW4gaHJlZiBvciAiL3QvIiBpbiBocmVmOgogICAgICAgICAgICAgICAgICAgICAgICBwYXJ0cy5hcHBlbmQoaHJlZiArICIgIiArIGFsLmdldF90ZXh0KCIgIiwgc3RyaXA9VHJ1ZSkpCiAgICAgICAgICAgICAgICBwYXJ0cy5hcHBlbmQoYWwuZ2V0X3RleHQoIiAiLCBzdHJpcD1UcnVlKSkKICAgICAgICAgICAgdGV4dCA9ICJcbiIuam9pbihwYXJ0cykgb3IgaHRtbAogICAgIyDpk77mjqUr5o+Q5Y+W56CB5ZCI5bm25Li6ID9wd2Q9CiAgICB0ZXh0ID0gcmUuc3ViKHIiKGh0dHBzPzovL1teXHNcIic8Pl0rKVtcc1xTXXswLDMwfT/mj5Dlj5bnoIFbXHM677yaXSooW2EtekEtWjAtOV17NH0pIiwKICAgICAgICAgICAgICAgICAgbGFtYmRhIG1tOiBtbS5ncm91cCgxKSArICI/cHdkPSIgKyBtbS5ncm91cCgyKSwgdGV4dCkKICAgIHJldHVybiBfZXh0cmFjdF9wYW5zKHRleHQpLCBodG1sCgoKIyAtLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0KIyDogZrlkIggU3BpZGVyCiMgLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tCmNsYXNzIFBhblNwaWRlcihTcGlkZXIpOgogICAgZGVmIGdldERlcGVuZGVuY2Uoc2VsZik6CiAgICAgICAgcmV0dXJuIFtdCgogICAgZGVmIGluaXQoc2VsZiwgZXh0ZW5kPSIiKToKICAgICAgICB0cnk6CiAgICAgICAgICAgIGV4dCA9IGpzb24ubG9hZHMoZXh0ZW5kKSBpZiBpc2luc3RhbmNlKGV4dGVuZCwgc3RyKSBhbmQgZXh0ZW5kIGVsc2UgKGV4dGVuZCBvciB7fSkKICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICBleHQgPSB7fQogICAgICAgIHNlbGYudWMgPSBVQ0RyaXZlKGV4dC5nZXQoInVjX2Nvb2tpZSIsICIiKSBvciBleHQuZ2V0KCJjb29raWUiLCAiIikpCiAgICAgICAgc2VsZi5xdWFyayA9IFF1YXJrRHJpdmUoZXh0LmdldCgicXVhcmtfY29va2llIiwgIiIpIG9yIGV4dC5nZXQoImNvb2tpZSIsICIiKSkKICAgICAgICAjIOaWsOWinu+8muS4ieS4quWFjeeZu+ebtOmTvuW8leaTju+8iOWFqOmDqOaXoOmcgOi0puWPtyBjb29raWXvvIkKICAgICAgICBzZWxmLmZqID0gRmVpamlwYW5Ecml2ZSgpICAgICAgIyDlsI/po57mnLrnvZHnm5gKICAgICAgICBzZWxmLmx6ID0gTGFuem91RHJpdmUoKSAgICAgICAgIyDok53lpY/kupEKICAgICAgICBzZWxmLnlkID0gWWlkb25nRHJpdmUoKSAgICAgICAgIyDnp7vliqjkupHnm5jvvIjnm7Tpk77mmK8gSExTIG0zdTjvvIkKICAgICAgICAjIG1vZGXvvJoiIiA9IOiBmuWQiOaooeW8j++8myJ1YyIgPSBVQ+WFjeeZu+S4k+erme+8myJxdWFyayIgPSDlpLjlhYvlhY3nmbvkuJPnq5nvvJsKICAgICAgICAjICAgICAgICAidWMscXVhcmsi77yI5Lmf6K6kICJ1YytxdWFyayIgLyAidWMgcXVhcmsiIC8gInBhbiLvvIk9IFVDK+WkuOWFi+WPjOaooeW8j+S4k+erme+8mwogICAgICAgICMgICAgICAgICJmaiIvIuWwj+mjnuacuiLjgIEibHoiLyLok53lpY8i44CBInlkIi8iMTM5Ii8i56e75YqoIiA9IOWvueW6lOW8leaTjuS4k+erme+8iOWPr+S4jiB1Yy9xdWFyayDnu4TlkIjvvIkKICAgICAgICAjIOaMieWIhumalOespuWIh+aIkOeLrOeri+ivjeWGjeeyvuehruWMuemFje+8jOmBv+WFjeWtkOS4suivr+WRveS4re+8iOWmgiAidWNrIiDor6/lvIAgVUPvvIkKICAgICAgICB0b2tlbnMgPSB7eCBmb3IgeCBpbiBzdHIoZXh0LmdldCgibW9kZSIsICIiKSkubG93ZXIoKQogICAgICAgICAgICAgICAgICAucmVwbGFjZSgiKyIsICIsIikucmVwbGFjZSgi77yMIiwgIiwiKS5yZXBsYWNlKCIgIiwgIiwiKS5zcGxpdCgiLCIpIGlmIHh9CiAgICAgICAgc2VsZi5tb2RlX3BhbnMgPSBzZXQoKQogICAgICAgIGlmIHRva2VucyAmIHsidWMiLCAicGFuIn06CiAgICAgICAgICAgIHNlbGYubW9kZV9wYW5zLmFkZCgiVUMiKQogICAgICAgIGlmIHRva2VucyAmIHsicXVhcmsiLCAicGFuIn06CiAgICAgICAgICAgIHNlbGYubW9kZV9wYW5zLmFkZCgi5aS45YWLIikKICAgICAgICBpZiB0b2tlbnMgJiB7ImZqIiwgImZlaWppcGFuIiwgIuWwj+mjnuacuiJ9OgogICAgICAgICAgICBzZWxmLm1vZGVfcGFucy5hZGQoIuWwj+mjnuacuiIpCiAgICAgICAgaWYgdG9rZW5zICYgeyJseiIsICJsYW56b3UiLCAi6JOd5aWPIn06CiAgICAgICAgICAgIHNlbGYubW9kZV9wYW5zLmFkZCgi6JOd5aWPIikKICAgICAgICBpZiB0b2tlbnMgJiB7InlkIiwgIjEzOSIsICLnp7vliqgiLCAi56e75Yqo5LqR55uYIn06CiAgICAgICAgICAgIHNlbGYubW9kZV9wYW5zLmFkZCgi56e75Yqo5LqR55uYIikKICAgICAgICBzZWxmLnBhbl9vbmx5ID0gYm9vbChzZWxmLm1vZGVfcGFucykgICAgICAgICAgICMg5YWN55m75LiT56uZ77yI5Lu75LiA5YWN55m75byV5pOO57uE5ZCI77yJCiAgICAgICAgc2VsZi5mYXN0X2ZpbHRlciA9IHN0cihleHQuZ2V0KCJmYXN0IiwgIjEiKSkgPT0gIjEiICAjIOS7heiBmuWQiOaooeW8jyLku4VVQ+WFjeeZuyLnrZvpgInnlKjvvJvlhY3nmbvkuJPnq5nmkJzntKIv5o6o6I2Q5oGS5Li65by65qOA5rWLCiAgICAgICAgIyDlpLjlhYvljL/lkI3mkq3mlL7lp4vnu4joh6rliqjlkK/nlKjmnKzlnLDlubblj5Hku6PnkIbvvIzkuI3opoHmsYLnlKjmiLfphY3nva4gYWNjZWwg5byA5YWz44CCCiAgICAgICAgIyA5NiDnur/nqIvlnKjkuKTpg6jljp/nm5jlpJrova7lrp7mtYvkuK3mjIHnu63pgJ/luqbpq5jkuo40OO+8mzEyOCDmsqHmnInnqLPlrprlop7nm4rjgIIKICAgICAgICBzZWxmLmFjY2VsX29uID0gVHJ1ZQogICAgICAgIHNlbGYucHJveHkgPSBMb2NhbFN0cmVhbVByb3h5Lmluc3RhbmNlKCkKICAgICAgICBzZWxmLnByb3h5LnRocmVhZCA9IDk2ICAjIOWGhemDqOWbuuWumuacgOS9s+Wunua1i+aho+S9je+8m+W/veeVpeaXp+mFjee9ruS4reeahCBhY2NlbF90aHJlYWQKICAgICAgICBzZWxmLl9wbGF5X2NhY2hlID0ge30gICMgVUMv5aS45YWL6ZO+5o6l5pyJ5pWI5oCn57yT5a2YIHt1cmw6ICjlj6/mkq0sIOaXtumXtOaIsywgVFRMKX0KICAgICAgICBzZWxmLl9zbG93X2NhY2hlID0ge30gICMg55u06ZO+IuaYr+WQpuiiq+mZkOmAnyLliKTlrprnvJPlrZgge3VybDogKHNsb3csIOaXtumXtOaIsyl9CiAgICAgICAgc2VsZi5fbGlua19jYWNoZSA9IHt9ICAjIOivpuaDhemhtVVDL+WkuOWFi+mTvuaOpee8k+WtmCB7cmVhbF9pZDogKHtraW5kOiBbdXJsLC4uLl19LCDml7bpl7TmiLMpfQogICAgICAgIHNlbGYuc2l0ZXMgPSB7fQogICAgICAgIGZvciBzIGluIFNJVEVTOgogICAgICAgICAgICBpbnN0ID0gZGljdChzKQogICAgICAgICAgICBpbnN0WyJzZXNzaW9uIl0gPSBtYWtlX3Nlc3Npb24oKQogICAgICAgICAgICBjayA9IGV4dC5nZXQoZiJ7c1snaWQnXX1jb29raWUiLCAiIikKICAgICAgICAgICAgaWYgc1sidHlwZSJdID09ICJiYnMiIGFuZCBjazoKICAgICAgICAgICAgICAgIGluc3RbImV4dHJhX2hlYWRlcnMiXSA9IHsiQ29va2llIjogY2t9CiAgICAgICAgICAgIGluc3RbInVybCJdID0gc1sic2l0ZSJdWzBdICAjIOWFiOeUqOmmluS4qumVnOWDj++8jOecn+ato+ivt+axguaXtuaJjeaHkuaOoua1iwogICAgICAgICAgICBzZWxmLnNpdGVzW3NbImlkIl1dID0gaW5zdAoKICAgIGRlZiBnZXROYW1lKHNlbGYpOgogICAgICAgIGlmIG5vdCBzZWxmLm1vZGVfcGFuczoKICAgICAgICAgICAgcmV0dXJuICLnvZHnm5giCiAgICAgICAgcmV0dXJuICIrIi5qb2luKHNvcnRlZChzZWxmLm1vZGVfcGFucykpICsgIuWFjeeZuyIKCiAgICAjIC0tLS0tLS0tLS0gVUPlhY3nmbvkuJPnq5nvvJrmnInmlYjmgKfpqozor4EgLS0tLS0tLS0tLQogICAgVUNfU1JDID0gWyLmnKjlgbYiLCAi546p5YG2IiwgIuWkmuWkmiIsICLmrKfmrYwiLCAi5LqM5bCPIiwgIuiKseWNtyIsICLomY7mlpEiLCAi5b+r5pigIiwgIuWNoeWNoSJdCiAgICBTRUFSQ0hfVElNRU9VVCA9IDEwICAjIOaQnOe0oi/liIbnsbvlj5blgJnpgInmgLvml7bpmZDvvIjnp5LvvInvvIzmhaLnq5nnm7TmjqXmlL7lvIPkuI3lho3mi5blhajlsYAKICAgIFZFUklGWV9USU1FT1VUID0gMTIgICMg57uf5LiA6aqM5pKt5pe26ZmQ77yI56eS77yJ77yM5pe26ZmQ5YaF6aqM5Ye65aSa5bCR566X5aSa5bCRCgogICAgQHN0YXRpY21ldGhvZAogICAgZGVmIF9zaXRlX2RlYWQoc2l0ZSk6CiAgICAgICAgIiIi54aU5pat77ya5o6i5rWLL+ivt+axguWksei0pei/h+eahOerme+8jDUg5YiG6ZKf5YaF55u05o6l6Lez6L+H77yI6Ziy5q2i5q2756uZ5q+P5qyh6YO95ouW5ruh6LaF5pe277yJIiIiCiAgICAgICAgcmV0dXJuIHRpbWUudGltZSgpIDwgc2l0ZS5nZXQoIl9kZWFkX3VudGlsIiwgMCkKCiAgICBAc3RhdGljbWV0aG9kCiAgICBkZWYgX21hcmtfZGVhZChzaXRlLCBzZWNzPTMwMCk6CiAgICAgICAgc2l0ZVsiX2RlYWRfdW50aWwiXSA9IHRpbWUudGltZSgpICsgc2VjcwoKICAgIGRlZiBfdWNfcGxheWFibGUoc2VsZiwgdXJsKToKICAgICAgICAiIiLlvLrmo4DmtYvvvJrliIbkuqvmnKrov4fmnJ8gKyDog73ljL/lkI3lsZXlvIDlh7rop4bpopEgKyDljL/lkI3nm7Tpk77lj6/lj5YgKyBDRE4g5aS05o6i5rWL5Y+v6L+e44CCCiAgICAgICAg5Y+v5pKt57yT5a2YIDZo77yb5LiN5Y+v5pKt5Y+q57yT5a2YIDEwIOWIhumSn++8iOmYsue9kee7nOaKluWKqOivr+adgOWQjumVv+acn+a2iOWkse+8iSIiIgogICAgICAgIGVudCA9IHNlbGYuX3BsYXlfY2FjaGUuZ2V0KHVybCkKICAgICAgICBpZiBlbnQgYW5kIHRpbWUudGltZSgpIC0gZW50WzFdIDwgKGVudFsyXSBpZiBsZW4oZW50KSA+IDIgZWxzZSA2ICogMzYwMCk6CiAgICAgICAgICAgIHJldHVybiBlbnRbMF0KICAgICAgICBvayA9IEZhbHNlCiAgICAgICAgdHJ5OgogICAgICAgICAgICBpdGVtcyA9IHNlbGYudWMubGlzdF92aWRlb3ModXJsLCBsaW1pdD0xKQogICAgICAgICAgICBpZiBpdGVtczoKICAgICAgICAgICAgICAgIGl0ID0gaXRlbXNbMF0KICAgICAgICAgICAgICAgIGRsID0gc2VsZi51Yy5kb3dubG9hZF91cmxfYW5vbihpdFsicHdkX2lkIl0sIGl0WyJmaWQiXSwgaXRbInNoYXJlX2ZpZF90b2tlbiJdKQogICAgICAgICAgICAgICAgb2sgPSBib29sKGRsKSBhbmQgc2VsZi51Yy5zdHJlYW1fYWxpdmUoZGwpCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgb2sgPSBGYWxzZQogICAgICAgIHNlbGYuX3BsYXlfY2FjaGVbdXJsXSA9IChvaywgdGltZS50aW1lKCksIDYgKiAzNjAwIGlmIG9rIGVsc2UgNjAwKQogICAgICAgIHJldHVybiBvawoKICAgIGRlZiBfcXVhcmtfcGxheWFibGUoc2VsZiwgdXJsKToKICAgICAgICAiIiLlpLjlhYvlvLrmo4DmtYvvvIjkuI4gVUMg5a6M5YWo5a+556ew77yJ77ya5YiG5Lqr5pyq6L+H5pyfICsg5Yy/5ZCN5bGV5byA5Ye66KeG6aKRICsg5Yy/5ZCN55u06ZO+5Y+v5Y+WICsgQ0ROIOWktOaOoua1i+WPr+i/nuOAggogICAgICAgIOWPr+aSree8k+WtmCA2aO+8m+S4jeWPr+aSreWPque8k+WtmCAxMCDliIbpkp/vvIjpmLLnvZHnu5zmipbliqjor6/mnYDlkI7plb/mnJ/mtojlpLHvvIkiIiIKICAgICAgICBlbnQgPSBzZWxmLl9wbGF5X2NhY2hlLmdldCh1cmwpCiAgICAgICAgaWYgZW50IGFuZCB0aW1lLnRpbWUoKSAtIGVudFsxXSA8IChlbnRbMl0gaWYgbGVuKGVudCkgPiAyIGVsc2UgNiAqIDM2MDApOgogICAgICAgICAgICByZXR1cm4gZW50WzBdCiAgICAgICAgb2sgPSBGYWxzZQogICAgICAgIHRyeToKICAgICAgICAgICAgaXRlbXMgPSBzZWxmLnF1YXJrLmxpc3RfdmlkZW9zKHVybCwgbGltaXQ9MSkKICAgICAgICAgICAgaWYgaXRlbXM6CiAgICAgICAgICAgICAgICBpdCA9IGl0ZW1zWzBdCiAgICAgICAgICAgICAgICBkbCA9IHNlbGYucXVhcmsuZG93bmxvYWRfdXJsX2Fub24oaXRbInB3ZF9pZCJdLCBpdFsiZmlkIl0sIGl0WyJzaGFyZV9maWRfdG9rZW4iXSkKICAgICAgICAgICAgICAgICMg5LiN5YaN5aSa6LeR5LiA5qyhIENETiDlpLTmjqLmtYvvvJrmkq3mlL7ml7bku6PnkIbmnIkgNDEyIOiHquaEiOWIt+aWsOWFnOW6le+8jOi/memHjOecgSB+MC41LTFzL+WAmemAiQogICAgICAgICAgICAgICAgb2sgPSBib29sKGRsKQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIG9rID0gRmFsc2UKICAgICAgICBzZWxmLl9wbGF5X2NhY2hlW3VybF0gPSAob2ssIHRpbWUudGltZSgpLCA2ICogMzYwMCBpZiBvayBlbHNlIDYwMCkKICAgICAgICByZXR1cm4gb2sKCiAgICBkZWYgX2ZqX3BsYXlhYmxlKHNlbGYsIHVybCk6CiAgICAgICAgIiIi5bCP6aOe5py65by65qOA5rWL77ya6IO95YiX5paH5Lu2ICsg6IO95ou/5YiwIDMwMiDnm7Tpk74iIiIKICAgICAgICBlbnQgPSBzZWxmLl9wbGF5X2NhY2hlLmdldCh1cmwpCiAgICAgICAgaWYgZW50IGFuZCB0aW1lLnRpbWUoKSAtIGVudFsxXSA8IChlbnRbMl0gaWYgbGVuKGVudCkgPiAyIGVsc2UgNiAqIDM2MDApOgogICAgICAgICAgICByZXR1cm4gZW50WzBdCiAgICAgICAgb2sgPSBGYWxzZQogICAgICAgIHRyeToKICAgICAgICAgICAgaXRlbXMgPSBzZWxmLmZqLmxpc3RfdmlkZW9zKHVybCwgbGltaXQ9MSwgdGltZW91dD04KQogICAgICAgICAgICBpZiBpdGVtczoKICAgICAgICAgICAgICAgIGl0ID0gaXRlbXNbMF0KICAgICAgICAgICAgICAgIHJzdCA9IHNlbGYuZmoucGxheShpdFsiZmlkIl0sIGl0WyJsaW5rX2lkIl0sIHRpbWVvdXQ9OCkKICAgICAgICAgICAgICAgIG9rID0gYm9vbChyc3QuZ2V0KCJ1cmwiKSkKICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICBvayA9IEZhbHNlCiAgICAgICAgc2VsZi5fcGxheV9jYWNoZVt1cmxdID0gKG9rLCB0aW1lLnRpbWUoKSwgNiAqIDM2MDAgaWYgb2sgZWxzZSA2MDApCiAgICAgICAgcmV0dXJuIG9rCgogICAgZGVmIF9sel9wbGF5YWJsZShzZWxmLCB1cmwpOgogICAgICAgICIiIuiTneWlj+S6keW8uuajgOa1i++8muiDveWIl+aWh+S7tiArIOiDveaLv+WIsOebtOmTviIiIgogICAgICAgIGVudCA9IHNlbGYuX3BsYXlfY2FjaGUuZ2V0KHVybCkKICAgICAgICBpZiBlbnQgYW5kIHRpbWUudGltZSgpIC0gZW50WzFdIDwgKGVudFsyXSBpZiBsZW4oZW50KSA+IDIgZWxzZSA2ICogMzYwMCk6CiAgICAgICAgICAgIHJldHVybiBlbnRbMF0KICAgICAgICBvayA9IEZhbHNlCiAgICAgICAgdHJ5OgogICAgICAgICAgICBpdGVtcyA9IHNlbGYubHoubGlzdF92aWRlb3ModXJsLCBsaW1pdD0xLCB0aW1lb3V0PTgpCiAgICAgICAgICAgIGlmIGl0ZW1zOgogICAgICAgICAgICAgICAgaXQgPSBpdGVtc1swXQogICAgICAgICAgICAgICAgcnN0ID0gc2VsZi5sei5wbGF5KGl0WyJmaWQiXSwgaXRbImhvc3QiXSwgdGltZW91dD04KQogICAgICAgICAgICAgICAgb2sgPSBib29sKHJzdC5nZXQoInVybCIpKQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIG9rID0gRmFsc2UKICAgICAgICBzZWxmLl9wbGF5X2NhY2hlW3VybF0gPSAob2ssIHRpbWUudGltZSgpLCA2ICogMzYwMCBpZiBvayBlbHNlIDYwMCkKICAgICAgICByZXR1cm4gb2sKCiAgICBkZWYgX3lkX3BsYXlhYmxlKHNlbGYsIHVybCk6CiAgICAgICAgIiIi56e75Yqo5LqR55uY5by65qOA5rWL77ya6IO95YiX5paH5Lu2ICsg6IO95ou/5YiwIG0zdTgg55u06ZO+IiIiCiAgICAgICAgZW50ID0gc2VsZi5fcGxheV9jYWNoZS5nZXQodXJsKQogICAgICAgIGlmIGVudCBhbmQgdGltZS50aW1lKCkgLSBlbnRbMV0gPCAoZW50WzJdIGlmIGxlbihlbnQpID4gMiBlbHNlIDYgKiAzNjAwKToKICAgICAgICAgICAgcmV0dXJuIGVudFswXQogICAgICAgIG9rID0gRmFsc2UKICAgICAgICB0cnk6CiAgICAgICAgICAgIGl0ZW1zID0gc2VsZi55ZC5saXN0X3ZpZGVvcyh1cmwsIGxpbWl0PTEsIHRpbWVvdXQ9OCkKICAgICAgICAgICAgaWYgaXRlbXM6CiAgICAgICAgICAgICAgICBpdCA9IGl0ZW1zWzBdCiAgICAgICAgICAgICAgICByc3QgPSBzZWxmLnlkLnBsYXkoaXRbImZpZCJdLCBpdFsibGlua19pZCJdLCB0aW1lb3V0PTgpCiAgICAgICAgICAgICAgICBvayA9IGJvb2wocnN0LmdldCgidXJsIikpCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgb2sgPSBGYWxzZQogICAgICAgIHNlbGYuX3BsYXlfY2FjaGVbdXJsXSA9IChvaywgdGltZS50aW1lKCksIDYgKiAzNjAwIGlmIG9rIGVsc2UgNjAwKQogICAgICAgIHJldHVybiBvawoKICAgIGRlZiBfcGxheWFibGUoc2VsZiwgdXJsLCBraW5kKToKICAgICAgICAiIiLmjInnvZHnm5jnsbvlnovotbDlr7nlupTnmoTlvLrmo4DmtYsiIiIKICAgICAgICBpZiBraW5kID09ICLlpLjlhYsiOgogICAgICAgICAgICByZXR1cm4gc2VsZi5fcXVhcmtfcGxheWFibGUodXJsKQogICAgICAgIGlmIGtpbmQgPT0gIuWwj+mjnuacuiI6CiAgICAgICAgICAgIHJldHVybiBzZWxmLl9mal9wbGF5YWJsZSh1cmwpCiAgICAgICAgaWYga2luZCA9PSAi6JOd5aWPIjoKICAgICAgICAgICAgcmV0dXJuIHNlbGYuX2x6X3BsYXlhYmxlKHVybCkKICAgICAgICBpZiBraW5kID09ICLnp7vliqjkupHnm5giOgogICAgICAgICAgICByZXR1cm4gc2VsZi5feWRfcGxheWFibGUodXJsKQogICAgICAgIHJldHVybiBzZWxmLl91Y19wbGF5YWJsZSh1cmwpCgogICAgZGVmIF92b2RfcGFuX2xpbmtzKHNlbGYsIHNpdGUsIHJlYWxfaWQpOgogICAgICAgICIiIuWPluafkOadoeebrueahCBVQyAvIOWkuOWFiyDliIbkuqvpk77mjqXvvIgzMCDliIbpkp/nvJPlrZjvvIk9PiB7IlVDIjpbLi4uXSwgIuWkuOWFiyI6Wy4uLl19IiIiCiAgICAgICAgZW50ID0gc2VsZi5fbGlua19jYWNoZS5nZXQocmVhbF9pZCkKICAgICAgICBpZiBlbnQgYW5kIHRpbWUudGltZSgpIC0gZW50WzFdIDwgMTgwMDoKICAgICAgICAgICAgcmV0dXJuIGVudFswXQogICAgICAgIHRyeToKICAgICAgICAgICAgdCA9IHNpdGVbInR5cGUiXQogICAgICAgICAgICBpZiB0IGluICgicGFuc291IiwgImRhcGFuc28iLCAicHNvdSIsICJ5dW5zbyIsICJtaXBhbiIsICJxdXBhbiIsICJqaWtlIik6CiAgICAgICAgICAgICAgICAjIOmTvuaOpeWei+ermeeCue+8mnZvZF9pZCDmnKzouqvlsLHmmK/liIbkuqvpk77mjqXvvIznm7TmjqXliKTnsbvlnovljbPlj6/vvIzliKvlho3lvZPnvZHpobXljrvmipMKICAgICAgICAgICAgICAgIGxpbmtzID0geyJVQyI6IFtdLCAi5aS45YWLIjogW10sICLlsI/po57mnLoiOiBbXSwgIuiTneWljyI6IFtdLCAi56e75Yqo5LqR55uYIjogW119CiAgICAgICAgICAgICAgICBmb3Iga2luZCwgcnggaW4gUEFOX1JFUzoKICAgICAgICAgICAgICAgICAgICBpZiBraW5kIGluICgiVUMiLCAi5aS45YWLIiwgIuWwj+mjnuacuiIsICLok53lpY8iLCAi56e75Yqo5LqR55uYIikgYW5kIHJ4LnNlYXJjaChyZWFsX2lkKToKICAgICAgICAgICAgICAgICAgICAgICAgbGlua3Nba2luZF0uYXBwZW5kKHJlYWxfaWQpCiAgICAgICAgICAgIGVsaWYgdCA9PSAia2twYW4iOgogICAgICAgICAgICAgICAgcGFucywgXyA9IGtrcGFuX2RldGFpbChzaXRlLCByZWFsX2lkKQogICAgICAgICAgICAgICAgbGlua3MgPSB7IlVDIjogcGFucy5nZXQoIlVDIikgb3IgW10sICLlpLjlhYsiOiBwYW5zLmdldCgi5aS45YWLIikgb3IgW119CiAgICAgICAgICAgIGVsaWYgdCBpbiAoIndlYnNoYXJlIiwgIndvZ2ciKToKICAgICAgICAgICAgICAgIHBhbnMsIF8gPSBtYWNjbXNfZGV0YWlsX3BhbnMoc2l0ZSwgcmVhbF9pZCkKICAgICAgICAgICAgICAgIGxpbmtzID0geyJVQyI6IHBhbnMuZ2V0KCJVQyIpIG9yIFtdLCAi5aS45YWLIjogcGFucy5nZXQoIuWkuOWFiyIpIG9yIFtdLAogICAgICAgICAgICAgICAgICAgICAgICAgIuWwj+mjnuacuiI6IHBhbnMuZ2V0KCLlsI/po57mnLoiKSBvciBbXSwgIuiTneWljyI6IHBhbnMuZ2V0KCLok53lpY8iKSBvciBbXSwKICAgICAgICAgICAgICAgICAgICAgICAgICLnp7vliqjkupHnm5giOiBwYW5zLmdldCgi56e75Yqo5LqR55uYIikgb3IgW119CiAgICAgICAgICAgIGVsaWYgdCA9PSAiYWlwYW4iOgogICAgICAgICAgICAgICAgcGFucywgXyA9IGFpcGFuX2RldGFpbChzaXRlLCByZWFsX2lkKQogICAgICAgICAgICAgICAgbGlua3MgPSB7IlVDIjogcGFucy5nZXQoIlVDIikgb3IgW10sICLlpLjlhYsiOiBwYW5zLmdldCgi5aS45YWLIikgb3IgW10sCiAgICAgICAgICAgICAgICAgICAgICAgICAi5bCP6aOe5py6IjogcGFucy5nZXQoIuWwj+mjnuacuiIpIG9yIFtdLCAi6JOd5aWPIjogcGFucy5nZXQoIuiTneWljyIpIG9yIFtdLAogICAgICAgICAgICAgICAgICAgICAgICAgIuenu+WKqOS6keebmCI6IHBhbnMuZ2V0KCLnp7vliqjkupHnm5giKSBvciBbXX0KICAgICAgICAgICAgZWxzZToKICAgICAgICAgICAgICAgIHBhbnMsIF8gPSBwYWdlX2RldGFpbF9wYW5zKHNpdGUsIHJlYWxfaWQpCiAgICAgICAgICAgICAgICBsaW5rcyA9IHsiVUMiOiBwYW5zLmdldCgiVUMiKSBvciBbXSwgIuWkuOWFiyI6IHBhbnMuZ2V0KCLlpLjlhYsiKSBvciBbXSwKICAgICAgICAgICAgICAgICAgICAgICAgICLlsI/po57mnLoiOiBwYW5zLmdldCgi5bCP6aOe5py6Iikgb3IgW10sICLok53lpY8iOiBwYW5zLmdldCgi6JOd5aWPIikgb3IgW10sCiAgICAgICAgICAgICAgICAgICAgICAgICAi56e75Yqo5LqR55uYIjogcGFucy5nZXQoIuenu+WKqOS6keebmCIpIG9yIFtdfQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIGxpbmtzID0geyJVQyI6IFtdLCAi5aS45YWLIjogW10sICLlsI/po57mnLoiOiBbXSwgIuiTneWljyI6IFtdLCAi56e75Yqo5LqR55uYIjogW119CiAgICAgICAgc2VsZi5fbGlua19jYWNoZVtyZWFsX2lkXSA9IChsaW5rcywgdGltZS50aW1lKCkpCiAgICAgICAgcmV0dXJuIGxpbmtzCgogICAgZGVmIF92ZXJpZnlfcGFuKHNlbGYsIHNpdGUsIHZvZHMsIGNoZWNrX3BsYXk9VHJ1ZSwga2luZHM9KCJVQyIsKSk6CiAgICAgICAgIiIi5Y+q55WZ5bim77yIVUMv5aS45YWL77yJ5YWN55m76ZO+5o6l55qE5p2h55uu77ybY2hlY2tfcGxheSDml7bov5vkuIDmraXpqozor4HliIbkuqvmnKrov4fmnJ/og73mkq0iIiIKICAgICAgICBkZWYgd29yayh2KToKICAgICAgICAgICAgYWxsX2xpbmtzID0gc2VsZi5fdm9kX3Bhbl9saW5rcyhzaXRlLCB2WyJ2b2RfaWQiXSkKICAgICAgICAgICAgbGlua3MgPSBbXQogICAgICAgICAgICBmb3IgayBpbiBraW5kczoKICAgICAgICAgICAgICAgIGxpbmtzICs9IGFsbF9saW5rcy5nZXQoaykgb3IgW10KICAgICAgICAgICAgaWYgbm90IGxpbmtzOgogICAgICAgICAgICAgICAgcmV0dXJuIEZhbHNlCiAgICAgICAgICAgIGlmIG5vdCBjaGVja19wbGF5OgogICAgICAgICAgICAgICAgcmV0dXJuIFRydWUKICAgICAgICAgICAgIyDpgJDnvZHnm5jnsbvlnovor5XvvJrku7vkuIDnsbvlnovog73mkq3ljbPnrpflj6/mkq0KICAgICAgICAgICAgZm9yIGsgaW4ga2luZHM6CiAgICAgICAgICAgICAgICBmb3IgdSBpbiAoYWxsX2xpbmtzLmdldChrKSBvciBbXSlbOjFdOgogICAgICAgICAgICAgICAgICAgIGlmIHNlbGYuX3BsYXlhYmxlKHUsIGspOgogICAgICAgICAgICAgICAgICAgICAgICByZXR1cm4gVHJ1ZQogICAgICAgICAgICByZXR1cm4gRmFsc2UKICAgICAgICB3aXRoIFRocmVhZFBvb2xFeGVjdXRvcihtYXhfd29ya2Vycz0xNikgYXMgZXg6CiAgICAgICAgICAgIGtlZXAgPSBsaXN0KGV4Lm1hcCh3b3JrLCB2b2RzKSkKICAgICAgICByZXR1cm4gW3YgZm9yIHYsIGsgaW4gemlwKHZvZHMsIGtlZXApIGlmIGtdCgogICAgZGVmIF92ZXJpZnlfdWMoc2VsZiwgc2l0ZSwgdm9kcywgY2hlY2tfcGxheT1UcnVlKToKICAgICAgICAiIiLlj6rnlZnluKYgVUMg6ZO+5o6l55qE5p2h55uu77ybY2hlY2tfcGxheSDml7bov5vkuIDmraXpqozor4HliIbkuqvmnKrov4fmnJ/og73mkq0iIiIKICAgICAgICByZXR1cm4gc2VsZi5fdmVyaWZ5X3BhbihzaXRlLCB2b2RzLCBjaGVja19wbGF5PWNoZWNrX3BsYXksIGtpbmRzPSgiVUMiLCkpCgogICAgZGVmIF92ZXJpZnlfbWl4ZWQoc2VsZiwgdm9kcywgY2hlY2tfcGxheT1UcnVlLCB0aW1lb3V0PVZFUklGWV9USU1FT1VULCB3b3JrZXJzPTE2KToKICAgICAgICAiIiLot6jnq5nnu5/kuIDpqowgVUPvvIh2b2RzIOmcgOW4piBfc2lkMCDmoIforrDnq5nmupDvvInjgIIKICAgICAgICDml6flgZrms5XmmK/mr4/kuKrnq5nlkIToh6rotbfkuIDkuKrnur/nqIvmsaDpobrluo/pqozvvIzmhaLnq5nkvJrmiormlbTova7mi5bmu6HvvJsKICAgICAgICDov5nph4zlhajlgJnpgInlhbHkuqvkuIDkuKrmsaAgKyDlhajlsYDml7bpmZDvvIxhc19jb21wbGV0ZWQg5YWI6aqM5a6M5YWI5Ye677yM6LaF5pe255u05o6l5pS25bC+IiIiCiAgICAgICAgb3V0ID0gW10KICAgICAgICAjIOKYhSDogZrlkIjmqKHlvI/vvJrkupTkuKrlhY3nmbvlvJXmk47lhajmtYvvvIhVQy/lpLjlhYsv5bCP6aOe5py6L+iTneWljy/np7vliqjkupHnm5jvvInvvJsKICAgICAgICAjICAg5Lu75LiA6IO95pKt5Y2z5L+d55WZ77yIIuaIliLor63kuYnvvIkKICAgICAgICBraW5kcyA9IHR1cGxlKHNvcnRlZChzZWxmLm1vZGVfcGFucykpIGlmIHNlbGYubW9kZV9wYW5zIGVsc2UgKAogICAgICAgICAgICAiVUMiLCAi5aS45YWLIiwgIuWwj+mjnuacuiIsICLok53lpY8iLCAi56e75Yqo5LqR55uYIikKICAgICAgICAjIOavj+adoeWAmemAieeahOW8uuajgOa1i+asoeaVsOmaj+e9keebmOexu+Wei+aVsOe6v+aAp+WinumVv++8iOavj+exu+Wei+acgOWkmuivlSAyIOadoemTvuaOpe+8ie+8jAogICAgICAgICMg5Y+M5qih5byP5pe26ZmQ5ZCM5q2l5pS+5aSn77yM6YG/5YWN6aqM5LiN5a6M6KKr5pW05L2T6LaF5pe256CN5o6J44CB57uT5p6c5YGP5bCRCiAgICAgICAgdGltZW91dCA9IHRpbWVvdXQgKiBtYXgoMSwgbGVuKGtpbmRzKSkKICAgICAgICBkZWYgd29yayh2KToKICAgICAgICAgICAgc2l0ZSA9IHNlbGYuc2l0ZXMuZ2V0KHYuZ2V0KCJfc2lkMCIsICIiKSkKICAgICAgICAgICAgaWYgbm90IHNpdGU6CiAgICAgICAgICAgICAgICByZXR1cm4gTm9uZQogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICBhbGxfbGlua3MgPSBzZWxmLl92b2RfcGFuX2xpbmtzKHNpdGUsIHZbInZvZF9pZCJdKQogICAgICAgICAgICAgICAgbGlua3MgPSBbXQogICAgICAgICAgICAgICAgZm9yIGsgaW4ga2luZHM6CiAgICAgICAgICAgICAgICAgICAgbGlua3MgKz0gYWxsX2xpbmtzLmdldChrKSBvciBbXQogICAgICAgICAgICAgICAgaWYgbm90IGxpbmtzOgogICAgICAgICAgICAgICAgICAgIHJldHVybiBOb25lCiAgICAgICAgICAgICAgICBpZiBub3QgY2hlY2tfcGxheToKICAgICAgICAgICAgICAgICAgICByZXR1cm4gdgogICAgICAgICAgICAgICAgZm9yIGsgaW4ga2luZHM6CiAgICAgICAgICAgICAgICAgICAgZm9yIHUgaW4gKGFsbF9saW5rcy5nZXQoaykgb3IgW10pWzoyXToKICAgICAgICAgICAgICAgICAgICAgICAgaWYgc2VsZi5fcGxheWFibGUodSwgayk6CiAgICAgICAgICAgICAgICAgICAgICAgICAgICByZXR1cm4gdgogICAgICAgICAgICAgICAgcmV0dXJuIE5vbmUKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIHJldHVybiBOb25lCiAgICAgICAgZXggPSBUaHJlYWRQb29sRXhlY3V0b3IobWF4X3dvcmtlcnM9d29ya2VycykKICAgICAgICB0cnk6CiAgICAgICAgICAgIGZ1dHMgPSBbZXguc3VibWl0KHdvcmssIHYpIGZvciB2IGluIHZvZHNdCiAgICAgICAgICAgIGZvciBmIGluIGFzX2NvbXBsZXRlZChmdXRzLCB0aW1lb3V0PXRpbWVvdXQpOgogICAgICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgICAgIHIgPSBmLnJlc3VsdCgpCiAgICAgICAgICAgICAgICAgICAgaWYgciBpcyBub3QgTm9uZToKICAgICAgICAgICAgICAgICAgICAgICAgb3V0LmFwcGVuZChyKQogICAgICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgICAgICBwYXNzCiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgcGFzcyAgIyBhc19jb21wbGV0ZWQg6LaF5pe25oqbIFRpbWVvdXRFcnJvcu+8jOW3sumqjOWHuueahOeFp+WHugogICAgICAgIGZpbmFsbHk6CiAgICAgICAgICAgIGV4LnNodXRkb3duKHdhaXQ9RmFsc2UpCiAgICAgICAgcmV0dXJuIG91dAoKICAgIGRlZiBpc1ZpZGVvRm9ybWF0KHNlbGYsIHVybCk6CiAgICAgICAgcmV0dXJuIHVybC5sb3dlcigpLmVuZHN3aXRoKFZJREVPX0VYVCkKCiAgICBkZWYgbWFudWFsVmlkZW9DaGVjayhzZWxmKToKICAgICAgICByZXR1cm4gRmFsc2UKCiAgICBkZWYgbG9jYWxQcm94eShzZWxmLCBwYXJhbXMpOgogICAgICAgIHJldHVybiBbXQoKICAgICMgLS0tLS0tLS0tLSDkuLvpobXvvJpVQ+S4k+ermT3lhoXlrrnliIbnsbvvvJvogZrlkIg9MTjnq5nog7blm4rvvIxtYWNjbXPns7vluKblrozmlbTnrZvpgIkgLS0tLS0tLS0tLQogICAgVUNfQ0xBU1NFUyA9IFt7InR5cGVfaWQiOiAiVUPpppbpobUiLCAidHlwZV9uYW1lIjogIuaOqOiNkCJ9LAogICAgICAgICAgICAgICAgICB7InR5cGVfaWQiOiAiMSIsICJ0eXBlX25hbWUiOiAi55S15b2xIn0sIHsidHlwZV9pZCI6ICIyIiwgInR5cGVfbmFtZSI6ICLliafpm4YifSwKICAgICAgICAgICAgICAgICAgeyJ0eXBlX2lkIjogIjMiLCAidHlwZV9uYW1lIjogIue7vOiJuiJ9LCB7InR5cGVfaWQiOiAiNCIsICJ0eXBlX25hbWUiOiAi5Yqo5ryrIn0sCiAgICAgICAgICAgICAgICAgIHsidHlwZV9pZCI6ICI1IiwgInR5cGVfbmFtZSI6ICLnuqrlvZXniYcifSwgeyJ0eXBlX2lkIjogIjI2IiwgInR5cGVfbmFtZSI6ICLnn63liacifV0KICAgICMgVUMg5LiT56uZ5YiG57G7IOKGkiDnjqnlgbYod29nZykg55qEIHNsdWcg5pig5bCECiAgICBXT0dHX0NBVF9NQVAgPSB7IjEiOiAiMSIsICIyIjogIjIiLCAiMyI6ICIzIiwKICAgICAgICAgICAgICAgICAgICAiNCI6ICI0IiwgIjUiOiAiNSIsICIyNiI6ICIyNiJ9CgogICAgZGVmIF9tYWNjbXNfZmlsdGVyX3Jvd3Moc2VsZiwgc2l0ZT1Ob25lKToKICAgICAgICBmID0gRklMVEVSU19XT0dHIGlmIChzaXRlIGFuZCBzaXRlWyJ0eXBlIl0gPT0gIndvZ2ciKSBlbHNlIEZJTFRFUlNfV0VCU0hBUkUKICAgICAgICByZXR1cm4gW3sia2V5IjogImNhdGVJZCIsICJuYW1lIjogIuWIhuexuyIsICJ2YWx1ZSI6IGZbImNhdGVJZCJdfSwKICAgICAgICAgICAgICAgIHsia2V5IjogImJ5IiwgIm5hbWUiOiAi5o6S5bqPIiwgInZhbHVlIjogZlsiYnkiXX0sCiAgICAgICAgICAgICAgICB7ImtleSI6ICJjbGFzcyIsICJuYW1lIjogIuexu+WeiyIsICJ2YWx1ZSI6IGZbImNsYXNzIl19LAogICAgICAgICAgICAgICAgeyJrZXkiOiAiYXJlYSIsICJuYW1lIjogIuWcsOWMuiIsICJ2YWx1ZSI6IGZbImFyZWEiXX0sCiAgICAgICAgICAgICAgICB7ImtleSI6ICJ5ZWFyIiwgIm5hbWUiOiAi5bm05Lu9IiwgInZhbHVlIjogZlsieWVhciJdfV0KCiAgICBkZWYgaG9tZUNvbnRlbnQoc2VsZiwgZmlsdGVyKToKICAgICAgICBpZiBzZWxmLnBhbl9vbmx5OgogICAgICAgICAgICByZXMgPSB7ImNsYXNzIjogc2VsZi5VQ19DTEFTU0VTfQogICAgICAgICAgICBpZiBmaWx0ZXI6CiAgICAgICAgICAgICAgICByb3dzID0gW3IgZm9yIHIgaW4gc2VsZi5fbWFjY21zX2ZpbHRlcl9yb3dzKCkgaWYgclsia2V5Il0gIT0gImNhdGVJZCJdCiAgICAgICAgICAgICAgICByZXNbImZpbHRlcnMiXSA9IHtjWyJ0eXBlX2lkIl06IHJvd3MgZm9yIGMgaW4gc2VsZi5VQ19DTEFTU0VTIGlmIGNbInR5cGVfaWQiXSAhPSAiVUPpppbpobUifQogICAgICAgICAgICByZXR1cm4gcmVzCiAgICAgICAgY2xhc3NlcyA9IFtdCiAgICAgICAgZm9yIHMgaW4gU0lURVM6CiAgICAgICAgICAgIGNsYXNzZXMuYXBwZW5kKHsidHlwZV9pZCI6IHNbImlkIl0sICJ0eXBlX25hbWUiOiBzWyJuYW1lIl19KQogICAgICAgIHJlcyA9IHsiY2xhc3MiOiBjbGFzc2VzfQogICAgICAgIGlmIGZpbHRlcjoKICAgICAgICAgICAgZmlsdGVycyA9IHt9CiAgICAgICAgICAgIGZvciBzIGluIFNJVEVTOgogICAgICAgICAgICAgICAgaWYgc1sidHlwZSJdIGluICgid2Vic2hhcmUiLCAid29nZyIpOgogICAgICAgICAgICAgICAgICAgIHJvd3MgPSBzZWxmLl9tYWNjbXNfZmlsdGVyX3Jvd3MocykKICAgICAgICAgICAgICAgICAgICByb3dzLmFwcGVuZCh7ImtleSI6ICJ1YyIsICJuYW1lIjogIui1hOa6kCIsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICJ2YWx1ZSI6IFt7Im4iOiAi5YWo6YOoIiwgInYiOiAiMCJ9LCB7Im4iOiAi5LuFVUPlhY3nmbsiLCAidiI6ICIxIn1dfSkKICAgICAgICAgICAgICAgICAgICByb3dzLmFwcGVuZCh7ImtleSI6ICJxdWFyayIsICJuYW1lIjogIuWkuOWFiyIsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICJ2YWx1ZSI6IFt7Im4iOiAi5LiN6ZmQIiwgInYiOiAiMCJ9LCB7Im4iOiAi5LuF5aS45YWL5YWN55m7IiwgInYiOiAiMSJ9XX0pCiAgICAgICAgICAgICAgICAgICAgZmlsdGVyc1tzWyJpZCJdXSA9IHJvd3MKICAgICAgICAgICAgICAgIGVsaWYgc1sidHlwZSJdID09ICJiYnMiIGFuZCBzLmdldCgiY2F0cyIpOgogICAgICAgICAgICAgICAgICAgIGZpbHRlcnNbc1siaWQiXV0gPSBbeyJrZXkiOiAiY2F0ZUlkIiwgIm5hbWUiOiAi5YiG57G7IiwgInZhbHVlIjogc1siY2F0cyJdfV0KICAgICAgICAgICAgICAgIGVsaWYgc1sidHlwZSJdIGluICgiZ2FyZGVuIiwgImRtaHkiLCAiZ2FyZGVubWl4IikgYW5kIHMuZ2V0KCJjYXRzIik6CiAgICAgICAgICAgICAgICAgICAgZmlsdGVyc1tzWyJpZCJdXSA9IFt7ImtleSI6ICJjYXRlSWQiLCAibmFtZSI6ICLliIbnsbsiLCAidmFsdWUiOiBzWyJjYXRzIl19XQogICAgICAgICAgICAgICAgZWxpZiBzWyJ0eXBlIl0gPT0gInpoaW5hbiI6CiAgICAgICAgICAgICAgICAgICAgZmlsdGVyc1tzWyJpZCJdXSA9IFt7ImtleSI6ICJjYXRlSWQiLCAibmFtZSI6ICLliIbnsbsiLCAidmFsdWUiOiBaSElOQU5fQ0FUU31dCiAgICAgICAgICAgIHJlc1siZmlsdGVycyJdID0gZmlsdGVycwogICAgICAgIHJldHVybiByZXMKCiAgICBkZWYgaG9tZVZpZGVvQ29udGVudChzZWxmKToKICAgICAgICByZXR1cm4geyJsaXN0IjogW119CgogICAgIyAtLS0tLS0tLS0tIOWIhuexu++8mlVD5LiT56uZ5oyJ5YaF5a655YiG57G75bm26KGM6IGa5ZCI77yb6IGa5ZCI5qih5byP5oyJ56uZ54K55YiG5Y+RIC0tLS0tLS0tLS0KICAgIGRlZiBfdWNfZmV0Y2hfc2l0ZShzZWxmLCBzaXRlLCB0aWQsIHBnLCBleHRlbmQpOgogICAgICAgICIiIuWNleermeWPluS4gOmhteWIhuexu++8iFVD5LiT56uZ55So77yJ77yMd29nZyDotbAgc2x1ZyDmmKDlsITvvJtVQ+mmlumhtSDkuI3orr4gY2F0ZUlkIOeUqOermeeCuem7mOiupCIiIgogICAgICAgIGlmIHNlbGYuX3NpdGVfZGVhZChzaXRlKToKICAgICAgICAgICAgcmV0dXJuIHNpdGUsIFtdCiAgICAgICAgX2Vuc3VyZV91cmwoc2l0ZSkKICAgICAgICBpZiBzZWxmLl9zaXRlX2RlYWQoc2l0ZSk6CiAgICAgICAgICAgIHJldHVybiBzaXRlLCBbXQogICAgICAgIHRyeToKICAgICAgICAgICAgdCA9IHNpdGVbInR5cGUiXQogICAgICAgICAgICBpZiB0IGluICgid2Vic2hhcmUiLCAid29nZyIpOgogICAgICAgICAgICAgICAgZXh0ID0gZGljdChleHRlbmQgb3Ige30pCiAgICAgICAgICAgICAgICBpZiBzdHIodGlkKSBpbiBzZWxmLldPR0dfQ0FUX01BUDoKICAgICAgICAgICAgICAgICAgICBleHRbImNhdGVJZCJdID0gc2VsZi5XT0dHX0NBVF9NQVBbc3RyKHRpZCldIGlmIHQgPT0gIndvZ2ciIGVsc2Ugc3RyKHRpZCkKICAgICAgICAgICAgICAgIGVsc2U6CiAgICAgICAgICAgICAgICAgICAgZXh0LnBvcCgiY2F0ZUlkIiwgTm9uZSkKICAgICAgICAgICAgICAgIHZvZHMgPSBtYWNjbXNfY2F0ZWdvcnkoc2l0ZSwgdGlkLCBwZywgZXh0KQogICAgICAgICAgICBlbGlmIHQgPT0gImtrcGFuIjoKICAgICAgICAgICAgICAgIHZvZHMgPSBra3Bhbl9jYXRlZ29yeShzaXRlLCB0aWQsIHBnLCBleHRlbmQgb3Ige30pCiAgICAgICAgICAgIGVsc2U6CiAgICAgICAgICAgICAgICByZXR1cm4gc2l0ZSwgW10KICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICBzZWxmLl9tYXJrX2RlYWQoc2l0ZSkKICAgICAgICAgICAgdm9kcyA9IFtdCiAgICAgICAgcmV0dXJuIHNpdGUsIHZvZHNbOjEyXQoKICAgIGRlZiBjYXRlZ29yeUNvbnRlbnQoc2VsZiwgdGlkLCBwZywgZmlsdGVyLCBleHRlbmQpOgogICAgICAgIGlmIHNlbGYucGFuX29ubHk6CiAgICAgICAgICAgIHBvb2wgPSBbc2VsZi5zaXRlc1tpXSBmb3IgaSBpbiBzZWxmLlVDX1NSQyBpZiBpIGluIHNlbGYuc2l0ZXNdCiAgICAgICAgICAgICMg5o6o6I2QL+WGheWuueWIhuexu+e7n+S4gOWFqOermeW5tuihjOaLieWPlu+8iOaOqOiNkOaXp+eJiOi9rua1geWNleermSDihpIg5pW06aG15Y+q5pyJ5pyo5YG25LiA5a6277yM5bey5pS577yJCiAgICAgICAgICAgICMg5o6o6I2Q6aG15ZCE56uZ5Lqk5Y+J5re35o6S77yM56ysIDEg5bGP5bCx5piv5aSa5p2l5rqQ77yb5YiG57G76aG15L+d5oyB5Y6f6aG65bqPCiAgICAgICAgICAgIGV4ID0gVGhyZWFkUG9vbEV4ZWN1dG9yKG1heF93b3JrZXJzPW1heCgxLCBsZW4ocG9vbCkpKQogICAgICAgICAgICBmdXRzID0gW2V4LnN1Ym1pdChzZWxmLl91Y19mZXRjaF9zaXRlLCBzLCB0aWQsIHBnLCB7fSBpZiB0aWQgPT0gIlVD6aaW6aG1IiBlbHNlIGV4dGVuZCkKICAgICAgICAgICAgICAgICAgICBmb3IgcyBpbiBwb29sXQogICAgICAgICAgICBidWNrZXRzLCB2b2RzID0gW10sIFtdCiAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgIGRvbmUsIF8gPSB3YWl0KGZ1dHMsIHRpbWVvdXQ9c2VsZi5TRUFSQ0hfVElNRU9VVCkKICAgICAgICAgICAgICAgIGZvciBmIGluIGRvbmU6CiAgICAgICAgICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgICAgICAgICBzaXRlLCB2cyA9IGYucmVzdWx0KCkKICAgICAgICAgICAgICAgICAgICAgICAgZm9yIHYgaW4gdnM6CiAgICAgICAgICAgICAgICAgICAgICAgICAgICB2WyJfc2lkMCJdID0gc2l0ZVsiaWQiXQogICAgICAgICAgICAgICAgICAgICAgICBpZiB2czoKICAgICAgICAgICAgICAgICAgICAgICAgICAgIGJ1Y2tldHMuYXBwZW5kKHZzKQogICAgICAgICAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICAgICAgICAgIHBhc3MKICAgICAgICAgICAgZmluYWxseToKICAgICAgICAgICAgICAgIGV4LnNodXRkb3duKHdhaXQ9RmFsc2UpCiAgICAgICAgICAgIGlmIHRpZCA9PSAiVUPpppbpobUiOgogICAgICAgICAgICAgICAgd2hpbGUgYnVja2V0czoKICAgICAgICAgICAgICAgICAgICByZXN0ID0gW10KICAgICAgICAgICAgICAgICAgICBmb3IgYiBpbiBidWNrZXRzOgogICAgICAgICAgICAgICAgICAgICAgICB2b2RzLmFwcGVuZChiLnBvcCgwKSkKICAgICAgICAgICAgICAgICAgICAgICAgaWYgYjoKICAgICAgICAgICAgICAgICAgICAgICAgICAgIHJlc3QuYXBwZW5kKGIpCiAgICAgICAgICAgICAgICAgICAgYnVja2V0cyA9IHJlc3QKICAgICAgICAgICAgZWxzZToKICAgICAgICAgICAgICAgIGZvciBiIGluIGJ1Y2tldHM6CiAgICAgICAgICAgICAgICAgICAgdm9kcy5leHRlbmQoYikKICAgICAgICAgICAgaWYgbm90IHZvZHM6CiAgICAgICAgICAgICAgICByZXR1cm4geyJsaXN0IjogW10sICJwYWdlIjogaW50KHBnIG9yIDEpLCAicGFnZWNvdW50IjogMSwgImxpbWl0IjogOTAsICJ0b3RhbCI6IDB9CiAgICAgICAgICAgICMg6Leo56uZ57uf5LiA6aqM5pKt77ya5YWx5Lqr57q/56iL5rGgICsg5YWo5bGA5pe26ZmQ77yM5YWI6aqM5a6M5YWI5Ye677yM5oWi56uZ5LiN5YaN5ouW5ruh5pW06L2uCiAgICAgICAgICAgICMg5YiG57G7L+aOqOiNkOmmlui9veWFqOWGt++8iOmTvuaOpee8k+WtmOOAgemqjOaSree8k+WtmOmDveepuu+8ie+8jDE2IOe6v+eoiyDDlyAxMnMg6aqM5LiN5a6MIOKGkiDpppblsY/nqbrjgIHopoHmiYvliqjliLfmlrDvvJsKICAgICAgICAgICAgIyDov5nph4zmiorlubblj5Hmj5DliLAgMzLvvIzml7bpmZDmjInlgJnpgInmlbDoh6rpgILlupTvvIjlsIHpobYgMjBz77yJ77yM6aaW6L295LiA5qyh5Ye66b2QCiAgICAgICAgICAgIHZ0ID0gbWluKDIwLCBtYXgoc2VsZi5WRVJJRllfVElNRU9VVCwgbGVuKHZvZHMpIC8vIDYpKQogICAgICAgICAgICBva192b2RzID0gc2VsZi5fdmVyaWZ5X21peGVkKHZvZHMsIGNoZWNrX3BsYXk9VHJ1ZSwgdGltZW91dD12dCwgd29ya2Vycz0zMikKICAgICAgICAgICAgZm9yIHYgaW4gb2tfdm9kczoKICAgICAgICAgICAgICAgIHNpZCA9IHYucG9wKCJfc2lkMCIsICIiKQogICAgICAgICAgICAgICAgdlsidm9kX2lkIl0gPSBmIntzaWR9QHt2Wyd2b2RfaWQnXX0iCiAgICAgICAgICAgICAgICBzZWxmLl90YWdfdGl0bGUodikKICAgICAgICAgICAgICAgIHZbInZvZF9yZW1hcmtzIl0gPSBmIntzaWR9IHwge3YuZ2V0KCd2b2RfcmVtYXJrcycsICcnKX0iLnN0cmlwKCIgfCIpCiAgICAgICAgICAgIHJldHVybiB7Imxpc3QiOiBva192b2RzLCAicGFnZSI6IGludChwZyBvciAxKSwgInBhZ2Vjb3VudCI6IDk5OSwgImxpbWl0IjogOTAsICJ0b3RhbCI6IDk5OTk5OX0KICAgICAgICBzaXRlID0gc2VsZi5zaXRlcy5nZXQodGlkKQogICAgICAgIGlmIG5vdCBzaXRlOgogICAgICAgICAgICByZXR1cm4geyJsaXN0IjogW119CiAgICAgICAgX2Vuc3VyZV91cmwoc2l0ZSkKICAgICAgICB0cnk6CiAgICAgICAgICAgIHQgPSBzaXRlWyJ0eXBlIl0KICAgICAgICAgICAgaWYgdCBpbiAoIndlYnNoYXJlIiwgIndvZ2ciKToKICAgICAgICAgICAgICAgIHZvZHMgPSBtYWNjbXNfY2F0ZWdvcnkoc2l0ZSwgdGlkLCBwZywgZXh0ZW5kIG9yIHt9KQogICAgICAgICAgICBlbGlmIHQgPT0gImtrcGFuIjoKICAgICAgICAgICAgICAgIHZvZHMgPSBra3Bhbl9jYXRlZ29yeShzaXRlLCB0aWQsIHBnLCBleHRlbmQgb3Ige30pCiAgICAgICAgICAgIGVsaWYgdCA9PSAiamlrZSI6CiAgICAgICAgICAgICAgICB2b2RzID0gamlrZV9jYXRlZ29yeShzaXRlLCB0aWQsIHBnLCBleHRlbmQgb3Ige30pCiAgICAgICAgICAgIGVsaWYgdCA9PSAiYWlwYW4iOgogICAgICAgICAgICAgICAgdm9kcyA9IGFpcGFuX2NhdGVnb3J5KHNpdGUsIHRpZCwgcGcsIGV4dGVuZCBvciB7fSkKICAgICAgICAgICAgZWxpZiB0ID09ICJ6aGluYW4iOgogICAgICAgICAgICAgICAgdm9kcyA9IHpoaW5hbl9jYXRlZ29yeShzaXRlLCB0aWQsIHBnLCBleHRlbmQgb3Ige30pCiAgICAgICAgICAgIGVsaWYgdCA9PSAic2h1YW5neGluZyI6CiAgICAgICAgICAgICAgICB2b2RzID0gc2h1YW5neGluZ19jYXRlZ29yeShzaXRlLCB0aWQsIHBnLCBleHRlbmQgb3Ige30pCiAgICAgICAgICAgIGVsaWYgdCA9PSAiZ2FyZGVuIjoKICAgICAgICAgICAgICAgIHZvZHMgPSBnYXJkZW5fY2F0ZWdvcnkoc2l0ZSwgdGlkLCBwZywgZXh0ZW5kIG9yIHt9KQogICAgICAgICAgICBlbGlmIHQgPT0gImRtaHkiOgogICAgICAgICAgICAgICAgdm9kcyA9IGRtaHlfY2F0ZWdvcnkoc2l0ZSwgdGlkLCBwZywgZXh0ZW5kIG9yIHt9KQogICAgICAgICAgICBlbGlmIHQgPT0gImdhcmRlbm1peCI6CiAgICAgICAgICAgICAgICB2b2RzID0gZ2FyZGVubWl4X2NhdGVnb3J5KHNpdGUsIHRpZCwgcGcsIGV4dGVuZCBvciB7fSkKICAgICAgICAgICAgZWxpZiB0ID09ICJiYnMiOgogICAgICAgICAgICAgICAgdm9kcyA9IGJic19jYXRlZ29yeShzaXRlLCB0aWQsIHBnLCBleHRlbmQgb3Ige30pCiAgICAgICAgICAgIGVsc2U6CiAgICAgICAgICAgICAgICB2b2RzID0gW10KICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICB2b2RzID0gW10KICAgICAgICAjICLku4VVQ+WFjeeZuyLnrZvpgInvvJrpu5jorqTlj6rmn6XmnInml6AgVUMg6ZO+5o6l77yI5b+r77yJ77ybZmFzdD0wIOaXtumAkOadoeivleaSre+8iOWHhuS9huaFou+8iQogICAgICAgIGV4dCA9IGV4dGVuZCBvciB7fQogICAgICAgIGlmIHNpdGVbInR5cGUiXSBpbiAoIndlYnNoYXJlIiwgIndvZ2ciLCAia2twYW4iKSBhbmQgdm9kczoKICAgICAgICAgICAgaWYgc3RyKGV4dC5nZXQoInVjIikpID09ICIxIjoKICAgICAgICAgICAgICAgIHZvZHMgPSBzZWxmLl92ZXJpZnlfcGFuKHNpdGUsIHZvZHMsIGNoZWNrX3BsYXk9bm90IHNlbGYuZmFzdF9maWx0ZXIsIGtpbmRzPSgiVUMiLCkpCiAgICAgICAgICAgIGlmIHN0cihleHQuZ2V0KCJxdWFyayIpKSA9PSAiMSI6CiAgICAgICAgICAgICAgICB2b2RzID0gc2VsZi5fdmVyaWZ5X3BhbihzaXRlLCB2b2RzLCBjaGVja19wbGF5PW5vdCBzZWxmLmZhc3RfZmlsdGVyLCBraW5kcz0oIuWkuOWFiyIsKSkKICAgICAgICBmb3IgdiBpbiB2b2RzOgogICAgICAgICAgICB2WyJ2b2RfaWQiXSA9IGYie3NpdGVbJ2lkJ119QHt2Wyd2b2RfaWQnXX0iCiAgICAgICAgICAgIHNlbGYuX3RhZ190aXRsZSh2KQogICAgICAgIHJldHVybiB7Imxpc3QiOiB2b2RzLCAicGFnZSI6IHBnLCAicGFnZWNvdW50IjogOTk5LCAibGltaXQiOiA5MCwgInRvdGFsIjogOTk5OTk5fQoKICAgICMgLS0tLS0tLS0tLSDmkJzntKLvvJrkuIDmrKHmkJzlhajpg6jnq5nvvIzluKbmgLvml7bpmZDvvIzmhaLnq5nnm7TmjqXmlL7lvIMgLS0tLS0tLS0tLQogICAgZGVmIF9zaXRlX3NlYXJjaChzZWxmLCBzaXRlLCBrZXksIHBnKToKICAgICAgICAiIiLmjInnq5nngrnnsbvlnovliIblj5HmkJzntKLvvIjkuI3pqozor4HjgIHkuI3moIforrDvvIkiIiIKICAgICAgICB0ID0gc2l0ZVsidHlwZSJdCiAgICAgICAgaWYgdCBpbiAoIndlYnNoYXJlIiwgIndvZ2ciKToKICAgICAgICAgICAgcmV0dXJuIG1hY2Ntc19zZWFyY2goc2l0ZSwga2V5LCBwZykKICAgICAgICBpZiB0ID09ICJra3BhbiI6CiAgICAgICAgICAgIHJldHVybiBra3Bhbl9zZWFyY2goc2l0ZSwga2V5LCBwZykKICAgICAgICBpZiB0ID09ICJqaWtlIjoKICAgICAgICAgICAgcmV0dXJuIGppa2Vfc2VhcmNoKHNpdGUsIGtleSwgcGcpCiAgICAgICAgaWYgdCA9PSAiYWlwYW4iOgogICAgICAgICAgICByZXR1cm4gYWlwYW5fc2VhcmNoKHNpdGUsIGtleSwgcGcpCiAgICAgICAgaWYgdCA9PSAicXVwYW4iOgogICAgICAgICAgICByZXR1cm4gcXVwYW5fc2VhcmNoKHNpdGUsIGtleSwgcGcpCiAgICAgICAgaWYgdCA9PSAicGFuc291IjoKICAgICAgICAgICAgcmV0dXJuIHBhbnNvdV9zZWFyY2goc2l0ZSwga2V5LCBwZykKICAgICAgICBpZiB0ID09ICJkYXBhbnNvIjoKICAgICAgICAgICAgcmV0dXJuIGRhcGFuc29fc2VhcmNoKHNpdGUsIGtleSwgcGcpCiAgICAgICAgaWYgdCA9PSAicHNvdSI6CiAgICAgICAgICAgIHJldHVybiBwc291X3NlYXJjaChzaXRlLCBrZXksIHBnKQogICAgICAgIGlmIHQgPT0gInl1bnNvIjoKICAgICAgICAgICAgcmV0dXJuIHl1bnNvX3NlYXJjaChzaXRlLCBrZXksIHBnKQogICAgICAgIGlmIHQgPT0gIm1pcGFuIjoKICAgICAgICAgICAgcmV0dXJuIG1pcGFuX3NlYXJjaChzaXRlLCBrZXksIHBnKQogICAgICAgIGlmIHQgPT0gInpoaW5hbiI6CiAgICAgICAgICAgIHJldHVybiB6aGluYW5fc2VhcmNoKHNpdGUsIGtleSwgcGcpCiAgICAgICAgaWYgdCA9PSAic2h1YW5neGluZyI6CiAgICAgICAgICAgIHJldHVybiBzaHVhbmd4aW5nX3NlYXJjaChzaXRlLCBrZXksIHBnKQogICAgICAgIGlmIHQgPT0gImdhcmRlbm1peCI6CiAgICAgICAgICAgIHJldHVybiBnYXJkZW5taXhfc2VhcmNoKHNpdGUsIGtleSwgcGcpCiAgICAgICAgaWYgdCA9PSAiZ2FyZGVuIjoKICAgICAgICAgICAgcmV0dXJuIGdhcmRlbl9zZWFyY2goc2l0ZSwga2V5LCBwZykKICAgICAgICBpZiB0ID09ICJkbWh5IjoKICAgICAgICAgICAgcmV0dXJuIGRtaHlfc2VhcmNoKHNpdGUsIGtleSwgcGcpCiAgICAgICAgaWYgdCA9PSAiYmJzIjoKICAgICAgICAgICAgcmV0dXJuIGJic19zZWFyY2goc2l0ZSwga2V5LCBwZykKICAgICAgICByZXR1cm4gW10KCiAgICBAc3RhdGljbWV0aG9kCiAgICBkZWYgX3RhZ190aXRsZSh2KToKICAgICAgICAiIiLliaflkI3nvJbov5sgdm9kX2lk77yI5LuF572R55uY55u06ZO+5Z6L77yJ77ya5Y6G5Y+yL+aUtuiXj+WPquWtmCB2b2RfaWTvvIwKICAgICAgICDph43lkK/lkI4gZGV0YWlsQ29udGVudCDku44gX3Q9IOWPguaVsOi/mOWOn+WJp+WQje+8jOS4jemdoOS8mua2iOWkseeahOWGheWtmOe8k+WtmCIiIgogICAgICAgIHUgPSB2LmdldCgidm9kX2lkIiwgIiIpCiAgICAgICAgdCA9ICh2LmdldCgidm9kX25hbWUiKSBvciAiIikuc3RyaXAoKQogICAgICAgIGlmIG5vdCB0IG9yIHQuc3RhcnRzd2l0aCgiaHR0cCIpIG9yICJfdD0iIGluIHU6CiAgICAgICAgICAgIHJldHVybgogICAgICAgIGlmIG5vdCBhbnkocnguc2VhcmNoKHUpIGZvciBfLCByeCBpbiBQQU5fUkVTKToKICAgICAgICAgICAgcmV0dXJuCiAgICAgICAgdlsidm9kX2lkIl0gPSB1ICsgKCImIiBpZiAiPyIgaW4gdSBlbHNlICI/IikgKyAiX3Q9IiArIHF1b3RlKHQsIHNhZmU9IiIpCgogICAgZGVmIHNlYXJjaENvbnRlbnQoc2VsZiwga2V5LCBxdWljaywgcGc9IjEiKToKICAgICAgICBpZiBzZWxmLnBhbl9vbmx5OgogICAgICAgICAgICAjIFVD5LiT56uZ5pCc57Si77ya5YWo6YOo56uZ54K56YO95pCc77yM5YCZ6YCJ57uf5LiA6L+HIFVDIOW8uuajgOa1i++8iOajgOa1i+acrOi6q+S4jeWPmO+8ie+8jOe7k+aenOS4jeWOu+mHjeOAggogICAgICAgICAgICAjIOWFiOW5tuihjOWPquWPluWAmemAie+8jOWGjeWFseS6q+e6v+eoi+axoOmZkOaXtumqjOaSre+8muaFouermeS4jeWGjeaKiuaVtOi9ruaLlua7oei/mOiiq+aVtOS9k+S4ouW8gwogICAgICAgICAgICBkZWYgZmV0Y2goc2l0ZSk6CiAgICAgICAgICAgICAgICBpZiBzZWxmLl9zaXRlX2RlYWQoc2l0ZSk6CiAgICAgICAgICAgICAgICAgICAgcmV0dXJuIFtdCiAgICAgICAgICAgICAgICBfZW5zdXJlX3VybChzaXRlKQogICAgICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgICAgIHZvZHMgPSBzZWxmLl9zaXRlX3NlYXJjaChzaXRlLCBrZXksIHBnKQogICAgICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgICAgICBzZWxmLl9tYXJrX2RlYWQoc2l0ZSkKICAgICAgICAgICAgICAgICAgICB2b2RzID0gW10KICAgICAgICAgICAgICAgIGZvciB2IGluIHZvZHNbOjEyXToKICAgICAgICAgICAgICAgICAgICB2WyJfc2lkMCJdID0gc2l0ZVsiaWQiXQogICAgICAgICAgICAgICAgcmV0dXJuIHZvZHNbOjEyXQogICAgICAgICAgICBjYW5kcyA9IHNlbGYuX3J1bl9wYXJhbGxlbChsaXN0KHNlbGYuc2l0ZXMudmFsdWVzKCkpLCBmZXRjaCwgc2VsZi5TRUFSQ0hfVElNRU9VVCkKICAgICAgICAgICAgb2sgPSBzZWxmLl92ZXJpZnlfbWl4ZWQoY2FuZHMsIGNoZWNrX3BsYXk9VHJ1ZSwgdGltZW91dD1zZWxmLlZFUklGWV9USU1FT1VUKSAgIyDlvLrmo4DmtYvvvJrlj6rnlZnnnJ/og73mkq3nmoQKICAgICAgICAgICAgZm9yIHYgaW4gb2s6CiAgICAgICAgICAgICAgICBzaWQgPSB2LnBvcCgiX3NpZDAiLCAiIikKICAgICAgICAgICAgICAgIHZbInZvZF9pZCJdID0gZiJ7c2lkfUB7dlsndm9kX2lkJ119IgogICAgICAgICAgICAgICAgc2VsZi5fdGFnX3RpdGxlKHYpCiAgICAgICAgICAgICAgICB2WyJ2b2RfcmVtYXJrcyJdID0gZiJ7c2lkfSB8IHt2LmdldCgndm9kX3JlbWFya3MnLCAnJyl9Ii5zdHJpcCgiIHwiKQogICAgICAgICAgICByZXR1cm4geyJsaXN0Ijogb2t9CiAgICAgICAgZGVmIGRvKHNpdGUpOgogICAgICAgICAgICBpZiBzZWxmLl9zaXRlX2RlYWQoc2l0ZSk6CiAgICAgICAgICAgICAgICByZXR1cm4gW10KICAgICAgICAgICAgX2Vuc3VyZV91cmwoc2l0ZSkKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgdm9kcyA9IHNlbGYuX3NpdGVfc2VhcmNoKHNpdGUsIGtleSwgcGcpCiAgICAgICAgICAgICAgICBmb3IgdiBpbiB2b2RzOgogICAgICAgICAgICAgICAgICAgIHZbInZvZF9pZCJdID0gZiJ7c2l0ZVsnaWQnXX1Ae3ZbJ3ZvZF9pZCddfSIKICAgICAgICAgICAgICAgICAgICBzZWxmLl90YWdfdGl0bGUodikKICAgICAgICAgICAgICAgICAgICB2WyJ2b2RfcmVtYXJrcyJdID0gZiJ7c2l0ZVsnaWQnXX0gfCB7di5nZXQoJ3ZvZF9yZW1hcmtzJywgJycpfSIuc3RyaXAoIiB8IikKICAgICAgICAgICAgICAgIHJldHVybiB2b2RzCiAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICBzZWxmLl9tYXJrX2RlYWQoc2l0ZSkKICAgICAgICAgICAgICAgIHJldHVybiBbXQogICAgICAgIHJldHVybiB7Imxpc3QiOiBzZWxmLl9ydW5fcGFyYWxsZWwobGlzdChzZWxmLnNpdGVzLnZhbHVlcygpKSwgZG8sIHNlbGYuU0VBUkNIX1RJTUVPVVQpfQoKICAgIEBzdGF0aWNtZXRob2QKICAgIGRlZiBfcnVuX3BhcmFsbGVsKGl0ZW1zLCBmbiwgdGltZW91dCk6CiAgICAgICAgIiIi5bm26KGM5omn6KGMIGZuKGl0ZW0p77yMdGltZW91dCDnp5LlhoXmsqHmlLblroznmoTmhaLku7vliqHnm7TmjqXkuKLlvIMiIiIKICAgICAgICBtZXJnZWQgPSBbXQogICAgICAgIGV4ID0gVGhyZWFkUG9vbEV4ZWN1dG9yKG1heF93b3JrZXJzPW1heCgxLCBsZW4oaXRlbXMpKSkKICAgICAgICB0cnk6CiAgICAgICAgICAgIGZ1dHMgPSBbZXguc3VibWl0KGZuLCBpdCkgZm9yIGl0IGluIGl0ZW1zXQogICAgICAgICAgICBkb25lLCBfID0gd2FpdChmdXRzLCB0aW1lb3V0PXRpbWVvdXQpCiAgICAgICAgICAgIGZvciBmIGluIGRvbmU6CiAgICAgICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICAgICAgbWVyZ2VkLmV4dGVuZChmLnJlc3VsdCgpKQogICAgICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgICAgICBwYXNzCiAgICAgICAgZmluYWxseToKICAgICAgICAgICAgZXguc2h1dGRvd24od2FpdD1GYWxzZSkKICAgICAgICByZXR1cm4gbWVyZ2VkCgogICAgZGVmIF9wdXNoZWRfZm9sZGVyX25hbWUoc2VsZiwga2luZCwgbGluayk6CiAgICAgICAgIiIi5o6o6YCB6KO45YiG5Lqr5pe26K+75Y+W5qC555uu5b2V5Lit55qE5paH5Lu25aS55ZCN77yb5rKh5pyJ5paH5Lu25aS55YiZ5Lqk57uZ5Y6f5paH5Lu25ZCN5YWc5bqV44CCIiIiCiAgICAgICAgdHJ5OgogICAgICAgICAgICBkcml2ZSA9IHNlbGYucXVhcmsgaWYga2luZCA9PSAi5aS45YWLIiBlbHNlIHNlbGYudWMKICAgICAgICAgICAgbWF0Y2ggPSBkcml2ZS5TSEFSRV9SRS5zZWFyY2gobGluayBvciAiIikKICAgICAgICAgICAgaWYgbm90IG1hdGNoOgogICAgICAgICAgICAgICAgcmV0dXJuICIiCiAgICAgICAgICAgIHB3ZF9pZCwgcGFzc2NvZGUgPSBtYXRjaC5ncm91cCgxKSwgbWF0Y2guZ3JvdXAoMikgb3IgIiIKICAgICAgICAgICAgc3Rva2VuID0gZHJpdmUuX2dldF9zdG9rZW4ocHdkX2lkLCBwYXNzY29kZSkKICAgICAgICAgICAgaWYgbm90IHN0b2tlbjoKICAgICAgICAgICAgICAgIHJldHVybiAiIgogICAgICAgICAgICBwciA9ICJ1Y3BybyIgaWYga2luZCA9PSAi5aS45YWLIiBlbHNlICJVQ0Jyb3dzZXIiCiAgICAgICAgICAgIHVybCA9IChmIntkcml2ZS5QQ19BUEl9L3NoYXJlL3NoYXJlcGFnZS9kZXRhaWw/cHI9e3ByfSZmcj1wYyIKICAgICAgICAgICAgICAgICAgIGYiJnB3ZF9pZD17cHdkX2lkfSZzdG9rZW49e3F1b3RlKHN0b2tlbil9JnBkaXJfZmlkPTAiCiAgICAgICAgICAgICAgICAgICAiJmZvcmNlPTAmX3BhZ2U9MSZfc2l6ZT01MCZfc29ydD1maWxlX3R5cGU6YXNjLGZpbGVfbmFtZTphc2MiKQogICAgICAgICAgICBpZiBraW5kID09ICLlpLjlhYsiOgogICAgICAgICAgICAgICAgcmVzcG9uc2UgPSBkcml2ZS5zZXNzaW9uLmdldCh1cmwsIGhlYWRlcnM9ZHJpdmUuX2hlYWRlcnMoKSwgdGltZW91dD0xMCkKICAgICAgICAgICAgZWxzZToKICAgICAgICAgICAgICAgIHJlc3BvbnNlID0gcmVxdWVzdHMuZ2V0KHVybCwgaGVhZGVycz1kcml2ZS5faGVhZGVyc19jb21tb24oKSwgdGltZW91dD0xMCkKICAgICAgICAgICAgaXRlbXMgPSAoKHJlc3BvbnNlLmpzb24oKS5nZXQoImRhdGEiKSBvciB7fSkuZ2V0KCJsaXN0Iikgb3IgW10pCiAgICAgICAgICAgIGZvciBpdGVtIGluIGl0ZW1zOgogICAgICAgICAgICAgICAgaWYgaXRlbS5nZXQoImRpciIpIGFuZCBpdGVtLmdldCgiZmlsZV9uYW1lIik6CiAgICAgICAgICAgICAgICAgICAgcmV0dXJuIGl0ZW1bImZpbGVfbmFtZSJdLnN0cmlwKCkKICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICBwYXNzCiAgICAgICAgcmV0dXJuICIiCgogICAgIyAtLS0tLS0tLS0tIOivpuaDhe+8mumAmueUqOe9keebmOmTvuaOpeaPkOWPliArIFVDIOWxleW8gCAtLS0tLS0tLS0tCiAgICBkZWYgZGV0YWlsQ29udGVudChzZWxmLCBhcnJheSk6CiAgICAgICAgaWYgbm90IGFycmF5OgogICAgICAgICAgICByZXR1cm4geyJsaXN0IjogW119CiAgICAgICAgdm9kX2lkID0gYXJyYXlbMF0KICAgICAgICBpZiAiQCIgbm90IGluIHZvZF9pZDoKICAgICAgICAgICAgIyDmjqjpgIHnmoTljp/lp4vliIbkuqvpk77mjqXvvJrnm7TmjqXlvZPnvZHnm5jpk77mjqXlsZXlvIDvvIhVQyDlhY3nmbvnm7Tpk77vvIkKICAgICAgICAgICAgcGFucyA9IHt9CiAgICAgICAgICAgIGZvciBuYW1lLCByeCBpbiBQQU5fUkVTOgogICAgICAgICAgICAgICAgaWYgcnguc2VhcmNoKHZvZF9pZCk6CiAgICAgICAgICAgICAgICAgICAgcGFuc1tuYW1lXSA9IFt2b2RfaWRdCiAgICAgICAgICAgIGlmIG5vdCBwYW5zOgogICAgICAgICAgICAgICAgIyDpnZ7nvZHnm5jnm7Tpk77vvJrnhacgamFyIOeahCBQdXNoIOerme+8jOe7mSDnm7Tov54v5ZeF5o6iL+ino+aekCDkuInmnaHnur/ot68KICAgICAgICAgICAgICAgIHJldHVybiB7Imxpc3QiOiBbeyJ2b2RfaWQiOiB2b2RfaWQsICJ2b2RfbmFtZSI6IHZvZF9pZCwgInZvZF9waWMiOiAiIiwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICJ2b2RfcGxheV9mcm9tIjogIuebtOi/niQkJOWXheaOoiQkJOino+aekCIsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAidm9kX3BsYXlfdXJsIjogZiLmkq3mlL4ke3ZvZF9pZH0kJCTmkq3mlL4ke3ZvZF9pZH0kJCTmkq3mlL4ke3ZvZF9pZH0ifV19CiAgICAgICAgICAgIHRpdGxlID0gIiIKICAgICAgICAgICAgZm9yIGtpbmQgaW4gKCLlpLjlhYsiLCAiVUMiKToKICAgICAgICAgICAgICAgIGlmIHBhbnMuZ2V0KGtpbmQpOgogICAgICAgICAgICAgICAgICAgIHRpdGxlID0gc2VsZi5fcHVzaGVkX2ZvbGRlcl9uYW1lKGtpbmQsIHBhbnNba2luZF1bMF0pCiAgICAgICAgICAgICAgICAgICAgaWYgdGl0bGU6CiAgICAgICAgICAgICAgICAgICAgICAgIGJyZWFrCiAgICAgICAgICAgIHJldHVybiB7Imxpc3QiOiBbc2VsZi5fYnVpbGRfdm9kKHZvZF9pZCwgdGl0bGUgb3Igdm9kX2lkLCAiIiwgIiIsIHBhbnMpXX0KICAgICAgICBzaWQsIHJlYWxfaWQgPSB2b2RfaWQuc3BsaXQoIkAiLCAxKQogICAgICAgICMgdm9kX2lkIOWwvumDqOeahCBfdD0g5piv5pCc57Si5pe257yW56CB6L+b5Y6755qE5Ymn5ZCN77yI5Y6G5Y+yL+aUtuiXj+mHjeWQr+WQjui/mOWOn+eUqO+8ie+8m+WJpeaOieWGjee7meW8leaTjgogICAgICAgIG10YWcgPSByZS5zZWFyY2gociJbPyZdX3Q9KFteJl0qKSQiLCByZWFsX2lkKQogICAgICAgIHRhZ2dlZCA9IHVucXVvdGUobXRhZy5ncm91cCgxKSkgaWYgbXRhZyBlbHNlICIiCiAgICAgICAgaWYgbXRhZzoKICAgICAgICAgICAgcmVhbF9pZCA9IHJlYWxfaWRbOm10YWcuc3RhcnQoKV0KICAgICAgICBzaXRlID0gc2VsZi5zaXRlcy5nZXQoc2lkKQogICAgICAgIGlmIG5vdCBzaXRlOgogICAgICAgICAgICByZXR1cm4geyJsaXN0IjogW119CiAgICAgICAgX2Vuc3VyZV91cmwoc2l0ZSkKICAgICAgICB0cnk6CiAgICAgICAgICAgIHQgPSBzaXRlWyJ0eXBlIl0KICAgICAgICAgICAgaWYgdCBpbiAoIndlYnNoYXJlIiwgIndvZ2ciKToKICAgICAgICAgICAgICAgIHBhbnMsIHJhd19odG1sID0gbWFjY21zX2RldGFpbF9wYW5zKHNpdGUsIHJlYWxfaWQpCiAgICAgICAgICAgICAgICBzb3VwID0gQmVhdXRpZnVsU291cChyYXdfaHRtbCwgImh0bWwucGFyc2VyIikgaWYgQmVhdXRpZnVsU291cCBlbHNlIE5vbmUKICAgICAgICAgICAgICAgIHRpdGxlID0gKHNvdXAuc2VsZWN0X29uZSgiaDEiKSBvciBzb3VwLnNlbGVjdF9vbmUoInRpdGxlIikpLmdldF90ZXh0KHN0cmlwPVRydWUpIGlmIHNvdXAgZWxzZSAiIgogICAgICAgICAgICAgICAgcGljID0gIiIKICAgICAgICAgICAgICAgIGNvbnRlbnQgPSAiIgogICAgICAgICAgICAgICAgaWYgc291cDoKICAgICAgICAgICAgICAgICAgICBpbWcgPSBzb3VwLnNlbGVjdF9vbmUoIi5tb2R1bGUtaXRlbS1waWMgaW1nIikgb3Igc291cC5zZWxlY3Rfb25lKCIudmlkZW8tY292ZXIgaW1nIikKICAgICAgICAgICAgICAgICAgICBpZiBpbWc6CiAgICAgICAgICAgICAgICAgICAgICAgIHBpYyA9IGltZy5nZXQoImRhdGEtc3JjIikgb3IgaW1nLmdldCgic3JjIiwgIiIpCiAgICAgICAgICAgICAgICAgICAgaW5mbyA9IHNvdXAuc2VsZWN0X29uZSgiLm1vZHVsZS1pbmZvLWludHJvZHVjdGlvbi1jb250ZW50Iikgb3Igc291cC5zZWxlY3Rfb25lKCIudm9kX2NvbnRlbnQiKQogICAgICAgICAgICAgICAgICAgIGNvbnRlbnQgPSBpbmZvLmdldF90ZXh0KHN0cmlwPVRydWUpIGlmIGluZm8gZWxzZSAiIgogICAgICAgICAgICBlbGlmIHQgPT0gImtrcGFuIjoKICAgICAgICAgICAgICAgIHBhbnMsIGNvbnRlbnQgPSBra3Bhbl9kZXRhaWwoc2l0ZSwgcmVhbF9pZCkKICAgICAgICAgICAgICAgIHRpdGxlLCBwaWMgPSBjb250ZW50LCAiIgogICAgICAgICAgICBlbGlmIHQgPT0gImFpcGFuIjoKICAgICAgICAgICAgICAgIHBhbnMsIGNvbnRlbnQgPSBhaXBhbl9kZXRhaWwoc2l0ZSwgcmVhbF9pZCkKICAgICAgICAgICAgICAgIHRpdGxlLCBwaWMgPSBfTElOS19USVRMRVMuZ2V0KHJlYWxfaWQsICIiKSwgIiIKICAgICAgICAgICAgZWxpZiB0ID09ICJnYXJkZW5taXgiOgogICAgICAgICAgICAgICAgaWYgcmVhbF9pZC5zdGFydHN3aXRoKCJkbWh5OjoiKToKICAgICAgICAgICAgICAgICAgICBwYW5zLCB0aXRsZSwgY29udGVudCA9IGRtaHlfZGV0YWlsKF9taXhfZG1oeV9zaXRlKHNpdGUpLCByZWFsX2lkWzY6XSkKICAgICAgICAgICAgICAgIGVsc2U6CiAgICAgICAgICAgICAgICAgICAgcGFucywgdGl0bGUsIGNvbnRlbnQgPSBnYXJkZW5fZGV0YWlsKHNpdGUsIHJlYWxfaWQpCiAgICAgICAgICAgICAgICBwaWMgPSBfZ2FyZGVuX3Bvc3Rlcih0aXRsZSkgaWYgdGl0bGUgZWxzZSAiIgogICAgICAgICAgICBlbGlmIHQgPT0gImRtaHkiOgogICAgICAgICAgICAgICAgcGFucywgdGl0bGUsIGNvbnRlbnQgPSBkbWh5X2RldGFpbChzaXRlLCByZWFsX2lkKQogICAgICAgICAgICAgICAgcGljID0gX2dhcmRlbl9wb3N0ZXIodGl0bGUpIGlmIHRpdGxlIGVsc2UgIiIKICAgICAgICAgICAgZWxpZiB0IGluICgiamlrZSIsICJxdXBhbiIsICJtaXBhbiIsICJwYW5zb3UiLCAiZGFwYW5zbyIsICJwc291IiwgInl1bnNvIik6CiAgICAgICAgICAgICAgICBwYW5zID0ge30KICAgICAgICAgICAgICAgIGZvciBuYW1lLCByeCBpbiBQQU5fUkVTOgogICAgICAgICAgICAgICAgICAgIGlmIHJ4LnNlYXJjaChyZWFsX2lkKToKICAgICAgICAgICAgICAgICAgICAgICAgcGFuc1tuYW1lXSA9IFtyZWFsX2lkXQogICAgICAgICAgICAgICAgIyDliaflkI3vvJrikaB2b2RfaWQg6YeM55qEIF90IOe8luegge+8iOWOhuWPsi/mlLbol4/lm57mlL7vvInikaHmkJzntKLnvJPlrZjvvJvpg70gbWlzcyDkuqTnu5kgX2J1aWxkX3ZvZCDmlofku7blkI3lhZzlupUKICAgICAgICAgICAgICAgIHRpdGxlLCBwaWMsIGNvbnRlbnQgPSB0YWdnZWQgb3IgX0xJTktfVElUTEVTLmdldChyZWFsX2lkLCAiIiksICIiLCAiIgogICAgICAgICAgICBlbHNlOiAgIyBiYnMgLyB6aGluYW4gLyBzaHVhbmd4aW5n77ya6K+m5oOF6aG16YCa55So5q2j5YiZCiAgICAgICAgICAgICAgICBwYW5zLCByYXdfaHRtbCA9IHBhZ2VfZGV0YWlsX3BhbnMoc2l0ZSwgcmVhbF9pZCkKICAgICAgICAgICAgICAgIHRpdGxlLCBwaWMsIGNvbnRlbnQgPSAiIiwgIiIsICIiCiAgICAgICAgICAgICAgICBpZiBCZWF1dGlmdWxTb3VwIGlzIG5vdCBOb25lOgogICAgICAgICAgICAgICAgICAgIHNvdXAgPSBCZWF1dGlmdWxTb3VwKHJhd19odG1sLCAiaHRtbC5wYXJzZXIiKQogICAgICAgICAgICAgICAgICAgICMg5YWIIGgx77ya5Lmm5bqTL+iuuuWdm+mhteeahCBoNCDluLjmmK/kvqfovrnjgIznm7jlhbPigKbjgI3lsI/moIfpopjvvIzml6fniYjkvJjlhYggaDQg5Lya5oqK5Ymn5ZCN6K+75oiQ44CM55u45YWz55S16KeG5Ymn44CNCiAgICAgICAgICAgICAgICAgICAgaCA9IHNvdXAuc2VsZWN0X29uZSgiaDEiKSBvciBzb3VwLnNlbGVjdF9vbmUoImg0Iikgb3Igc291cC5zZWxlY3Rfb25lKCJ0aXRsZSIpCiAgICAgICAgICAgICAgICAgICAgdGl0bGUgPSBoLmdldF90ZXh0KHN0cmlwPVRydWUpIGlmIGggZWxzZSAiIgogICAgICAgICAgICAgICAgICAgIGlmICLmnYPpmZDkuI3otrMiIGluIHJhd19odG1sIG9yICLnq4vljbPnmbvlvZUiIGluIHJhd19odG1sOgogICAgICAgICAgICAgICAgICAgICAgICBjb250ZW50ID0gZiLor6Xnq5nngrnpnIDopoHnmbvlvZXotKblj7fvvIzor7flnKggZXh0IOS4remFjee9riB7c2lkfWNvb2tpZSIKICAgICAgICAgICAgaWYgbm90IHBhbnM6CiAgICAgICAgICAgICAgICByZXR1cm4geyJsaXN0IjogW3sidm9kX2lkIjogdm9kX2lkLCAidm9kX25hbWUiOiB0aXRsZSBvciBzaWQsCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAidm9kX3BsYXlfZnJvbSI6ICLmj5DnpLoiLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgInZvZF9wbGF5X3VybCI6ICLmnKrmib7liLDnvZHnm5jpk77mjqUkbm9uZSJ9XX0KICAgICAgICAgICAgcmV0dXJuIHsibGlzdCI6IFtzZWxmLl9idWlsZF92b2Qodm9kX2lkLCB0aXRsZSwgcGljLCBjb250ZW50LCBwYW5zKV19CiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgcmV0dXJuIHsibGlzdCI6IFtdfQoKICAgICMgLS0tLS0tLS0tLSDpgInpm4bmmL7npLrlkI3vvJrot5/pmo/liaflkI0gKyDpm4bmlbAgKyDmuIXmmbDluqYgKyDmlofku7blpKflsI8gLS0tLS0tLS0tLQogICAgQHN0YXRpY21ldGhvZAogICAgZGVmIF9mbXRfc2l6ZShzeik6CiAgICAgICAgdHJ5OgogICAgICAgICAgICBzeiA9IGludChzeiBvciAwKQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHN6ID0gMAogICAgICAgIGlmIHN6ID49IDEwNzM3NDE4MjQ6CiAgICAgICAgICAgIHJldHVybiBmIntzeiAvIDEwNzM3NDE4MjQ6LjFmfUciCiAgICAgICAgaWYgc3ogPiAwOgogICAgICAgICAgICByZXR1cm4gZiJ7c3ogLyAxMDQ4NTc2Oi4wZn1NIgogICAgICAgIHJldHVybiAiIgoKICAgIF9FUF9OVU1fUkVTID0gWwogICAgICAgIHJlLmNvbXBpbGUociJbU3NdXGR7MSwyfVtFZV0oXGR7MSwzfSkiKSwgICAgICAjIFMwMUUwNgogICAgICAgIHJlLmNvbXBpbGUociJcYltFZV1bUHBdPyhcZHsxLDN9KVxiIiksICAgICAgICAjIEUwNiAvIEVQMDYKICAgICAgICByZS5jb21waWxlKHIi56ysXHMqKFxkezEsM30pXHMqW+mbhuacn+ivneWbnl0iKSwgICAgICMg56ysNumbhgogICAgICAgIHJlLmNvbXBpbGUociJeKFxkezEsM30pWyAuX1wtXSIpLCAgICAgICAgICAgICAjIDAxIDRLIC8gMDYueHh4CiAgICAgICAgcmUuY29tcGlsZShyIlxbKFxkezEsM30pXF0iKSwgICAgICAgICAgICAgICAgICMgWzA2XQogICAgXQoKICAgIGRlZiBfZXBfc3VmZml4KHNlbGYsIGZuYW1lLCBzaXplPTAsIG5hbWU9IiIpOgogICAgICAgICIiIuWJp+mbhuaYvuekuuWQjeWQjue8gO+8mua4heaZsOW6piArIOS9k+enr++8iCIgMTA4MHAgwrcgMS4yRyLvvInvvJvlkI3lrZfph4zlt7LmnInmuIXmmbDluqblsLHkuI3ph43lpI3liqAiIiIKICAgICAgICBiYXNlID0gcmUuc3ViKHIiXC5bYS16QS1aMC05XXsyLDR9JCIsICIiLCBmbmFtZSBvciAiIikuc3RyaXAoKSBvciAiIgogICAgICAgIG1xID0gcmUuc2VhcmNoKHIiNDMyMHB8MjE2MHB8MTA4MHB8NzIwcHxbNDhdW0trXSIsIGJhc2UpCiAgICAgICAgcSA9ICIiCiAgICAgICAgaWYgbXE6CiAgICAgICAgICAgIHEgPSB7IjIxNjBQIjogIjRLIiwgIjQzMjBQIjogIjhLIn0uZ2V0KG1xLmdyb3VwKDApLnVwcGVyKCksIG1xLmdyb3VwKDApKQogICAgICAgIHBhcnRzID0gW10KICAgICAgICBpZiBxIGFuZCBxIG5vdCBpbiAobmFtZSBvciAiIik6CiAgICAgICAgICAgIHBhcnRzLmFwcGVuZChxKQogICAgICAgIHN6ID0gc2VsZi5fZm10X3NpemUoc2l6ZSkKICAgICAgICBpZiBzejoKICAgICAgICAgICAgcGFydHMuYXBwZW5kKHN6KQogICAgICAgIG1lID0gcmUuc2VhcmNoKHIiXC4oW2EtekEtWjAtOV17Miw0fSkkIiwgKGZuYW1lIG9yICIiKS5zdHJpcCgpKQogICAgICAgIGlmIG1lOgogICAgICAgICAgICBwYXJ0cy5hcHBlbmQobWUuZ3JvdXAoMSkudXBwZXIoKSkgICAgIyDmlofku7bmoLzlvI/kuIrlsY/vvIhNS1YvTVA04oCm77yJCiAgICAgICAgcmV0dXJuICLCtyIuam9pbihwYXJ0cykgICAgICAgICAgICAgICAgICAgIyDntKfotLTliIbpmpTvvJrnrKwxN+mbhjRLwrc5ODNNwrdNS1YKCiAgICBkZWYgX2VwX2Rpc3BsYXkoc2VsZiwgdGl0bGUsIGZuYW1lLCBpZHgsIHNpemU9MCwgbnVtPU5vbmUpOgogICAgICAgICIiIumVv+iLseaWh+WPkeW4g+WQjeS4jeebtOaOpeS4iuWxj++8muiDveivhuWIq+mbhuaVsOWwseaYvuekuiLliaflkI0g56ysTumbhiLvvJvkuK3mlofnn63lkI3kv53nlZnljrvmianlsZXlkI3vvJvmnKvlsL7pmYTlpKflsI8KICAgICAgICDimIUgbnVt77ya5pi+5byP6ZuG5Y+377yI5aS45YWL57q/6Lev5a+56b2QIFVDIOe6v+i3r+aXtuS8oOWFpe+8ie+8m+S4jee7meWwseS7juaWh+S7tuWQjeeMnOOAgeeMnOS4jeWHuuaMieW6j+WPtyIiIgogICAgICAgICMgSVNPIOS7jeeUqOKAnOesrE5O6ZuG77yL5aSn5bCPwrdJU0/igJ3vvIzkvYbpm4blj7fku6Xoh6rouqvmlofku7blkI3kuLrlh4bvvIzkuI3og73mjInliJfooajkvY3nva7ph43mjpLjgIIKICAgICAgICBpZiByZS5zZWFyY2gociJcLmlzbyQiLCAoZm5hbWUgb3IgIiIpLnN0cmlwKCksIHJlLkkpOgogICAgICAgICAgICBpc29fYmFzZSA9IHJlLnN1YihyIlwuW2EtekEtWjAtOV17Miw0fSQiLCAiIiwgZm5hbWUgb3IgIiIpLnN0cmlwKCkKICAgICAgICAgICAgaXNvX251bSA9IE5vbmUKICAgICAgICAgICAgaWYgcmUuZnVsbG1hdGNoKHIiXGR7MSwzfSIsIGlzb19iYXNlKToKICAgICAgICAgICAgICAgIGlzb19udW0gPSBpbnQoaXNvX2Jhc2UpCiAgICAgICAgICAgIGVsc2U6CiAgICAgICAgICAgICAgICBmb3IgcnggaW4gc2VsZi5fRVBfTlVNX1JFUzoKICAgICAgICAgICAgICAgICAgICBtYXRjaCA9IHJ4LnNlYXJjaChpc29fYmFzZSkKICAgICAgICAgICAgICAgICAgICBpZiBtYXRjaDoKICAgICAgICAgICAgICAgICAgICAgICAgaXNvX251bSA9IGludChtYXRjaC5ncm91cCgxKSkKICAgICAgICAgICAgICAgICAgICAgICAgYnJlYWsKICAgICAgICAgICAgaWYgaXNvX251bSBpcyBub3QgTm9uZToKICAgICAgICAgICAgICAgIG51bSA9IGlzb19udW0KICAgICAgICBiYXNlID0gcmUuc3ViKHIiXC5bYS16QS1aMC05XXsyLDR9JCIsICIiLCBmbmFtZSBvciAiIikuc3RyaXAoKSBvciAoZm5hbWUgb3IgIiIpCiAgICAgICAgaWYgKHRpdGxlIG9yICIiKS5zdGFydHN3aXRoKCJodHRwIik6CiAgICAgICAgICAgIHRpdGxlID0gIiIKICAgICAgICBpZiBudW0gaXMgTm9uZToKICAgICAgICAgICAgZm9yIHJ4IGluIHNlbGYuX0VQX05VTV9SRVM6CiAgICAgICAgICAgICAgICBtID0gcnguc2VhcmNoKGJhc2UpCiAgICAgICAgICAgICAgICBpZiBtOgogICAgICAgICAgICAgICAgICAgIG51bSA9IGludChtLmdyb3VwKDEpKQogICAgICAgICAgICAgICAgICAgIGJyZWFrCiAgICAgICAgaWYgbnVtIGlzIG5vdCBOb25lOgogICAgICAgICAgICBuYW1lID0gZiLnrKx7bnVtOjAyZH3pm4YiICAgICAgICAgICMg5Ymn6ZuG5Y+q5pi+56S66ZuG5pWw77yM5LiN5bim5Ymn5ZCNCiAgICAgICAgZWxpZiByZS5zZWFyY2gociJbXHU0ZTAwLVx1OWZmZl0iLCBiYXNlKSBhbmQgbGVuKGJhc2UpIDw9IDI0OgogICAgICAgICAgICBuYW1lID0gYmFzZQogICAgICAgIGVsaWYgdGl0bGU6CiAgICAgICAgICAgIG5hbWUgPSB0aXRsZSBpZiBpZHggPT0gMSBlbHNlIGYie3RpdGxlfSB7aWR4OjAyZH0iCiAgICAgICAgZWxzZToKICAgICAgICAgICAgbmFtZSA9IGJhc2VbOjIwXQogICAgICAgIG5hbWUgKz0gc2VsZi5fZXBfc3VmZml4KGZuYW1lLCBzaXplLCBuYW1lKQogICAgICAgIHJldHVybiBuYW1lLnJlcGxhY2UoIiQiLCAiICIpLnJlcGxhY2UoIiMiLCAiICIpLnN0cmlwKCkKCiAgICBkZWYgX2VwX251bShzZWxmLCBmbmFtZSwgaWR4KToKICAgICAgICAiIiLku47mlofku7blkI3orqTpm4bmlbDvvJvorqTkuI3lh7rmjInluo/lj7fvvIjnu5/kuIAi56ysTk7pm4Yi77yJIiIiCiAgICAgICAgYmFzZSA9IHJlLnN1YihyIlwuW2EtekEtWjAtOV17Miw0fSQiLCAiIiwgZm5hbWUgb3IgIiIpLnN0cmlwKCkgb3IgIiIKICAgICAgICBmb3IgcnggaW4gc2VsZi5fRVBfTlVNX1JFUzoKICAgICAgICAgICAgbSA9IHJ4LnNlYXJjaChiYXNlKQogICAgICAgICAgICBpZiBtOgogICAgICAgICAgICAgICAgcmV0dXJuIGludChtLmdyb3VwKDEpKQogICAgICAgIHJldHVybiBpZHgKCiAgICBkZWYgX2J1aWxkX3ZvZChzZWxmLCB2b2RfaWQsIHRpdGxlLCBwaWMsIGNvbnRlbnQsIHBhbnMpOgogICAgICAgIHVjX2xpbmVzLCBxdWFya19saW5lcyA9IFtdLCBbXQogICAgICAgIHVjX3JlZiA9IFtdICAgICAgICAgICMg5Li7IFVDIOe6v+i3r+eahOOAkOmbhuWPt+OAkeW6j+WIl++8iOWkuOWFi+e6v+i3r+aMieWug+Wvuem9kOaYvuekuu+8iQogICAgICAgIGZpcnN0X2ZuYW1lcyA9IFtdICAgICMg56ys5LiA5p2h5pyJ5pWI6ZO+5o6l55qE5YmN5Yeg5Liq5paH5Lu25ZCN77yadGl0bGUg5piv6ZO+5o6lL+epuuaXtueUqOadpeWFnOW6leWJp+WQjQogICAgICAgICMgVUMg5bGV5byA77yI5YWo6YOo6ZO+5o6l77yM5ZCO6Z2i5oyJ6ZuG5pWw5o6S5bqP77yM5Ymn5oOF5pu05YWo55qE5o6S5pyA5YmN77yJCiAgICAgICAgZm9yIGxpbmsgaW4gcGFucy5nZXQoIlVDIiwgW10pOgogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICBpdGVtcyA9IHNlbGYudWMubGlzdF92aWRlb3MobGluaywgbGltaXQ9NTAwKQogICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgaXRlbXMgPSBbXQogICAgICAgICAgICBpZiBpdGVtczoKICAgICAgICAgICAgICAgIGlmIG5vdCBmaXJzdF9mbmFtZXM6CiAgICAgICAgICAgICAgICAgICAgZmlyc3RfZm5hbWVzID0gW2l0WyJmaWxlX25hbWUiXSBmb3IgaXQgaW4gaXRlbXNbOjVdXQogICAgICAgICAgICAgICAgZXBzID0gW2Yie3NlbGYuX2VwX2Rpc3BsYXkodGl0bGUsIGl0WydmaWxlX25hbWUnXSwgaSArIDEsIGl0LmdldCgnc2l6ZScpKX0kIgogICAgICAgICAgICAgICAgICAgICAgIGYie2l0WydmaWxlX25hbWUnXX1fX3tpdFsnZmlkJ119K3tpdFsncHdkX2lkJ119K3tpdFsnc2hhcmVfZmlkX3Rva2VuJ119IgogICAgICAgICAgICAgICAgICAgICAgIGZvciBpLCBpdCBpbiBlbnVtZXJhdGUoaXRlbXMpXQogICAgICAgICAgICAgICAgdWNfbGluZXMuYXBwZW5kKChsZW4oZXBzKSwgIiMiLmpvaW4oZXBzKSkpCiAgICAgICAgICAgICAgICBudW1zID0gW3NlbGYuX2VwX251bShpdFsiZmlsZV9uYW1lIl0sIGkgKyAxKSBmb3IgaSwgaXQgaW4gZW51bWVyYXRlKGl0ZW1zKV0KICAgICAgICAgICAgICAgIGlmIGxlbihudW1zKSA+IGxlbih1Y19yZWYpOgogICAgICAgICAgICAgICAgICAgIHVjX3JlZiA9IG51bXMKICAgICAgICAjIOWkuOWFi+WxleW8gO+8iOWFjeeZu+ebtOmTvu+8jOS4jiBVQyDlkIzmnoTvvIkKICAgICAgICAjIOKYhSDmmL7npLrlkI3ot58gVUMg5Li757q/6Lev44CQ6YCQ6ZuG5a+56b2Q44CR77ya6ZuG5Y+355SoIFVDIOeahO+8iCLnrKwwMembhiLov5nnp43vvInvvIwKICAgICAgICAjICAg5riF5pmw5bqmL+S9k+enr+eUqOWkuOWFi+iHquW3seaWh+S7tueahO+8iOS4pOadoee6v+i3r+WcqCBBcHAg6YeM55yL6LW35p2l5LiA5qih5LiA5qC377yM5Y+q5beu5L2T56ev77yJCiAgICAgICAgZm9yIGxpbmsgaW4gcGFucy5nZXQoIuWkuOWFiyIsIFtdKToKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgaXRlbXMgPSBzZWxmLnF1YXJrLmxpc3RfdmlkZW9zKGxpbmssIGxpbWl0PTUwMCkKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIGl0ZW1zID0gW10KICAgICAgICAgICAgaWYgaXRlbXM6CiAgICAgICAgICAgICAgICBpZiBub3QgZmlyc3RfZm5hbWVzOgogICAgICAgICAgICAgICAgICAgIGZpcnN0X2ZuYW1lcyA9IFtpdFsiZmlsZV9uYW1lIl0gZm9yIGl0IGluIGl0ZW1zWzo1XV0KICAgICAgICAgICAgICAgIGVwcyA9IFtdCiAgICAgICAgICAgICAgICBmb3IgaSwgaXQgaW4gZW51bWVyYXRlKGl0ZW1zKToKICAgICAgICAgICAgICAgICAgICBudW0gPSB1Y19yZWZbaV0gaWYgaSA8IGxlbih1Y19yZWYpIGVsc2Ugc2VsZi5fZXBfbnVtKGl0WyJmaWxlX25hbWUiXSwgaSArIDEpCiAgICAgICAgICAgICAgICAgICAgbGIgPSBzZWxmLl9lcF9kaXNwbGF5KHRpdGxlLCBpdFsiZmlsZV9uYW1lIl0sIGkgKyAxLCBpdC5nZXQoInNpemUiKSwgbnVtPW51bSkKICAgICAgICAgICAgICAgICAgICBlcHMuYXBwZW5kKGYie2xifSRRfntpdFsnZmlsZV9uYW1lJ119X197aXRbJ2ZpZCddfSt7aXRbJ3B3ZF9pZCddfSIKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIGYiK3tpdFsnc2hhcmVfZmlkX3Rva2VuJ119IikKICAgICAgICAgICAgICAgIHF1YXJrX2xpbmVzLmFwcGVuZCgobGVuKGVwcyksICIjIi5qb2luKGVwcykpKQogICAgICAgICMgPT09PT0g5paw5aKe77ya5bCP6aOe5py6IC8g6JOd5aWP5LqRIC8g56e75Yqo5LqR55uYIOS4ieadoeWFjeeZu+e6v+i3ryA9PT09PQogICAgICAgICMg4piFIOS4ieS4quW8leaTjuOAkOW5tuihjOOAkeWxleW8gO+8muS4suihjOS8muiiq+enu+WKqOS6keebmOeahOWkmuWxguS4i+mSu+aLluWIsCAzMHPvvIzor6bmg4XpobXkvJrljaHmrbsKICAgICAgICBmal9saW5lcywgbHpfbGluZXMsIHlkX2xpbmVzID0gW10sIFtdLCBbXQoKICAgICAgICBkZWYgX3JldHJ5KGZuLCBuPTIpOgogICAgICAgICAgICAiIiLimIUg6L+Z5Yeg5a62IEFQSSDlr7njgJDlkIwgSVAg6auY6aKRL+W5tuWPkeOAkeaVj+aEn++8iOWunua1i+W5tuWPkSAzIOasoeS8muWksei0pSAxIOasoe+8ieKHkiDlpLHotKXph43or5UiIiIKICAgICAgICAgICAgZm9yIGkgaW4gcmFuZ2UobiArIDEpOgogICAgICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgICAgIHIgPSBmbigpCiAgICAgICAgICAgICAgICAgICAgaWYgcjoKICAgICAgICAgICAgICAgICAgICAgICAgcmV0dXJuIHIKICAgICAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICAgICAgcGFzcwogICAgICAgICAgICAgICAgaWYgaSA8IG46CiAgICAgICAgICAgICAgICAgICAgdGltZS5zbGVlcCgwLjgpCiAgICAgICAgICAgIHJldHVybiBbXQoKICAgICAgICBkZWYgX2V4cGFuZF9maihsaW5rKToKICAgICAgICAgICAgcmV0dXJuIF9yZXRyeShsYW1iZGE6IHNlbGYuZmoubGlzdF92aWRlb3MobGluaywgbGltaXQ9MjAwKSkKCiAgICAgICAgZGVmIF9leHBhbmRfbHoobGluayk6CiAgICAgICAgICAgIHJldHVybiBfcmV0cnkobGFtYmRhOiBzZWxmLmx6Lmxpc3RfdmlkZW9zKGxpbmssIGxpbWl0PTIwMCkpCgogICAgICAgIGRlZiBfZXhwYW5kX3lkKGxpbmspOgogICAgICAgICAgICByZXR1cm4gX3JldHJ5KGxhbWJkYTogc2VsZi55ZC5saXN0X3ZpZGVvcyhsaW5rLCBsaW1pdD0yMDAsIGRlcHRoPTQpKQoKICAgICAgICBqb2JzID0gW10KICAgICAgICBmb3IgbGluayBpbiBwYW5zLmdldCgi5bCP6aOe5py6IiwgW10pOgogICAgICAgICAgICBqb2JzLmFwcGVuZCgoIkZKIiwgbGluaykpCiAgICAgICAgZm9yIGxpbmsgaW4gcGFucy5nZXQoIuiTneWljyIsIFtdKToKICAgICAgICAgICAgam9icy5hcHBlbmQoKCJMWiIsIGxpbmspKQogICAgICAgIGZvciBsaW5rIGluIHBhbnMuZ2V0KCLnp7vliqjkupHnm5giLCBbXSk6CiAgICAgICAgICAgIGpvYnMuYXBwZW5kKCgiWUQiLCBsaW5rKSkKICAgICAgICBpZiBqb2JzOgogICAgICAgICAgICAjIOKYhSDkuLLooYzlsZXlvIDvvIjkuI3lubblj5HvvInvvJrov5nlh6DlrrYgQVBJIOWvueWQjCBJUCDlubblj5HmlY/mhJ/vvIwKICAgICAgICAgICAgIyAgIOW5tuWPkeaXtuS8muaVtOeJh+Wksei0pe+8m+mdoCLpmZDmt7HpmZDlub8i5oqK5oC76ICX5pe25Y6L5YiwIDVzIOWGhQogICAgICAgICAgICByZXN1bHRzID0gW10KICAgICAgICAgICAgZm9yIGtpbmQsIGxpbmsgaW4gam9iczoKICAgICAgICAgICAgICAgIGlmIGtpbmQgPT0gIkZKIjoKICAgICAgICAgICAgICAgICAgICByZXN1bHRzLmFwcGVuZChfZXhwYW5kX2ZqKGxpbmspKQogICAgICAgICAgICAgICAgZWxpZiBraW5kID09ICJMWiI6CiAgICAgICAgICAgICAgICAgICAgcmVzdWx0cy5hcHBlbmQoX2V4cGFuZF9seihsaW5rKSkKICAgICAgICAgICAgICAgIGVsc2U6CiAgICAgICAgICAgICAgICAgICAgcmVzdWx0cy5hcHBlbmQoX2V4cGFuZF95ZChsaW5rKSkKICAgICAgICAgICAgZm9yIChraW5kLCBfbGluayksIGl0ZW1zIGluIHppcChqb2JzLCByZXN1bHRzKToKICAgICAgICAgICAgICAgIGlmIG5vdCBpdGVtczoKICAgICAgICAgICAgICAgICAgICBjb250aW51ZQogICAgICAgICAgICAgICAgaWYgbm90IGZpcnN0X2ZuYW1lczoKICAgICAgICAgICAgICAgICAgICBmaXJzdF9mbmFtZXMgPSBbaXRbImZpbGVfbmFtZSJdIGZvciBpdCBpbiBpdGVtc1s6NV1dCiAgICAgICAgICAgICAgICBpZiBraW5kID09ICJGSiI6CiAgICAgICAgICAgICAgICAgICAgZXBzID0gW2Yie3NlbGYuX2VwX2Rpc3BsYXkodGl0bGUsIGl0WydmaWxlX25hbWUnXSwgaSArIDEsIGl0LmdldCgnc2l6ZScpKX0kIgogICAgICAgICAgICAgICAgICAgICAgICAgICBmIkZ+e2l0WydmaWxlX25hbWUnXX1fX3tpdFsnZmlkJ119K3tpdFsnbGlua19pZCddfSIKICAgICAgICAgICAgICAgICAgICAgICAgICAgZm9yIGksIGl0IGluIGVudW1lcmF0ZShpdGVtcyldCiAgICAgICAgICAgICAgICAgICAgZmpfbGluZXMuYXBwZW5kKChsZW4oZXBzKSwgIiMiLmpvaW4oZXBzKSkpCiAgICAgICAgICAgICAgICBlbGlmIGtpbmQgPT0gIkxaIjoKICAgICAgICAgICAgICAgICAgICBlcHMgPSBbZiJ7c2VsZi5fZXBfZGlzcGxheSh0aXRsZSwgaXRbJ2ZpbGVfbmFtZSddLCBpICsgMSwgaXQuZ2V0KCdzaXplJykpfSQiCiAgICAgICAgICAgICAgICAgICAgICAgICAgIGYiTH57aXRbJ2ZpbGVfbmFtZSddfV9fe2l0WydmaWQnXX0re2l0Wydob3N0J119IgogICAgICAgICAgICAgICAgICAgICAgICAgICBmb3IgaSwgaXQgaW4gZW51bWVyYXRlKGl0ZW1zKV0KICAgICAgICAgICAgICAgICAgICBsel9saW5lcy5hcHBlbmQoKGxlbihlcHMpLCAiIyIuam9pbihlcHMpKSkKICAgICAgICAgICAgICAgIGVsc2U6CiAgICAgICAgICAgICAgICAgICAgZXBzID0gW2Yie3NlbGYuX2VwX2Rpc3BsYXkodGl0bGUsIGl0WydmaWxlX25hbWUnXSwgaSArIDEsIGl0LmdldCgnc2l6ZScpKX0kIgogICAgICAgICAgICAgICAgICAgICAgICAgICBmIll+e2l0WydmaWxlX25hbWUnXX1fX3tpdFsnZmlkJ119K3tpdFsnbGlua19pZCddfSIKICAgICAgICAgICAgICAgICAgICAgICAgICAgZm9yIGksIGl0IGluIGVudW1lcmF0ZShpdGVtcyldCiAgICAgICAgICAgICAgICAgICAgeWRfbGluZXMuYXBwZW5kKChsZW4oZXBzKSwgIiMiLmpvaW4oZXBzKSkpCiAgICAgICAgcGxheV9mcm9tLCBwbGF5X3VybCA9IFtdLCBbXQogICAgICAgICMg6ZuG5pWw5aSa55qE57q/6Lev5o6S5YmN6Z2i77yI5Ymn5oOF5pu05YWo77yJ77yM57q/6Lev5ZCN5bim6ZuG5pWwCiAgICAgICAgZm9yIGksIChjbnQsIHVybHMpIGluIGVudW1lcmF0ZShzb3J0ZWQodWNfbGluZXMsIGtleT1sYW1iZGEgeDogLXhbMF0pKToKICAgICAgICAgICAgcGxheV9mcm9tLmFwcGVuZChmIlVD5peg6ZmQe2NudH3pm4Yje2kgKyAxfSIpCiAgICAgICAgICAgIHBsYXlfdXJsLmFwcGVuZCh1cmxzKQogICAgICAgIGZvciBpLCAoY250LCB1cmxzKSBpbiBlbnVtZXJhdGUoc29ydGVkKHF1YXJrX2xpbmVzLCBrZXk9bGFtYmRhIHg6IC14WzBdKSk6CiAgICAgICAgICAgIHBsYXlfZnJvbS5hcHBlbmQoZiLlpLjlhYvml6DpmZB7Y250fembhiN7aSArIDF9IikKICAgICAgICAgICAgcGxheV91cmwuYXBwZW5kKHVybHMpCiAgICAgICAgZm9yIGksIChjbnQsIHVybHMpIGluIGVudW1lcmF0ZShzb3J0ZWQoZmpfbGluZXMsIGtleT1sYW1iZGEgeDogLXhbMF0pKToKICAgICAgICAgICAgcGxheV9mcm9tLmFwcGVuZChmIuWwj+mjnuacuntjbnR96ZuGI3tpICsgMX0iKQogICAgICAgICAgICBwbGF5X3VybC5hcHBlbmQodXJscykKICAgICAgICBmb3IgaSwgKGNudCwgdXJscykgaW4gZW51bWVyYXRlKHNvcnRlZChsel9saW5lcywga2V5PWxhbWJkYSB4OiAteFswXSkpOgogICAgICAgICAgICBwbGF5X2Zyb20uYXBwZW5kKGYi6JOd5aWP5LqRe2NudH3pm4Yje2kgKyAxfSIpCiAgICAgICAgICAgIHBsYXlfdXJsLmFwcGVuZCh1cmxzKQogICAgICAgIGZvciBpLCAoY250LCB1cmxzKSBpbiBlbnVtZXJhdGUoc29ydGVkKHlkX2xpbmVzLCBrZXk9bGFtYmRhIHg6IC14WzBdKSk6CiAgICAgICAgICAgIHBsYXlfZnJvbS5hcHBlbmQoZiLnp7vliqjkupHnm5h7Y250fembhiN7aSArIDF9IikKICAgICAgICAgICAgcGxheV91cmwuYXBwZW5kKHVybHMpCiAgICAgICAgIyDnmb7luqYv6L+F6Zu3L+Wkqee/vC/pmL/ph4wv56e75YqoIOWdh+mcgOeZu+W9lei9rOWtmO+8jOS4jeaUr+aMgeWFjeeZu+ebtOmTvu+8jOebtOaOpeS4jeWHuue6v+i3rwogICAgICAgIGlmIG5vdCBwbGF5X2Zyb206CiAgICAgICAgICAgIHBsYXlfZnJvbSwgcGxheV91cmwgPSBbIuaPkOekuiJdLCBbIlVDL+WkuOWFi+WIhuS6q+W3suWkseaViO+8iOaIluS7heacieeZvuW6puetiemcgOeZu+W9lee9keebmO+8ie+8jOivt+i/lOWbnuaNouS4gOadoSRub25lIl0KICAgICAgICBpZiBub3QgdGl0bGUgb3IgdGl0bGUuc3RhcnRzd2l0aCgiaHR0cCIpOgogICAgICAgICAgICAjIOmTvuaOpeermee8k+WtmC90YWcg6YO9IG1pc3PvvIjogIHljoblj7LorrDlvZXvvInvvJrmlofku7blkI3lhZzlupXvvIzku7vkvZXmg4XlhrXkuI3mmL7npLrpk77mjqUKICAgICAgICAgICAgdGl0bGUgPSBfYmVzdF9zaG93X25hbWUoZmlyc3RfZm5hbWVzKSBvciB0aXRsZSBvciAi572R55uY6LWE5rqQIgogICAgICAgIHJldHVybiB7InZvZF9pZCI6IHZvZF9pZCwgInZvZF9uYW1lIjogdGl0bGUsICJ2b2RfcGljIjogcGljLCAidm9kX2NvbnRlbnQiOiBjb250ZW50LAogICAgICAgICAgICAgICAgInZvZF9wbGF5X2Zyb20iOiAiJCQkIi5qb2luKHBsYXlfZnJvbSksICJ2b2RfcGxheV91cmwiOiAiJCQkIi5qb2luKHBsYXlfdXJsKX0KCiAgICAjIC0tLS0tLS0tLS0g5pKt5pS+77ya5aS45YWL77yI55u06ZO+ICsg5Y2V6L+e5o6l6ZmQ6YCf5Yqg6YCf77yJIC0tLS0tLS0tLS0KICAgIGRlZiBfc2xvd19saW5rKHNlbGYsIHVybCwgaGVhZGVycywgcHJvYmU9OTgzMDQsIGJ1ZGdldD0wLjM1KToKICAgICAgICAiIiLmjqLov5nmnaHnm7Tpk77mmK/kuI3mmK/ooqvpmZDpgJ/vvJo5NktCIOeUqOaXtiA+IDAuMzVzIOWNs+inhuS4uuaFou+8iOa4uOWuouebtOmTvue6piAxc++8iQogICAgICAgIOKYhSDliKTlrprnu5PmnpznvJPlrZggMzAg5YiG6ZKf77ya5ZCm5YiZIENETiDnvJPlrZjlkb3kuK3kvJrorqnnrKzkuozmrKHmjqLmtYvlj5jlv6vjgIHor6/liKTmiJAi5LiN5oWiIu+8jAogICAgICAgICAg5LqO5piv5pKt5pS+5Zmo5Y+I5ou/5Yiw6KO455u06ZO+77yI6L+Y5pivIDAuMU1CL3PvvInvvIznrYnkuo7liqDpgJ/ml7bmnInml7bml6DjgIIiIiIKICAgICAgICBlbnQgPSBzZWxmLl9zbG93X2NhY2hlLmdldCh1cmwpCiAgICAgICAgaWYgZW50IGFuZCB0aW1lLnRpbWUoKSAtIGVudFsxXSA8IDE4MDA6CiAgICAgICAgICAgIHJldHVybiBlbnRbMF0KICAgICAgICBzbG93ID0gVHJ1ZSAgICMg6buY6K6k5oyJIuaFoiLlpITnkIbvvJrmjqLmtYvlpLHotKUv5byC5bi454q25oCB5pe26LWw5Luj55CG5pu056iz77yM6KO455u06ZO+IDAuMU1CL3Mg5b+F5Y2h5q27CiAgICAgICAgdHJ5OgogICAgICAgICAgICBoID0gZGljdChoZWFkZXJzKQogICAgICAgICAgICBoWyJSYW5nZSJdID0gImJ5dGVzPTAtJWQiICUgKHByb2JlIC0gMSkKICAgICAgICAgICAgdDAgPSB0aW1lLnRpbWUoKQogICAgICAgICAgICByID0gcmVxdWVzdHMuZ2V0KHVybCwgaGVhZGVycz1oLCBzdHJlYW09VHJ1ZSwgdGltZW91dD0oNiwgMTApKQogICAgICAgICAgICBpZiByLnN0YXR1c19jb2RlIG5vdCBpbiAoMjAwLCAyMDYpOgogICAgICAgICAgICAgICAgIyA0MDMvNDEyIOetiemUmeivr+mhteS8mueerOmXtCLkuIvovb0i5a6M77yb5LiN5Yik54q25oCB56CB5Lya6KKr6K+v5b2T5oiQ5b+r6ZO+77yM5oqK5Z2P6KO46ZO+57uZ5pKt5pS+5ZmoCiAgICAgICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICAgICAgci5jbG9zZSgpCiAgICAgICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgICAgIHBhc3MKICAgICAgICAgICAgZWxzZToKICAgICAgICAgICAgICAgIGdvdCA9IDAKICAgICAgICAgICAgICAgIGZvciBjIGluIHIuaXRlcl9jb250ZW50KDMyNzY4KToKICAgICAgICAgICAgICAgICAgICBpZiBub3QgYzoKICAgICAgICAgICAgICAgICAgICAgICAgY29udGludWUKICAgICAgICAgICAgICAgICAgICBnb3QgKz0gbGVuKGMpCiAgICAgICAgICAgICAgICAgICAgaWYgZ290ID49IHByb2JlOgogICAgICAgICAgICAgICAgICAgICAgICBicmVhawogICAgICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgICAgIHIuY2xvc2UoKQogICAgICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgICAgICBwYXNzCiAgICAgICAgICAgICAgICBzbG93ID0gZ290ID4gMCBhbmQgKHRpbWUudGltZSgpIC0gdDApID4gYnVkZ2V0CiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgcGFzcwogICAgICAgIHNlbGYuX3Nsb3dfY2FjaGVbdXJsXSA9IChzbG93LCB0aW1lLnRpbWUoKSkKICAgICAgICByZXR1cm4gc2xvdwoKICAgIGRlZiBfcHJveHlfYWxpdmUoc2VsZiwgc2lkLCB0aW1lb3V0PTUpOgogICAgICAgICIiIuacrOWcsOS7o+eQhuiHquajgO+8mui1sOS4gOmBjSAvcHJvYmUvPHNpZD7vvIzkuI3pgJrlsLHkuI3miorku6PnkIblnLDlnYDnu5nmkq3mlL7lmajjgIIKICAgICAgICDku6PnkIbmmK/mnKzmnLrml6DnirbmgIHmnI3liqHvvIzoh6rmo4DpgJrov4flkI4gNSDliIbpkp/lhoXnm7TmjqXkv6Hku7vigJTigJTlkKbliJnmr4/mjaLkuIDpm4bpg73nmb3nrYnkuIDmrKHlm57mupDmjqLmtYsiIiIKICAgICAgICBpZiB0aW1lLnRpbWUoKSAtIGdldGF0dHIoc2VsZiwgIl9wcm94eV9va19hdCIsIDApIDwgMzAwOgogICAgICAgICAgICByZXR1cm4gVHJ1ZQogICAgICAgIHRyeToKICAgICAgICAgICAgdXJsID0gIiVzL3Byb2JlLyVzIiAlIChzZWxmLnByb3h5LmJhc2VfdXJsKCksIHNpZCkKICAgICAgICAgICAgcyA9IHJlcXVlc3RzLlNlc3Npb24oKQogICAgICAgICAgICBzLnRydXN0X2VudiA9IEZhbHNlICAgICAgICAgICMg5Yir6LWw57O757uf5Luj55CGCiAgICAgICAgICAgIHIgPSBzLmdldCh1cmwsIHRpbWVvdXQ9dGltZW91dCwgc3RyZWFtPVRydWUpCiAgICAgICAgICAgIG9rID0gci5zdGF0dXNfY29kZSA9PSAyMDAKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgci5jbG9zZSgpCiAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICBwYXNzCiAgICAgICAgICAgIGlmIG9rOgogICAgICAgICAgICAgICAgc2VsZi5fcHJveHlfb2tfYXQgPSB0aW1lLnRpbWUoKQogICAgICAgICAgICByZXR1cm4gb2sKICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICByZXR1cm4gRmFsc2UKCiAgICBkZWYgX3F1YXJrX2ZyZXNoX2xpbmsoc2VsZiwgcHdkX2lkLCBmaWQsIGZpZF90b2tlbj1Ob25lKToKICAgICAgICAiIiLmi7/kuIDmnaHjgJDlvZPliY3ljL/lkI3kvJror53mnInmlYjjgJHnmoTlpLjlhYvnm7Tpk74gKyDlr7nlupTor7fmsYLlpLQgPT4gKHVybCwgaGVhZGVycywgc2l6ZSnjgIIKICAgICAgICDkuI3nu5kgZmlkX3Rva2Vu77yI5oiW5bey5aSx5pWI77yJ5pe26Ieq5Yqo6YeN5YiX5YiG5Lqr5o2i5pawIHRva2Vu4oCU4oCU5a6e5rWL5YiG5LqrIHRva2VuIOS4juWMv+WQjeS8muivnee7keWumu+8jAogICAgICAgIOS8muivnei9ruaNouWQjuaXpyB0b2tlbiDlv4UgNDAzKDQxMDIwKe+8jOmHjeWIl+aYr+WUr+S4gOWPr+mdoOeahOWIt+aWsOaWueW8jyIiIgogICAgICAgIGluZm8gPSBzZWxmLnF1YXJrLmRvd25sb2FkX2luZm8ocHdkX2lkLCBmaWQsIGZpZF90b2tlbikgaWYgZmlkX3Rva2VuIGVsc2Uge30KICAgICAgICBpZiBub3QgaW5mbzoKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgZm9yIGl0IGluIHNlbGYucXVhcmsubGlzdF92aWRlb3MoImh0dHBzOi8vcGFuLnF1YXJrLmNuL3MvJXMiICUgcHdkX2lkLCBsaW1pdD0zMDApOgogICAgICAgICAgICAgICAgICAgIGlmIGl0LmdldCgiZmlkIikgPT0gZmlkOgogICAgICAgICAgICAgICAgICAgICAgICBpbmZvID0gc2VsZi5xdWFyay5kb3dubG9hZF9pbmZvKHB3ZF9pZCwgZmlkLCBpdFsic2hhcmVfZmlkX3Rva2VuIl0pCiAgICAgICAgICAgICAgICAgICAgICAgIGJyZWFrCiAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICBwYXNzCiAgICAgICAgZGwgPSAoaW5mbyBvciB7fSkuZ2V0KCJ1cmwiKSBvciAiIgogICAgICAgIGlmIG5vdCBkbDoKICAgICAgICAgICAgcmV0dXJuICIiLCB7fSwgMAogICAgICAgIGggPSB7IlVzZXItQWdlbnQiOiBQQ19VQSwgIkFjY2VwdC1FbmNvZGluZyI6ICJpZGVudGl0eSIsCiAgICAgICAgICAgICAiUmVmZXJlciI6ICJodHRwczovL3Bhbi5xdWFyay5jbiJ9CiAgICAgICAgaWYgc2VsZi5xdWFyay5jb29raWU6CiAgICAgICAgICAgIGNrID0gc2VsZi5xdWFyay5jb29raWVfaGVhZGVyKCkKICAgICAgICAgICAgaWYgY2s6CiAgICAgICAgICAgICAgICBoWyJDb29raWUiXSA9IGNrCiAgICAgICAgcmV0dXJuIGRsLCBoLCBpbnQoKGluZm8gb3Ige30pLmdldCgic2l6ZSIpIG9yIDApCgogICAgZGVmIF9xdWFya19wbGF5KHNlbGYsIHB3ZF9pZCwgZmlkLCBmaWRfdG9rZW4pOgogICAgICAgICIiIuWkuOWFi+WFjeeZu+aSreaUvu+8muaLv+ebtOmTviDihpIg5Yik5piv5ZCm6KKr6ZmQ6YCfIOKGkiDmhaLliJnmlLnotbDmnKzlnLDlubblj5Hku6PnkIbvvIjlpJrov57mjqXlj6DliqDpmZDpgJ/vvIkKICAgICAgICDimIUg5aS45YWL5ri45a6i55u06ZO+5a6e5rWL5Y2V6L+e5o6l5oGS5a6aIDAuMTBNQi9z77yMMTIg6L+e5o6lIOKJiCAxLjJNQi9z77yI5a+56b2QIGphciDnmoQgdGhyZWFkL2NodW5rc2l6ZSDmlrnmoYjvvIkKICAgICAgICDimIUgc2hhcmVfZmlkX3Rva2VuIOS4juWMv+WQjeS8muivnee7keWumu+8muS8muivneaNouS6hi/ov4fmnJ/kuobkvJogNDAzKDQxMDIwKe+8jAogICAgICAgICAgIOi/memHjOiHquWKqOmHjeaWsOWIl+S4gOasoeWIhuS6q+aLv+aWsOeahCB0b2tlbiDlho3or5UKICAgICAgICDimIUg5Lu75L2V5byC5bi45oiW5Luj55CG6Ieq5qOA5LiN6L+H6YO95Zue6YCA6KO455u06ZO+77yM5L+d6K+B6Iez5bCR6IO95pKtIiIiCiAgICAgICAgZGwsIGhlYWRlcnMsIHNpemUgPSBzZWxmLl9xdWFya19mcmVzaF9saW5rKHB3ZF9pZCwgZmlkLCBmaWRfdG9rZW4pCiAgICAgICAgaWYgbm90IGRsOgogICAgICAgICAgICByZXR1cm4geyJwYXJzZSI6IDAsICJtc2ciOiAi5aS45YWL55u06ZO+6I635Y+W5aSx6LSl77yM6K+36YeN6K+V5oiW5o2i6ZuGIn0KICAgICAgICBkaXJlY3QgPSB7InBhcnNlIjogMCwgInVybCI6IGRsLCAiaGVhZGVyIjogaGVhZGVyc30KICAgICAgICBpZiBub3Qgc2VsZi5hY2NlbF9vbjoKICAgICAgICAgICAgcmV0dXJuIGRpcmVjdAogICAgICAgIHRyeToKICAgICAgICAgICAgIyDmuLjlrqLnm7Tpk77lrp7mtYvmgZLlrpogMC4xME1CL3PvvJrml6AgY29va2llIOaXtuS4jeW/heavj+mbhuWGjeaOou+8iOecgSB+MXPvvInvvIznm7TmjqXotbDlubblj5Hku6PnkIbvvJsKICAgICAgICAgICAgIyDphY3kuoYgcXVhcmtfY29va2ll77yI5Lya5ZGY77yJ6ZO+5o6l5b+r5oWi5LiN5LiA77yM5omN6ZyA6KaB5o6i5rWL5Yaz5a6a6LWw5LiN6LWw5Luj55CGCiAgICAgICAgICAgIGlmIHNlbGYucXVhcmsuY29va2llIGFuZCBub3Qgc2VsZi5fc2xvd19saW5rKGRsLCBoZWFkZXJzKToKICAgICAgICAgICAgICAgIHJldHVybiBkaXJlY3QgICAgICAgICAgICAgICMg5pys5p2l5bCx5b+r77yM5Yir5aSa57uV5LiA5bGCCiAgICAgICAgICAgICMg4piFIOWMv+WQjeS8muivnSBjb29raWUg5Lya6L+H5pyf77yIQ0ROIDQxMu+8ie+8mue7meS7o+eQhuaMguWIt+aWsOWbnuiwg++8jAogICAgICAgICAgICAjICAg5ouJ5Z2XIDQwMy80MTIg5pe26Ieq5Yqo6YeN5YiX5YiG5Lqr5o2i5paw55u06ZO+K+aWsCBjb29raWUg57ut5pKt77yI5ZCm5YiZ5pKt5pS+5Zmo5rC46L+cIDFLYi9zIOi9rOWciO+8iQogICAgICAgICAgICByZWZyZXNoID0gbGFtYmRhOiBzZWxmLl9xdWFya19mcmVzaF9saW5rKHB3ZF9pZCwgZmlkKVs6Ml0KICAgICAgICAgICAgc2lkID0gc2VsZi5wcm94eS5yZWdpc3RlcihkbCwgaGVhZGVycywgc2l6ZSwgcmVmcmVzaD1yZWZyZXNoKQogICAgICAgICAgICBpZiBub3Qgc2lkOgogICAgICAgICAgICAgICAgcmV0dXJuIGRpcmVjdAogICAgICAgICAgICBpZiBub3Qgc2VsZi5fcHJveHlfYWxpdmUoc2lkKToKICAgICAgICAgICAgICAgIHJldHVybiBkaXJlY3QKICAgICAgICAgICAgcmV0dXJuIHsicGFyc2UiOiAwLCAidXJsIjogIiVzL3MvJXMiICUgKHNlbGYucHJveHkuYmFzZV91cmwoKSwgc2lkKSwKICAgICAgICAgICAgICAgICAgICAiaGVhZGVyIjogeyJVc2VyLUFnZW50IjogUENfVUF9fQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHJldHVybiBkaXJlY3QKCiAgICBAc3RhdGljbWV0aG9kCiAgICBkZWYgX3dpdGhfaXNvX2Zvcm1hdChyZXN1bHQsIGZpbGVfbmFtZT0iIik6CiAgICAgICAgIiIi5LiOIEpBUiDnmoTlpLjlhYsvVUMg6KeE5YiZ5LiA6Ie077yaSVNPIOWOn+ebmOW/hemhu+aYvuW8j+WjsOaYjiB2aWRlby94LWlzb+OAggogICAgICAgIOaZrumAmuinhumikeS4jeWinuWKoCBmb3JtYXTvvIzpgb/lhY3mlLnlj5jnjrDmnIkgTUtWL01QNCDnmoTmkq3mlL7lmajpgInmi6nlkozop6PlsIHoo4XooYzkuLrjgIIiIiIKICAgICAgICBpZiByZXN1bHQgYW5kIHJlc3VsdC5nZXQoInVybCIpIGFuZCByZS5zZWFyY2gociJcLmlzbyg/OiR8Wz8jXSkiLCBzdHIoZmlsZV9uYW1lIG9yICIiKSwgcmUuSSk6CiAgICAgICAgICAgIHJlc3VsdFsiZm9ybWF0Il0gPSAidmlkZW8veC1pc28iCiAgICAgICAgcmV0dXJuIHJlc3VsdAoKICAgICMgLS0tLS0tLS0tLSDmkq3mlL7vvJpVQyDkuInnuqflm57pgIAgLS0tLS0tLS0tLQogICAgZGVmIHBsYXllckNvbnRlbnQoc2VsZiwgZmxhZywgcGxheV9pZCwgdmlwRmxhZ3MpOgogICAgICAgICMg5o6o6YCB55u06ZO+55qE5LiJ5p2h57q/6Lev77yI5a+56b2QIGphciBQdXNoIOerme+8iQogICAgICAgIGlmIGZsYWcgPT0gIuebtOi/niI6CiAgICAgICAgICAgIHJldHVybiBzZWxmLl93aXRoX2lzb19mb3JtYXQoeyJwYXJzZSI6IDAsICJ1cmwiOiBwbGF5X2lkfSwgcGxheV9pZCkKICAgICAgICBpZiBmbGFnID09ICLll4XmjqIiOgogICAgICAgICAgICByZXR1cm4geyJwYXJzZSI6IDEsICJ1cmwiOiBwbGF5X2lkfQogICAgICAgIGlmIGZsYWcgPT0gIuino+aekCI6CiAgICAgICAgICAgIHJldHVybiB7InBhcnNlIjogMiwgImp4IjogMSwgInVybCI6IHBsYXlfaWR9CiAgICAgICAgaWYgcGxheV9pZC5zdGFydHN3aXRoKCJodHRwIik6CiAgICAgICAgICAgICMg5o6o6YCB55qE6KO45YiG5Lqr6ZO+5o6l77yaVUMg6Ieq5bex5bGV5byA55u05o6l5pKt77yM5YW25L2Z5o+Q56S66ZyA55m75b2VCiAgICAgICAgICAgIGlmIHJlLnNlYXJjaChyImh0dHBzPzovL2RyaXZlXC51Y1wuY24vcy8iLCBwbGF5X2lkKToKICAgICAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgICAgICBpdGVtcyA9IHNlbGYudWMubGlzdF92aWRlb3MocGxheV9pZCkKICAgICAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICAgICAgaXRlbXMgPSBbXQogICAgICAgICAgICAgICAgaWYgaXRlbXM6CiAgICAgICAgICAgICAgICAgICAgaXQgPSBpdGVtc1swXQogICAgICAgICAgICAgICAgICAgIHJzdCA9IHNlbGYudWMucGxheV9hbm9ueW1vdXMoaXRbInB3ZF9pZCJdLCBpdFsiZmlkIl0sIGl0WyJzaGFyZV9maWRfdG9rZW4iXSkKICAgICAgICAgICAgICAgICAgICByZXR1cm4gc2VsZi5fd2l0aF9pc29fZm9ybWF0KHJzdCwgaXQuZ2V0KCJmaWxlX25hbWUiKSkKICAgICAgICAgICAgICAgIHJldHVybiB7InBhcnNlIjogMCwgIm1zZyI6ICJVQ+WIhuS6q+ino+aekOWksei0pe+8jOivt+mHjeivlSJ9CiAgICAgICAgICAgIGlmIHJlLnNlYXJjaChyImh0dHBzPzovL3BhblwucXVhcmtcLmNuL3MvIiwgcGxheV9pZCk6CiAgICAgICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICAgICAgaXRlbXMgPSBzZWxmLnF1YXJrLmxpc3RfdmlkZW9zKHBsYXlfaWQpCiAgICAgICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgICAgIGl0ZW1zID0gW10KICAgICAgICAgICAgICAgIGlmIGl0ZW1zOgogICAgICAgICAgICAgICAgICAgIGl0ID0gaXRlbXNbMF0KICAgICAgICAgICAgICAgICAgICByc3QgPSBzZWxmLl9xdWFya19wbGF5KGl0WyJwd2RfaWQiXSwgaXRbImZpZCJdLCBpdFsic2hhcmVfZmlkX3Rva2VuIl0pCiAgICAgICAgICAgICAgICAgICAgcmV0dXJuIHNlbGYuX3dpdGhfaXNvX2Zvcm1hdChyc3QsIGl0LmdldCgiZmlsZV9uYW1lIikpCiAgICAgICAgICAgICAgICByZXR1cm4geyJwYXJzZSI6IDAsICJtc2ciOiAi5aS45YWL5YiG5Lqr6Kej5p6Q5aSx6LSl77yM6K+36YeN6K+VIn0KICAgICAgICAgICAgaWYgRmVpamlwYW5Ecml2ZS5TSEFSRV9SRS5zZWFyY2gocGxheV9pZCk6CiAgICAgICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICAgICAgaXRlbXMgPSBzZWxmLmZqLmxpc3RfdmlkZW9zKHBsYXlfaWQsIGxpbWl0PTEpCiAgICAgICAgICAgICAgICAgICAgaWYgaXRlbXM6CiAgICAgICAgICAgICAgICAgICAgICAgIGl0ID0gaXRlbXNbMF0KICAgICAgICAgICAgICAgICAgICAgICAgcnN0ID0gc2VsZi5mai5wbGF5KGl0WyJmaWQiXSwgaXRbImxpbmtfaWQiXSkKICAgICAgICAgICAgICAgICAgICAgICAgcmV0dXJuIHNlbGYuX3dpdGhfaXNvX2Zvcm1hdChyc3QsIGl0LmdldCgiZmlsZV9uYW1lIikpCiAgICAgICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgICAgIHBhc3MKICAgICAgICAgICAgICAgIHJldHVybiB7InBhcnNlIjogMCwgIm1zZyI6ICLlsI/po57mnLrliIbkuqvop6PmnpDlpLHotKXvvIzor7fph43or5UifQogICAgICAgICAgICBpZiBMYW56b3VEcml2ZS5TSEFSRV9SRS5zZWFyY2gocGxheV9pZCk6CiAgICAgICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICAgICAgaXRlbXMgPSBzZWxmLmx6Lmxpc3RfdmlkZW9zKHBsYXlfaWQsIGxpbWl0PTEpCiAgICAgICAgICAgICAgICAgICAgaWYgaXRlbXM6CiAgICAgICAgICAgICAgICAgICAgICAgIGl0ID0gaXRlbXNbMF0KICAgICAgICAgICAgICAgICAgICAgICAgcnN0ID0gc2VsZi5sei5wbGF5KGl0WyJmaWQiXSwgaXRbImhvc3QiXSkKICAgICAgICAgICAgICAgICAgICAgICAgcmV0dXJuIHNlbGYuX3dpdGhfaXNvX2Zvcm1hdChyc3QsIGl0LmdldCgiZmlsZV9uYW1lIikpCiAgICAgICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgICAgIHBhc3MKICAgICAgICAgICAgICAgIHJldHVybiB7InBhcnNlIjogMCwgIm1zZyI6ICLok53lpY/kupHliIbkuqvop6PmnpDlpLHotKXvvIzor7fph43or5UifQogICAgICAgICAgICBpZiBZaWRvbmdEcml2ZS5TSEFSRV9SRS5zZWFyY2gocGxheV9pZCk6CiAgICAgICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICAgICAgaXRlbXMgPSBzZWxmLnlkLmxpc3RfdmlkZW9zKHBsYXlfaWQsIGxpbWl0PTEpCiAgICAgICAgICAgICAgICAgICAgaWYgaXRlbXM6CiAgICAgICAgICAgICAgICAgICAgICAgIGl0ID0gaXRlbXNbMF0KICAgICAgICAgICAgICAgICAgICAgICAgcnN0ID0gc2VsZi55ZC5wbGF5KGl0WyJmaWQiXSwgaXRbImxpbmtfaWQiXSkKICAgICAgICAgICAgICAgICAgICAgICAgcmV0dXJuIHNlbGYuX3dpdGhfaXNvX2Zvcm1hdChyc3QsIGl0LmdldCgiZmlsZV9uYW1lIikpCiAgICAgICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgICAgIHBhc3MKICAgICAgICAgICAgICAgIHJldHVybiB7InBhcnNlIjogMCwgIm1zZyI6ICLnp7vliqjkupHnm5jliIbkuqvop6PmnpDlpLHotKXvvIzor7fph43or5UifQogICAgICAgICAgICByZXR1cm4geyJwYXJzZSI6IDAsICJtc2ciOiAi6K+l572R55uY6ZyA55m75b2V77yM5pqC5LiN5pSv5oyB5YWN55m75pKt5pS+In0KICAgICAgICBpZiBwbGF5X2lkLmVuZHN3aXRoKCIuaHRtIikgb3IgIuWIhuS6qyQiIGluIGZsYWcgKyBwbGF5X2lkIG9yIHBsYXlfaWQgPT0gIm5vbmUiOgogICAgICAgICAgICByZXR1cm4geyJwYXJzZSI6IDAsICJtc2ciOiAi6K+l5YiG5Lqr6Kej5p6Q5aSx6LSl5oiW5Li66ZyA55m75b2V572R55uY77yM6K+36YeN6K+V5oiW5o2i57q/6LevIn0KICAgICAgICBpZiBwbGF5X2lkLnN0YXJ0c3dpdGgoIlF+Iik6CiAgICAgICAgICAgICMg5aS45YWL5YWN55m777yaUX5uYW1lX19maWQrcHdkX2lkK2ZpZF90b2tlbu+8iOS4jiBVQyDlkIzmnoTvvIzku4XliY3nvIDljLrliIbvvIkKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgcmVzdCA9IHBsYXlfaWRbMjpdCiAgICAgICAgICAgICAgICBoZWFkLCBwd2RfaWQsIGZpZF90b2tlbiA9IHJlc3QucnNwbGl0KCIrIiwgMikKICAgICAgICAgICAgICAgIGZpbGVfbmFtZSA9IGhlYWQuc3BsaXQoIl9fIiwgMSlbMF0gaWYgIl9fIiBpbiBoZWFkIGVsc2UgIiIKICAgICAgICAgICAgICAgIGZpZCA9IGhlYWQuc3BsaXQoIl9fIiwgMSlbLTFdIGlmICJfXyIgaW4gaGVhZCBlbHNlIGhlYWQKICAgICAgICAgICAgICAgIHJzdCA9IHNlbGYuX3F1YXJrX3BsYXkocHdkX2lkLCBmaWQsIGZpZF90b2tlbikKICAgICAgICAgICAgICAgIGlmIHJzdC5nZXQoInVybCIpOgogICAgICAgICAgICAgICAgICAgIHJldHVybiBzZWxmLl93aXRoX2lzb19mb3JtYXQocnN0LCBmaWxlX25hbWUpCiAgICAgICAgICAgICAgICByZXR1cm4geyJwYXJzZSI6IDAsICJtc2ciOiAi5aS45YWL5peg6ZmQ57q/6Lev6I635Y+W5aSx6LSl77yM6K+36YeN6K+V5oiW5o2i6ZuGIn0KICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbiBhcyBlOgogICAgICAgICAgICAgICAgcmV0dXJuIHsicGFyc2UiOiAwLCAibXNnIjogZiLlpLjlhYvop6PmnpDlpLHotKU6IHtlfSJ9CiAgICAgICAgaWYgcGxheV9pZC5zdGFydHN3aXRoKCJGfiIpOgogICAgICAgICAgICAjIOWwj+mjnuacuuWFjeeZu++8mkZ+bmFtZV9fZmlsZUlkK3NoYXJlSWQKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgaGVhZCwgbGlua19pZCA9IHBsYXlfaWRbMjpdLnJzcGxpdCgiKyIsIDEpCiAgICAgICAgICAgICAgICBmaWxlX25hbWUgPSBoZWFkLnNwbGl0KCJfXyIsIDEpWzBdIGlmICJfXyIgaW4gaGVhZCBlbHNlICIiCiAgICAgICAgICAgICAgICBmaWQgPSBoZWFkLnNwbGl0KCJfXyIsIDEpWy0xXSBpZiAiX18iIGluIGhlYWQgZWxzZSBoZWFkCiAgICAgICAgICAgICAgICByc3QgPSBzZWxmLmZqLnBsYXkoZmlkLCBsaW5rX2lkKQogICAgICAgICAgICAgICAgaWYgcnN0LmdldCgidXJsIik6CiAgICAgICAgICAgICAgICAgICAgcmV0dXJuIHNlbGYuX3dpdGhfaXNvX2Zvcm1hdChyc3QsIGZpbGVfbmFtZSkKICAgICAgICAgICAgICAgIHJldHVybiB7InBhcnNlIjogMCwgIm1zZyI6ICLlsI/po57mnLrnur/ot6/ojrflj5blpLHotKXvvIzor7fph43or5XmiJbmjaLpm4YifQogICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uIGFzIGU6CiAgICAgICAgICAgICAgICByZXR1cm4geyJwYXJzZSI6IDAsICJtc2ciOiBmIuWwj+mjnuacuuino+aekOWksei0pToge2V9In0KICAgICAgICBpZiBwbGF5X2lkLnN0YXJ0c3dpdGgoIkx+Iik6CiAgICAgICAgICAgICMg6JOd5aWP5LqR5YWN55m777yaTH5uYW1lX19maWxlSWQraG9zdAogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICBoZWFkLCBob3N0ID0gcGxheV9pZFsyOl0ucnNwbGl0KCIrIiwgMSkKICAgICAgICAgICAgICAgIGZpbGVfbmFtZSA9IGhlYWQuc3BsaXQoIl9fIiwgMSlbMF0gaWYgIl9fIiBpbiBoZWFkIGVsc2UgIiIKICAgICAgICAgICAgICAgIGZpZCA9IGhlYWQuc3BsaXQoIl9fIiwgMSlbLTFdIGlmICJfXyIgaW4gaGVhZCBlbHNlIGhlYWQKICAgICAgICAgICAgICAgIHJzdCA9IHNlbGYubHoucGxheShmaWQsIGhvc3QpCiAgICAgICAgICAgICAgICBpZiByc3QuZ2V0KCJ1cmwiKToKICAgICAgICAgICAgICAgICAgICByZXR1cm4gc2VsZi5fd2l0aF9pc29fZm9ybWF0KHJzdCwgZmlsZV9uYW1lKQogICAgICAgICAgICAgICAgcmV0dXJuIHsicGFyc2UiOiAwLCAibXNnIjogIuiTneWlj+S6kee6v+i3r+iOt+WPluWksei0pe+8jOivt+mHjeivleaIluaNoumbhiJ9CiAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb24gYXMgZToKICAgICAgICAgICAgICAgIHJldHVybiB7InBhcnNlIjogMCwgIm1zZyI6IGYi6JOd5aWP5LqR6Kej5p6Q5aSx6LSlOiB7ZX0ifQogICAgICAgIGlmIHBsYXlfaWQuc3RhcnRzd2l0aCgiWX4iKToKICAgICAgICAgICAgIyDnp7vliqjkupHnm5jlhY3nmbvvvJpZfm5hbWVfX2NvbnRlbnRJZCtsaW5rSWTvvIjnm7Tpk77mmK8gSExTIG0zdTjvvIkKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgaGVhZCwgbGlua19pZCA9IHBsYXlfaWRbMjpdLnJzcGxpdCgiKyIsIDEpCiAgICAgICAgICAgICAgICBmaWxlX25hbWUgPSBoZWFkLnNwbGl0KCJfXyIsIDEpWzBdIGlmICJfXyIgaW4gaGVhZCBlbHNlICIiCiAgICAgICAgICAgICAgICBmaWQgPSBoZWFkLnNwbGl0KCJfXyIsIDEpWy0xXSBpZiAiX18iIGluIGhlYWQgZWxzZSBoZWFkCiAgICAgICAgICAgICAgICByc3QgPSBzZWxmLnlkLnBsYXkoZmlkLCBsaW5rX2lkKQogICAgICAgICAgICAgICAgaWYgcnN0LmdldCgidXJsIik6CiAgICAgICAgICAgICAgICAgICAgcmV0dXJuIHNlbGYuX3dpdGhfaXNvX2Zvcm1hdChyc3QsIGZpbGVfbmFtZSkKICAgICAgICAgICAgICAgIHJldHVybiB7InBhcnNlIjogMCwgIm1zZyI6ICLnp7vliqjkupHnm5jnur/ot6/ojrflj5blpLHotKXvvIzor7fph43or5XmiJbmjaLpm4YifQogICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uIGFzIGU6CiAgICAgICAgICAgICAgICByZXR1cm4geyJwYXJzZSI6IDAsICJtc2ciOiBmIuenu+WKqOS6keebmOino+aekOWksei0pToge2V9In0KICAgICAgICBwYXJ0cyA9IHBsYXlfaWQucnNwbGl0KCIrIiwgNCkKICAgICAgICB0cnk6CiAgICAgICAgICAgIGlmIGxlbihwYXJ0cykgPj0gMzogICMgVUPvvJpuYW1lX19maWQrcHdkX2lkK2ZpZF90b2tlbiDigJTigJQg5peg6ZmQ5YWN55m76KO455u06ZO+77yI5ZCMIGphciDnmoQgcSgpIOaXoOmZkOWIhuaUr++8iQogICAgICAgICAgICAgICAgaGVhZCwgcHdkX2lkLCBmaWRfdG9rZW4gPSBwYXJ0c1swXSwgcGFydHNbMV0sIHBhcnRzWzJdCiAgICAgICAgICAgICAgICBmaWxlX25hbWUgPSBoZWFkLnNwbGl0KCJfXyIsIDEpWzBdIGlmICJfXyIgaW4gaGVhZCBlbHNlICIiCiAgICAgICAgICAgICAgICBmaWQgPSBoZWFkLnNwbGl0KCJfXyIsIDEpWy0xXSBpZiAiX18iIGluIGhlYWQgZWxzZSBoZWFkCiAgICAgICAgICAgICAgICByc3QgPSBzZWxmLnVjLnBsYXlfYW5vbnltb3VzKHB3ZF9pZCwgZmlkLCBmaWRfdG9rZW4pCiAgICAgICAgICAgICAgICBpZiByc3QuZ2V0KCJ1cmwiKToKICAgICAgICAgICAgICAgICAgICByZXR1cm4gc2VsZi5fd2l0aF9pc29fZm9ybWF0KHJzdCwgZmlsZV9uYW1lKQogICAgICAgICAgICAgICAgcmV0dXJuIHsicGFyc2UiOiAwLCAibXNnIjogIlVD5peg6ZmQ57q/6Lev6I635Y+W5aSx6LSl77yM6K+36YeN6K+V5oiW5o2i6ZuGIn0KICAgICAgICBleGNlcHQgRXhjZXB0aW9uIGFzIGU6CiAgICAgICAgICAgIHJldHVybiB7InBhcnNlIjogMCwgIm1zZyI6IGYi6Kej5p6Q5aSx6LSlOiB7ZX0ifQogICAgICAgIHJldHVybiB7InBhcnNlIjogMCwgIm1zZyI6ICLml6Dms5Xor4bliKvnmoTmkq3mlL7lnLDlnYAifQoKCgojID09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PQojIOW9seaOoiA0SyDnm7Tpk77lsYLvvIjlj6DliqDlnKjnvZHnm5jogZrlkIjkuYvkuIrvvIkKIyAgIOaVsOaNrua6kO+8mmZrY21zLmx5eXl0di5jbiDnmoQgNEsg54mH5rqQ77yIeW00a2p4IOetieS4u+acuuS4iueahCBtcDQg5q+N54mH77yJCiMgICDmjaLpk77vvJpodHRwOi8vPOino+aekOWPoz4vYXBpL2luZGV4P2FwcGlkPTEwMDAxJnZpZGVvVXJsPS4uLiZwYXJzZXNJZD1OCiMgICAgICAgICDov5Tlm54geyJ1cmwiOiJodHRwczovL2JhaWR1LmNvbi88MTbkvY1rZXk+PGJhc2U2NOWvhuaWhz4ife+8jAojICAgICAgICAg5YmNIDE2IOS9jeW9kyBrZXk9aXbvvIxBRVMtMTI4LUNCQy9QS0NTNyDop6Plh7rkupHnm5jnm7Tpk77vvIhjbWVjbG91ZCAvIOWkqee/vCAvIOenu+WKqO+8ieOAggojICAg6IGM6LSj5YiG5bel77ya5b2x5o6i6LSf6LSj44CM5Y2V54mHIDRLIOeUteW9seOAje+8jOe9keebmOiBmuWQiOi0n+i0o+OAjDRLIOWJp+mbhuetiei1hOa6kOOAjeKAlOKAlOW9seaOoueahAojICAgICAgICAgICAg5YiG6ZuG5Ymn56ysIDIg6ZuG6LW35piv56uZ5pa55Yqg5a+G5Z2P6ZO+77yM5Y+q5pyJ56ysIDEg6ZuG6IO95pKt77yM5omA5Lul6L+Z57G757q/6Lev5pW05p2h5YmU6Zmk44CCCiMgPT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09PT09CmltcG9ydCBiYXNlNjQgYXMgX2I2NAoKSzRfQ01TX0hPU1RTID0gKCdodHRwOi8vZmtjbXMubHl5eXR2LmNuJywgJ2h0dHA6Ly9jbXMubHl5eXR2LmNuJykKSzRfUEFSU0VfSE9TVFMgPSAoJzRremoubHl5eXR2LmNuJywgJ3lqeS5seXl5dHYuY24nLCAnZnlzLmx5eXl0di5jbicpCks0X0NPTUJPUyA9ICgoMCwgMTApLCAoMSwgMTIpLCAoMCwgOSksICgxLCA5KSwgKDIsIDE2KSwgKDAsIDgpKQpLNF9IT1NUX1JFID0gcmUuY29tcGlsZSgKICAgIHInKD86XnxcLikoPzp5bTRranh8aGQ0a2p4fHNkNGtqeHxtbTRranh8bXY0a2p4fHZrNGtqeClcLmx5eXl0KD86dnx3KVwuY24kJywgcmUuSSkKSzRfQ0xPVURfUkUgPSByZS5jb21waWxlKAogICAgcicoPzpjbWVjbG91ZFwuY258cGFuXC53b1wuY258dGVsZWNvbWpzXC5jb218MTg5XC5jbnx5dW50b25nXC5wYW58d29cLmNuKSQnLCByZS5JKQojIOWJp+mbhuWIhuexu+eOsOWcqOiDveeUqOS6hu+8muW9seaOouiHquW3seeahOWIhumbhuWJp+esrCAyIOmbhui1t+aYr+WKoOWvhuWdj+mTvu+8jOS9huivpuaDhemhteS8mueUqOWQjOWQjee9keebmAojIOi1hOa6kOiHquWKqOihpeS9je+8jOaJgOS7peWJp+mbhuWIhuexu+eFp+W4uOaUvuWHuu+8m+WPquaMoeaOiee6r+mfs+mikS/pnZ7lvbHop4bnsbvnm67jgIIKSzRfRFJPUF9XT1JEUyA9ICgn5peg5o2f6Z+z5LmQJywgJ+mfs+S5kCcsICfkuJPovpEnLCAnTVYnKQpLNF9BUElfSEVBREVSUyA9IHsnVXNlci1BZ2VudCc6ICdva2h0dHAvNC4xMi4wJywgJ0FjY2VwdC1FbmNvZGluZyc6ICdpZGVudGl0eSd9Cks0X1BMQVlfSEVBREVSUyA9IHsnVXNlci1BZ2VudCc6IE1PQklMRV9VQSwgJ0FjY2VwdCc6ICcqLyonfQpLNF9QUkVGSVggPSAnazQ6JwoKCmRlZiBfazRfdW5wYWQoYmxvYik6CiAgICBpZiBub3QgYmxvYjoKICAgICAgICByZXR1cm4gYicnCiAgICBwYWQgPSBibG9iWy0xXQogICAgcmV0dXJuIGJsb2JbOi1wYWRdIGlmIDAgPCBwYWQgPD0gMTYgZWxzZSBibG9iCgoKZGVmIF9rNF9iNjQodGV4dCk6CiAgICB0ZXh0ID0gcmUuc3ViKHInXHMrJywgJycsIHN0cih0ZXh0IG9yICcnKSkKICAgIHRleHQgKz0gJz0nICogKC1sZW4odGV4dCkgJSA0KQogICAgcmV0dXJuIF9iNjQuYjY0ZGVjb2RlKHRleHQpCgoKY2xhc3MgU3BpZGVyKFBhblNwaWRlcik6CiAgICAiIiI0S+S4k+WMuu+8muW9seaOoiA0SyDljZXniYfnm7Tpk74gKyDnvZHnm5jogZrlkIjvvIjliafpm4Yv6LWE5rqQ5pCc57Si77yMVUPCt+WkuOWFi+etieWFjeeZu+ebtOWHuu+8iSIiIgoKICAgIGRlZiBpbml0KHNlbGYsIGV4dGVuZD0iIik6CiAgICAgICAgdHJ5OgogICAgICAgICAgICBzdXBlcigpLmluaXQoZXh0ZW5kKQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHBhc3MKICAgICAgICBzZWxmLl9rNF9zZXNzID0gbWFrZV9zZXNzaW9uKCkKICAgICAgICBzZWxmLl9rNF9jbHNfY2FjaGUgPSAoMCwgW10pCiAgICAgICAgc2VsZi5fazRfZGV0YWlsX2NhY2hlID0ge30KICAgICAgICBzZWxmLl9rNF9wbGF5X2NhY2hlID0ge30KCiAgICBkZWYgZ2V0TmFtZShzZWxmKToKICAgICAgICByZXR1cm4gIjRL5LiT5Yy6IgoKICAgICMgLS0tLS0tLS0tLS0tLS0tLSDlvbHmjqIgQ01TIC0tLS0tLS0tLS0tLS0tLS0KICAgIGRlZiBfazRfYXBpKHNlbGYsIHBhdGgsIHBhcmFtcyk6CiAgICAgICAgcSA9IHVybGVuY29kZShwYXJhbXMgb3Ige30pCiAgICAgICAgZm9yIGhvc3QgaW4gSzRfQ01TX0hPU1RTOgogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICByID0gc2VsZi5fazRfc2Vzcy5nZXQoIiVzL2FwaS5waHAvYXBwLyVzPyVzIiAlIChob3N0LCBwYXRoLCBxKSwKICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBoZWFkZXJzPUs0X0FQSV9IRUFERVJTLCB0aW1lb3V0PTEyKQogICAgICAgICAgICAgICAgaWYgci5zdGF0dXNfY29kZSAhPSAyMDA6CiAgICAgICAgICAgICAgICAgICAgY29udGludWUKICAgICAgICAgICAgICAgIGRhdGEgPSByLmpzb24oKQogICAgICAgICAgICAgICAgaWYgbm90IGlzaW5zdGFuY2UoZGF0YSwgZGljdCk6CiAgICAgICAgICAgICAgICAgICAgY29udGludWUKICAgICAgICAgICAgICAgIGNvZGUgPSBkYXRhLmdldCgiY29kZSIpCiAgICAgICAgICAgICAgICBpZiBjb2RlIGlzIG5vdCBOb25lIGFuZCBzdHIoY29kZSkgbm90IGluICgiMSIsICIyMDAiKToKICAgICAgICAgICAgICAgICAgICBjb250aW51ZQogICAgICAgICAgICAgICAgcmV0dXJuIGRhdGEKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgcmV0dXJuIHt9CgogICAgZGVmIF9rNF9jbGFzc2VzKHNlbGYpOgogICAgICAgIHRzLCBjYWNoZWQgPSBzZWxmLl9rNF9jbHNfY2FjaGUKICAgICAgICBpZiBjYWNoZWQgYW5kIHRpbWUudGltZSgpIC0gdHMgPCAyMTYwMDoKICAgICAgICAgICAgcmV0dXJuIGNhY2hlZAogICAgICAgIGRhdGEgPSBzZWxmLl9rNF9hcGkoIm5hdiIsIHsidG9rZW4iOiAiIn0pCiAgICAgICAgb3V0LCBzZWVuID0gW10sIHNldCgpCiAgICAgICAgZm9yIGl0IGluIGRhdGEuZ2V0KCJsaXN0Iikgb3IgW106CiAgICAgICAgICAgIGlmIG5vdCBpc2luc3RhbmNlKGl0LCBkaWN0KToKICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgICAgIHRpZCA9IHN0cihpdC5nZXQoInR5cGVfaWQiLCAiIikpLnN0cmlwKCkKICAgICAgICAgICAgbmFtZSA9IHN0cihpdC5nZXQoInR5cGVfbmFtZSIsICIiKSkuc3RyaXAoKQogICAgICAgICAgICBpZiBub3QgdGlkIG9yIG5vdCBuYW1lIG9yIHRpZCBpbiBzZWVuOgogICAgICAgICAgICAgICAgY29udGludWUKICAgICAgICAgICAgaWYgbGVuKG5hbWUpIDw9IDIgYW5kIHJlLm1hdGNoKHIiXltcdTI0NjAtXHUyNDczXHNdKyQiLCBuYW1lKToKICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgICAgIGlmIGFueSh3IGluIG5hbWUgZm9yIHcgaW4gSzRfRFJPUF9XT1JEUyk6CiAgICAgICAgICAgICAgICBjb250aW51ZQogICAgICAgICAgICBzZWVuLmFkZCh0aWQpCiAgICAgICAgICAgIG91dC5hcHBlbmQoKHRpZCwgbmFtZSkpCiAgICAgICAgb3V0ID0gb3V0WzozMF0gb3IgWygiMSIsICLmnIDmlrDnlLXlvbEiKV0KICAgICAgICBzZWxmLl9rNF9jbHNfY2FjaGUgPSAodGltZS50aW1lKCksIG91dCkKICAgICAgICByZXR1cm4gb3V0CgogICAgQHN0YXRpY21ldGhvZAogICAgZGVmIF9rNF92b2QoaXQpOgogICAgICAgIHJldHVybiB7InZvZF9pZCI6IEs0X1BSRUZJWCArIHN0cihpdC5nZXQoInZvZF9pZCIsICIiKSksCiAgICAgICAgICAgICAgICAidm9kX25hbWUiOiBpdC5nZXQoInZvZF9uYW1lIiwgIiIpLAogICAgICAgICAgICAgICAgInZvZF9waWMiOiBpdC5nZXQoInZvZF9waWMiLCAiIiksCiAgICAgICAgICAgICAgICAidm9kX3JlbWFya3MiOiBpdC5nZXQoInZvZF9yZW1hcmtzIiwgIiIpfQoKICAgICMgLS0tLS0tLS0tLS0tLS0tLSDpppbpobUgLyDliIbnsbsgLyDmkJzntKIgLS0tLS0tLS0tLS0tLS0tLQogICAgZGVmIGhvbWVDb250ZW50KHNlbGYsIGZpbHRlcik6CiAgICAgICAgIiIi6aaW6aG15YiG57G75Y+q55So5b2x5o6i55qE77ya572R55uY56uZ54K55LiN6L+b5YiG57G777yM5YWo6YOo5Zyo6K+m5oOF6aG157q/6Lev6YeM6Ieq5Yqo6KGl5L2N44CCIiIiCiAgICAgICAgcmV0dXJuIHsiY2xhc3MiOiBbeyJ0eXBlX2lkIjogIms0XyIgKyB0LCAidHlwZV9uYW1lIjogbn0KICAgICAgICAgICAgICAgICAgICAgICAgICBmb3IgdCwgbiBpbiBzZWxmLl9rNF9jbGFzc2VzKCldLAogICAgICAgICAgICAgICAgImZpbHRlcnMiOiB7fX0KCiAgICBkZWYgaG9tZVZpZGVvQ29udGVudChzZWxmKToKICAgICAgICBvdXQgPSBbXQogICAgICAgIHRyeToKICAgICAgICAgICAgZGF0YSA9IHNlbGYuX2s0X2FwaSgidmlkZW8iLCB7InRpZCI6ICIxIiwgInBnIjogIjEiLCAibGltaXQiOiAiMzAifSkKICAgICAgICAgICAgb3V0ID0gW3NlbGYuX2s0X3ZvZCh4KSBmb3IgeCBpbiAoZGF0YS5nZXQoImxpc3QiKSBvciBbXSkgaWYgaXNpbnN0YW5jZSh4LCBkaWN0KV0KICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICBwYXNzCiAgICAgICAgcmV0dXJuIHsibGlzdCI6IG91dH0KCiAgICBkZWYgY2F0ZWdvcnlDb250ZW50KHNlbGYsIHRpZCwgcGcsIGZpbHRlciwgZXh0ZW5kKToKICAgICAgICB0ID0gc3RyKHRpZCBvciAiIikKICAgICAgICBpZiBub3QgdC5zdGFydHN3aXRoKCJrNF8iKToKICAgICAgICAgICAgdCA9ICJrNF8iICsgKHQgb3IgIjEiKQogICAgICAgIHRyeToKICAgICAgICAgICAgcGFnZSA9IG1heCgxLCBpbnQocGcgb3IgMSkpCiAgICAgICAgZXhjZXB0IChUeXBlRXJyb3IsIFZhbHVlRXJyb3IpOgogICAgICAgICAgICBwYWdlID0gMQogICAgICAgIGRhdGEgPSBzZWxmLl9rNF9hcGkoInZpZGVvIiwgeyJ0aWQiOiB0WzM6XSBvciAiMSIsICJwZyI6IHN0cihwYWdlKSwgImxpbWl0IjogIjE4In0pCiAgICAgICAgbHN0ID0gW3NlbGYuX2s0X3ZvZCh4KSBmb3IgeCBpbiAoZGF0YS5nZXQoImxpc3QiKSBvciBbXSkgaWYgaXNpbnN0YW5jZSh4LCBkaWN0KV0KICAgICAgICByZXR1cm4geyJsaXN0IjogbHN0LCAicGFnZSI6IHBhZ2UsCiAgICAgICAgICAgICAgICAicGFnZWNvdW50IjogaW50KGRhdGEuZ2V0KCJwYWdlY291bnQiKSBvciA5OTk5KSwKICAgICAgICAgICAgICAgICJsaW1pdCI6IGludChkYXRhLmdldCgibGltaXQiKSBvciAxOCksCiAgICAgICAgICAgICAgICAidG90YWwiOiBpbnQoZGF0YS5nZXQoInRvdGFsIikgb3IgMCl9CgogICAgZGVmIHNlYXJjaENvbnRlbnQoc2VsZiwga2V5LCBxdWljaywgcGc9IjEiKToKICAgICAgICBvdXQgPSBbXQogICAgICAgIHRyeTogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIyDlvbHmjqLvvJrlkb3kuK3lv6vvvIzmjpLliY3pnaIKICAgICAgICAgICAgZGF0YSA9IHNlbGYuX2s0X2FwaSgic2VhcmNoIiwgeyJ0ZXh0Ijogc3RyKGtleSBvciAiIiksICJwZyI6IHN0cihwZyBvciAxKX0pCiAgICAgICAgICAgIG91dCArPSBbc2VsZi5fazRfdm9kKHgpIGZvciB4IGluIChkYXRhLmdldCgibGlzdCIpIG9yIFtdKSBpZiBpc2luc3RhbmNlKHgsIGRpY3QpXQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHBhc3MKICAgICAgICB0cnk6ICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICMg572R55uY77ya5aSa56uZ6IGa5ZCI77yM5oWi5L2G6LWE5rqQ5YWoCiAgICAgICAgICAgIHIgPSBzdXBlcigpLnNlYXJjaENvbnRlbnQoa2V5LCBxdWljaywgcGcpIG9yIHt9CiAgICAgICAgICAgIG91dCArPSBbeCBmb3IgeCBpbiAoci5nZXQoImxpc3QiKSBvciBbXSkgaWYgaXNpbnN0YW5jZSh4LCBkaWN0KV0KICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICBwYXNzCiAgICAgICAgcmV0dXJuIHsibGlzdCI6IG91dCwgInBhZ2UiOiBpbnQocGcgb3IgMSkgaWYgc3RyKHBnIG9yICIxIikuaXNkaWdpdCgpIGVsc2UgMSwKICAgICAgICAgICAgICAgICJwYWdlY291bnQiOiA5OTk5LCAibGltaXQiOiBtYXgoMSwgbGVuKG91dCkpLCAidG90YWwiOiBsZW4ob3V0KX0KCiAgICAjID09PT09PT09PT09PT09PT09IOivpuaDhe+8muW9seaOoiA0SyArIOe9keebmOWQjOWQjSDihpIg5ZCI5bm25rWL6YCf77yM5b+r55qE5o6S5YmN6Z2iID09PT09PT09PT09PT09PT09CiAgICBkZWYgZGV0YWlsQ29udGVudChzZWxmLCBhcnJheSk6CiAgICAgICAgdmlkID0gYXJyYXlbMF0gaWYgaXNpbnN0YW5jZShhcnJheSwgKGxpc3QsIHR1cGxlKSkgYW5kIGFycmF5IGVsc2UgYXJyYXkKICAgICAgICB2aWQgPSBzdHIodmlkIG9yICIiKQogICAgICAgIGlmIHZpZC5zdGFydHN3aXRoKEs0X1BSRUZJWCk6CiAgICAgICAgICAgIHJldHVybiBzZWxmLl9rNF9kZXRhaWwodmlkW2xlbihLNF9QUkVGSVgpOl0pCiAgICAgICAgIyDku47mkJzntKLnu5Pmnpzngrnov5vmnaXnmoTmmK/nvZHnm5jmnaHnm67vvJrlhYjorqnnvZHnm5jlh7ror6bmg4XvvIzlho3miorlvbHmjqLlkIzlkI0gNEsg5o+S6L+b5Y676KGl5L2NCiAgICAgICAgdHJ5OgogICAgICAgICAgICBiYXNlID0gc3VwZXIoKS5kZXRhaWxDb250ZW50KGFycmF5KSBvciB7fQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIGJhc2UgPSB7fQogICAgICAgIGxzdCA9IGJhc2UuZ2V0KCJsaXN0Iikgb3IgW10KICAgICAgICBpZiBub3QgbHN0OgogICAgICAgICAgICByZXR1cm4gYmFzZQogICAgICAgIHZvZCA9IGxzdFswXQogICAgICAgIG5hbWUgPSBzdHIodm9kLmdldCgidm9kX25hbWUiKSBvciAiIikKICAgICAgICBleHRyYSA9IHNlbGYuX2s0X2dyb3Vwc19ieV9uYW1lKG5hbWUpCiAgICAgICAgaWYgbm90IGV4dHJhOgogICAgICAgICAgICByZXR1cm4gYmFzZQogICAgICAgIGdyb3VwcyA9IFtdCiAgICAgICAgZnJvbXMgPSBzdHIodm9kLmdldCgidm9kX3BsYXlfZnJvbSIpIG9yICIiKS5zcGxpdCgiJCQkIikKICAgICAgICB1cmxzID0gc3RyKHZvZC5nZXQoInZvZF9wbGF5X3VybCIpIG9yICIiKS5zcGxpdCgiJCQkIikKICAgICAgICBmb3IgaSwgZyBpbiBlbnVtZXJhdGUodXJscyk6CiAgICAgICAgICAgIGVwcyA9IFtlIGZvciBlIGluIHN0cihnKS5zcGxpdCgiIyIpIGlmICIkIiBpbiBlXQogICAgICAgICAgICBpZiBlcHM6CiAgICAgICAgICAgICAgICBncm91cHMuYXBwZW5kKCgoZnJvbXNbaV0gaWYgaSA8IGxlbihmcm9tcykgZWxzZSAi572R55uYIikuc3RyaXAoKSwgZXBzKSkKICAgICAgICByYW5rZWQgPSBzZWxmLl9yYW5rX2dyb3Vwcyhncm91cHMgKyBleHRyYSkKICAgICAgICBpZiByYW5rZWQ6CiAgICAgICAgICAgIHZvZFsidm9kX3BsYXlfZnJvbSJdID0gIiQkJCIuam9pbih4WzFdIGZvciB4IGluIHJhbmtlZCkKICAgICAgICAgICAgdm9kWyJ2b2RfcGxheV91cmwiXSA9ICIkJCQiLmpvaW4oIiMiLmpvaW4oeFsyXSkgZm9yIHggaW4gcmFua2VkKQogICAgICAgICAgICBiYXNlWyJsaXN0Il1bMF0gPSB2b2QKICAgICAgICByZXR1cm4gYmFzZQoKICAgIGRlZiBfazRfZGV0YWlsKHNlbGYsIHZpZCk6CiAgICAgICAgY2sgPSAidm9kfCIgKyBzdHIodmlkKQogICAgICAgIGhpdCA9IHNlbGYuX2s0X2RldGFpbF9jYWNoZS5nZXQoY2spCiAgICAgICAgaWYgaGl0IGFuZCB0aW1lLnRpbWUoKSAtIGhpdFswXSA8IChoaXRbMl0gaWYgbGVuKGhpdCkgPiAyIGVsc2UgMzAwKToKICAgICAgICAgICAgcmV0dXJuIHsibGlzdCI6IFtkaWN0KGhpdFsxXSldfQogICAgICAgIHZvZCwgZ3JvdXBzID0gc2VsZi5fazRfbWV0YSh2aWQpCiAgICAgICAgaWYgdm9kIGlzIE5vbmU6CiAgICAgICAgICAgIHJldHVybiB7Imxpc3QiOiBbXX0KICAgICAgICBuYW1lID0gc3RyKHZvZC5nZXQoInZvZF9uYW1lIikgb3IgIiIpCiAgICAgICAgIyDlvbHmjqLlt7LmnIkgNEsg5pe2572R55uY5Y+q5YGa5b+r6YCf6KGl5L2N77yIMnMg6aKE566X77yJ77yb5b2x5o6i5rKh57q/6Lev5pe25omN5aSa562J5LiA5Lya5YS/CiAgICAgICAgYnVkZ2V0ID0gMy4wIGlmIGdyb3VwcyBlbHNlIDQuNQogICAgICAgIHBhbl9ncm91cHMgPSBbXQogICAgICAgIHBvb2wgPSBUaHJlYWRQb29sRXhlY3V0b3IobWF4X3dvcmtlcnM9MikKICAgICAgICB0cnk6CiAgICAgICAgICAgIGZfcGFuID0gcG9vbC5zdWJtaXQoc2VsZi5fcGFuX2dyb3Vwc19ieV9uYW1lLCBuYW1lLCAyLCBidWRnZXQpCiAgICAgICAgICAgIGZfd2FybSA9IHBvb2wuc3VibWl0KHNlbGYuX3dhcm1fazQsIGdyb3VwcykgICAjIOW9seaOoue6v+i3r+aPkOWJjeaNoumTvu+8jOeDrei6q+e8k+WtmAogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICBwYW5fZ3JvdXBzID0gZl9wYW4ucmVzdWx0KHRpbWVvdXQ9YnVkZ2V0ICsgNCkgb3IgW10KICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIHBhbl9ncm91cHMgPSBbXQogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICBmX3dhcm0ucmVzdWx0KHRpbWVvdXQ9MSkKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIHBhc3MKICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICBwYW5fZ3JvdXBzID0gW10KICAgICAgICBmaW5hbGx5OgogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICBwb29sLnNodXRkb3duKHdhaXQ9RmFsc2UpCiAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICBwYXNzCiAgICAgICAgbWVyZ2VkID0gbGlzdChncm91cHMpICsgbGlzdChwYW5fZ3JvdXBzKQogICAgICAgIHJhbmtlZCA9IHNlbGYuX3JhbmtfZ3JvdXBzKG1lcmdlZCkKICAgICAgICBpZiByYW5rZWQ6CiAgICAgICAgICAgIHZvZFsidm9kX3BsYXlfZnJvbSJdID0gIiQkJCIuam9pbih4WzFdIGZvciB4IGluIHJhbmtlZCkKICAgICAgICAgICAgdm9kWyJ2b2RfcGxheV91cmwiXSA9ICIkJCQiLmpvaW4oIiMiLmpvaW4oeFsyXSkgZm9yIHggaW4gcmFua2VkKQogICAgICAgIGVsc2U6CiAgICAgICAgICAgIHZvZFsidm9kX3BsYXlfZnJvbSJdID0gIiIKICAgICAgICAgICAgdm9kWyJ2b2RfcGxheV91cmwiXSA9ICIiCiAgICAgICAgICAgIHZvZFsidm9kX2NvbnRlbnQiXSA9ICLimqAg5pys54mH5pqC5pe25rKh5pyJ5Y+v5pKt57q/6Lev77ya5b2x5o6i5rKh57uZ5a6M5pW0IDRLIOeJh+a6kO+8jOe9keebmOS5n+ayoeaQnOWIsOWQjOWQjei1hOa6kOOAgiIKICAgICAgICBzZWxmLl9rNF9kZXRhaWxfY2FjaGVbY2tdID0gKHRpbWUudGltZSgpLCBkaWN0KHZvZCksIDYwMCBpZiByYW5rZWQgZWxzZSAxMjApCiAgICAgICAgcmV0dXJuIHsibGlzdCI6IFt2b2RdfQoKICAgIGRlZiBfd2FybV9rNChzZWxmLCBncm91cHMpOgogICAgICAgICIiIuW9seaOoue6v+i3r+aPkOWJjei/h+S4gOasoeino+aekOWPo++8jOaKiuS6keebmOebtOmTvuWGmei/m+e8k+WtmO+8jOWQjumdoua1i+mAn+WwseS4jeeUqOWGjeetieaNoumTviIiIgogICAgICAgIGlmIG5vdCBncm91cHM6CiAgICAgICAgICAgIHJldHVybgoKICAgICAgICBkZWYgb25lKGcpOgogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICBwaWQgPSBnWzFdWzBdLnNwbGl0KCIkIiwgMSlbMV0gaWYgZ1sxXSBlbHNlICIiCiAgICAgICAgICAgICAgICBpZiBwaWQ6CiAgICAgICAgICAgICAgICAgICAgc2VsZi5wbGF5ZXJDb250ZW50KCIiLCBwaWQsIFtdKQogICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgcGFzcwoKICAgICAgICB0cnk6CiAgICAgICAgICAgIHdpdGggVGhyZWFkUG9vbEV4ZWN1dG9yKG1heF93b3JrZXJzPW1pbigzLCBsZW4oZ3JvdXBzKSkpIGFzIGV4OgogICAgICAgICAgICAgICAgbGlzdChleC5tYXAob25lLCBncm91cHMpKQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHBhc3MKCiAgICBkZWYgX2s0X21ldGEoc2VsZiwgdmlkKToKICAgICAgICAiIiLlvbHmjqLljZXniYfnmoTlhYPkv6Hmga8gKyDlj6/mjaLpk77nmoQgNEsg57q/6Lev57uE77yI5YiG6ZuG5Ymn5q6L57y657q/6Lev55u05o6l5YmU6Zmk77yJIiIiCiAgICAgICAgZGF0YSA9IHNlbGYuX2s0X2FwaSgidmlkZW9fZGV0YWlsIiwgeyJpZCI6IHN0cih2aWQpfSkKICAgICAgICBpdGVtID0gZGF0YS5nZXQoImRhdGEiKQogICAgICAgIGlmIG5vdCBpc2luc3RhbmNlKGl0ZW0sIGRpY3QpOgogICAgICAgICAgICByZXR1cm4gTm9uZSwgW10KICAgICAgICB2b2QgPSB7azogdiBmb3IgaywgdiBpbiBpdGVtLml0ZW1zKCkgaWYgayAhPSAidm9kX3VybF93aXRoX3BsYXllciJ9CiAgICAgICAgc291cmNlcyA9IFtdCiAgICAgICAgcGxheWVycyA9IGl0ZW0uZ2V0KCJ2b2RfdXJsX3dpdGhfcGxheWVyIikKICAgICAgICBpZiBpc2luc3RhbmNlKHBsYXllcnMsIGxpc3QpIGFuZCBwbGF5ZXJzOgogICAgICAgICAgICBmb3IgcCBpbiBwbGF5ZXJzOgogICAgICAgICAgICAgICAgaWYgaXNpbnN0YW5jZShwLCBkaWN0KSBhbmQgcC5nZXQoInVybCIpOgogICAgICAgICAgICAgICAgICAgIHNvdXJjZXMuYXBwZW5kKChzdHIocC5nZXQoIm5hbWUiKSBvciBwLmdldCgiY29kZSIpIG9yICIiKS5zdHJpcCgpLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICBzdHIocC5nZXQoInVybCIpKSkpCiAgICAgICAgaWYgbm90IHNvdXJjZXM6CiAgICAgICAgICAgIGZyb21zID0gc3RyKHZvZC5nZXQoInZvZF9wbGF5X2Zyb20iKSBvciAiIikuc3BsaXQoIiQkJCIpCiAgICAgICAgICAgIGdzID0gc3RyKHZvZC5nZXQoInZvZF9wbGF5X3VybCIpIG9yICIiKS5zcGxpdCgiJCQkIikKICAgICAgICAgICAgZm9yIGksIGcgaW4gZW51bWVyYXRlKGdzKToKICAgICAgICAgICAgICAgIHNvdXJjZXMuYXBwZW5kKChmcm9tc1tpXSBpZiBpIDwgbGVuKGZyb21zKSBlbHNlICLnur/ot68lZCIgJSAoaSArIDEpLCBnKSkKICAgICAgICBncm91cHMgPSBbXQogICAgICAgIGZvciBuYW1lLCBncm91cCBpbiBzb3VyY2VzOgogICAgICAgICAgICBwYWlycyA9IFtwIGZvciBwIGluIHN0cihncm91cCkuc3BsaXQoIiMiKSBpZiAiJCIgaW4gcF0KICAgICAgICAgICAgZXBzID0gW10KICAgICAgICAgICAgZm9yIHBhaXIgaW4gcGFpcnM6CiAgICAgICAgICAgICAgICBlcF9uYW1lLCBlcF91cmwgPSBwYWlyLnNwbGl0KCIkIiwgMSkKICAgICAgICAgICAgICAgIGVwX3VybCA9IGVwX3VybC5zdHJpcCgpCiAgICAgICAgICAgICAgICBpZiBlcF91cmwgYW5kIHNlbGYuX2s0X2lzXzRrKGVwX3VybCk6CiAgICAgICAgICAgICAgICAgICAgZXBzLmFwcGVuZCgiJXMkJXMlcyIgJSAoZXBfbmFtZS5zdHJpcCgpLCBLNF9QUkVGSVgsIGVwX3VybCkpCiAgICAgICAgICAgIGlmIG5vdCBlcHM6CiAgICAgICAgICAgICAgICBjb250aW51ZQogICAgICAgICAgICBpZiBsZW4ocGFpcnMpID4gMSBhbmQgbGVuKGVwcykgPT0gMToKICAgICAgICAgICAgICAgIGNvbnRpbnVlICAgICAgICAgICMg5YiG6ZuG5Ymn5Y+q5pyJ6aaW6ZuG6IO95o2i6ZO+77yM5pW05p2h5LiN6KaBCiAgICAgICAgICAgIG5tID0gcmUuc3ViKHIiWyQjXSIsICIgIiwgbmFtZSkuc3RyaXAoKSBvciAi6auY56CB5LqRIgogICAgICAgICAgICBpZiAiNEsiIG5vdCBpbiBubS51cHBlcigpOgogICAgICAgICAgICAgICAgbm0gPSAiNEvCtyIgKyBubQogICAgICAgICAgICBncm91cHMuYXBwZW5kKChubSwgZXBzKSkKICAgICAgICAgICAgaWYgbGVuKGdyb3VwcykgPj0gMjoKICAgICAgICAgICAgICAgIGJyZWFrCiAgICAgICAgcmV0dXJuIHZvZCwgZ3JvdXBzCgogICAgZGVmIF9rNF9ncm91cHNfYnlfbmFtZShzZWxmLCBuYW1lKToKICAgICAgICAiIiLnvZHnm5jniYflkI0g4oaSIOW9seaOouWQjOWQjeeJh+eahCA0SyDnur/ot6/vvIjnu5nnvZHnm5jor6bmg4XooaUgNEsg55So77yJIiIiCiAgICAgICAgaWYgbm90IG5hbWUgb3IgbGVuKG5hbWUpIDwgMjoKICAgICAgICAgICAgcmV0dXJuIFtdCiAgICAgICAgdHJ5OgogICAgICAgICAgICBkYXRhID0gc2VsZi5fazRfYXBpKCJzZWFyY2giLCB7InRleHQiOiBuYW1lLCAicGciOiAiMSJ9KQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHJldHVybiBbXQogICAgICAgIGZvciBpdCBpbiBkYXRhLmdldCgibGlzdCIpIG9yIFtdOgogICAgICAgICAgICBpZiBub3QgaXNpbnN0YW5jZShpdCwgZGljdCk6CiAgICAgICAgICAgICAgICBjb250aW51ZQogICAgICAgICAgICBpZiBub3Qgc2VsZi5fbmFtZV9saWtlKG5hbWUsIHN0cihpdC5nZXQoInZvZF9uYW1lIikgb3IgIiIpKToKICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgICAgIF8sIGdyb3VwcyA9IHNlbGYuX2s0X21ldGEoc3RyKGl0LmdldCgidm9kX2lkIikpKQogICAgICAgICAgICBpZiBncm91cHM6CiAgICAgICAgICAgICAgICByZXR1cm4gZ3JvdXBzWzoyXQogICAgICAgIHJldHVybiBbXQoKICAgIGRlZiBfcGFuX2dyb3Vwc19ieV9uYW1lKHNlbGYsIG5hbWUsIGxpbWl0PTIsIGJ1ZGdldD00LjApOgogICAgICAgICIiIuW9seaOoueJh+WQjSDihpIg572R55uY5ZCM5ZCN6LWE5rqQ55qE57q/6Lev77yINEsg5Ymn6ZuG5Li76KaB6Z2g6L+Z5p2h6KGl5L2N77yJIiIiCiAgICAgICAgaWYgbm90IG5hbWUgb3IgbGVuKG5hbWUpIDwgMjoKICAgICAgICAgICAgcmV0dXJuIFtdCiAgICAgICAga2V5ID0gInBhbnwiICsgbmFtZQogICAgICAgIGhpdCA9IHNlbGYuX2s0X2RldGFpbF9jYWNoZS5nZXQoa2V5KQogICAgICAgIGlmIGhpdCBhbmQgdGltZS50aW1lKCkgLSBoaXRbMF0gPCAoaGl0WzJdIGlmIGxlbihoaXQpID4gMiBlbHNlIDkwMCk6CiAgICAgICAgICAgIHJldHVybiBoaXRbMV0KICAgICAgICAjIOi9u+mHj+W5tuWPkeaQnOe0ou+8muS4jemqjOaSre+8jOWFiOWIsOWFiOeUqO+8jOWHkeWkn+WAmemAieeri+WIu+aUtuW3pe+8iOS4jeW/heetiea7oemihOeul++8iQogICAgICAgIHZpZHMgPSBbXQogICAgICAgIHRyeToKICAgICAgICAgICAgZGVmIF9vbmUoc2l0ZSk6CiAgICAgICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICAgICAgdnMgPSBQYW5TcGlkZXIuX3NpdGVfc2VhcmNoKHNlbGYsIHNpdGUsIG5hbWUsICIxIikgb3IgW10KICAgICAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICAgICAgcmV0dXJuIFtdCiAgICAgICAgICAgICAgICByZXR1cm4gWyhzaXRlWyJpZCJdLCB2KSBmb3IgdiBpbiB2cyBpZiBpc2luc3RhbmNlKHYsIGRpY3QpXQoKICAgICAgICAgICAgZXggPSBUaHJlYWRQb29sRXhlY3V0b3IobWF4X3dvcmtlcnM9bGVuKHNlbGYuc2l0ZXMpIG9yIDEpCiAgICAgICAgICAgIGZ1dHMgPSBbZXguc3VibWl0KF9vbmUsIHNpdGUpIGZvciBzaXRlIGluIGxpc3Qoc2VsZi5zaXRlcy52YWx1ZXMoKSldCiAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgIGZvciBmIGluIGFzX2NvbXBsZXRlZChmdXRzLCB0aW1lb3V0PWJ1ZGdldCk6CiAgICAgICAgICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgICAgICAgICBmb3Igc2lkLCB2IGluIGYucmVzdWx0KCkgb3IgW106CiAgICAgICAgICAgICAgICAgICAgICAgICAgICB2aWQgPSAiJXNAJXMiICUgKHNpZCwgdi5nZXQoInZvZF9pZCIpKQogICAgICAgICAgICAgICAgICAgICAgICAgICAgaWYgdmlkIG5vdCBpbiB2aWRzIGFuZCBzZWxmLl9uYW1lX2xpa2UoCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIG5hbWUsIHN0cih2LmdldCgidm9kX25hbWUiKSBvciAiIikpOgogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIHZpZHMuYXBwZW5kKHZpZCkKICAgICAgICAgICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgICAgICAgICBwYXNzCiAgICAgICAgICAgICAgICAgICAgaWYgbGVuKHZpZHMpID49IG1heCgyLCBsaW1pdCAqIDIpOgogICAgICAgICAgICAgICAgICAgICAgICBicmVhawogICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgcGFzcwogICAgICAgICAgICBleC5zaHV0ZG93bih3YWl0PUZhbHNlKQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHJldHVybiBbXQogICAgICAgICMg5LyY5YWI55So44CM5o6l5Y+j5Z6L44CN5pCc57Si56uZ77yI6K+m5oOF5Y+q5piv5q2j5YiZ5o+Q6ZO+5o6l77yM5b+r5LiU56iz77yJ77yMbWFjY21zIOermeimgeaKk+mhtemdou+8jOaUvuesrOS6jOair+mYnwogICAgICAgIGZhc3RfZmlyc3QgPSAoIui2o+ebmCIsICLnm5jmkJwiLCAi55uY5pCcMiIsICLnm5jmkJwzIiwgIuWkp+ebmOaQnCIsICLlsI/kupHmkJwiLCAi55qu5pCcIiwKICAgICAgICAgICAgICAgICAgICAgICLljbPliLsiLCAi6KeF55uYIiwgIueIseebvCIsICLmrKfmrYwiLCAi5aSa5aSaIikKICAgICAgICB2aWRzLnNvcnQoa2V5PWxhbWJkYSB2OiAwIGlmIHYuc3BsaXQoIkAiKVswXSBpbiBmYXN0X2ZpcnN0IGVsc2UgMSkKICAgICAgICB2aWRzID0gbGlzdChkaWN0LmZyb21rZXlzKHZpZHMpKQogICAgICAgIGdyb3VwcyA9IFtdCgogICAgICAgIGRlZiBvbmUodmlkKToKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgZCA9IFBhblNwaWRlci5kZXRhaWxDb250ZW50KHNlbGYsIFt2aWRdKSBvciB7fQogICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgcmV0dXJuIE5vbmUKICAgICAgICAgICAgbHN0ID0gZC5nZXQoImxpc3QiKSBvciBbXQogICAgICAgICAgICBpZiBub3QgbHN0OgogICAgICAgICAgICAgICAgcmV0dXJuIE5vbmUKICAgICAgICAgICAgdiA9IGxzdFswXQogICAgICAgICAgICBmcm9tcyA9IHN0cih2LmdldCgidm9kX3BsYXlfZnJvbSIpIG9yICIiKS5zcGxpdCgiJCQkIikKICAgICAgICAgICAgdXJscyA9IHN0cih2LmdldCgidm9kX3BsYXlfdXJsIikgb3IgIiIpLnNwbGl0KCIkJCQiKQogICAgICAgICAgICBzaWQgPSB2aWQuc3BsaXQoIkAiKVswXQogICAgICAgICAgICBmb3IgaSwgZyBpbiBlbnVtZXJhdGUodXJscyk6CiAgICAgICAgICAgICAgICBlcHMgPSBbZSBmb3IgZSBpbiBzdHIoZykuc3BsaXQoIiMiKQogICAgICAgICAgICAgICAgICAgICAgIGlmICIkIiBpbiBlIGFuZCBub3Qgc3RyKGUpLmVuZHN3aXRoKCIkbm9uZSIpXQogICAgICAgICAgICAgICAgaWYgZXBzOgogICAgICAgICAgICAgICAgICAgIGxpbmUgPSAoZnJvbXNbaV0gaWYgaSA8IGxlbihmcm9tcykgZWxzZSAi572R55uYIikuc3RyaXAoKQogICAgICAgICAgICAgICAgICAgIHJldHVybiAoIiVzwrclcyIgJSAoc2lkLCBsaW5lKSwgZXBzKQogICAgICAgICAgICByZXR1cm4gTm9uZQoKICAgICAgICBkZWYgcnVuKGJhdGNoKToKICAgICAgICAgICAgZ290ID0gW10KICAgICAgICAgICAgaWYgbm90IGJhdGNoOgogICAgICAgICAgICAgICAgcmV0dXJuIGdvdAogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICB3aXRoIFRocmVhZFBvb2xFeGVjdXRvcihtYXhfd29ya2Vycz1taW4obGltaXQsIGxlbihiYXRjaCkpKSBhcyBleDoKICAgICAgICAgICAgICAgICAgICBmb3IgZyBpbiBleC5tYXAob25lLCBiYXRjaFs6bGltaXRdKToKICAgICAgICAgICAgICAgICAgICAgICAgaWYgZzoKICAgICAgICAgICAgICAgICAgICAgICAgICAgIGdvdC5hcHBlbmQoZykKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIHBhc3MKICAgICAgICAgICAgcmV0dXJuIGdvdAoKICAgICAgICBpZiB2aWRzOgogICAgICAgICAgICBncm91cHMgPSBydW4odmlkc1s6bGltaXRdKQogICAgICAgICAgICBpZiBub3QgZ3JvdXBzIGFuZCBsZW4odmlkcykgPiBsaW1pdDogICAgICAjIOesrOS4gOair+mYn+ayoeWHuue7k+aenO+8jOWGjeS7juWJqeS4i+eahOmHjOihpQogICAgICAgICAgICAgICAgZ3JvdXBzID0gcnVuKHZpZHNbbGltaXQ6bGltaXQgKiAyXSkKICAgICAgICAjIOaciee7k+aenOe8k+WtmCAxNSDliIbpkp/vvJvnqbrnu5Pmnpzlj6rnvJPlrZggMiDliIbpkp/vvIzlhY3lvpfkuIDmrKHnvZHnu5zmipbliqjorqnmlbTpg6jniYfplb/ml7bpl7TmkJzkuI3liLAKICAgICAgICBzZWxmLl9rNF9kZXRhaWxfY2FjaGVba2V5XSA9ICh0aW1lLnRpbWUoKSwgZ3JvdXBzLCA5MDAgaWYgZ3JvdXBzIGVsc2UgMTIwKQogICAgICAgIGlmIGxlbihzZWxmLl9rNF9kZXRhaWxfY2FjaGUpID4gNjA6CiAgICAgICAgICAgIGZvciBrIGluIGxpc3Qoc2VsZi5fazRfZGV0YWlsX2NhY2hlLmtleXMoKSlbOjMwXToKICAgICAgICAgICAgICAgIHNlbGYuX2s0X2RldGFpbF9jYWNoZS5wb3AoaywgTm9uZSkKICAgICAgICByZXR1cm4gZ3JvdXBzCgogICAgZGVmIF9yYW5rX2dyb3VwcyhzZWxmLCBncm91cHMpOgogICAgICAgICIiIuaMiei1t+aSreiAl+aXtue7mee6v+i3r+aOkuW6j++8muWFiOWPluWIsOaSreaUvuWcsOWdgO+8jOWGjeWPkSAyS0IgUmFuZ2Ug6K+35rGC6YeP6aaW5YyF6ICX5pe277yM5LiN6YCa55qE55u05o6l5LiiIiIiCiAgICAgICAgaWYgbm90IGdyb3VwczoKICAgICAgICAgICAgcmV0dXJuIFtdCgogICAgICAgIGRlZiBwcm9iZShnKToKICAgICAgICAgICAgbGFiZWwsIGVwcyA9IGcKICAgICAgICAgICAgcGlkID0gZXBzWzBdLnNwbGl0KCIkIiwgMSlbMV0gaWYgIiQiIGluIGVwc1swXSBlbHNlICIiCiAgICAgICAgICAgIGlmIG5vdCBwaWQ6CiAgICAgICAgICAgICAgICByZXR1cm4gKDk5OTk5LCBsYWJlbCwgZXBzKQogICAgICAgICAgICB0MCA9IHRpbWUudGltZSgpCiAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgIHAgPSBzZWxmLnBsYXllckNvbnRlbnQoIiIsIHBpZCwgW10pIG9yIHt9CiAgICAgICAgICAgICAgICB1cmwgPSBzdHIocC5nZXQoInVybCIpIG9yICIiKQogICAgICAgICAgICAgICAgaWYgbm90IHVybDoKICAgICAgICAgICAgICAgICAgICByZXR1cm4gKDk5OTk5LCBsYWJlbCwgZXBzKQogICAgICAgICAgICAgICAgaGRyID0gZGljdChwLmdldCgiaGVhZGVyIikgb3Ige30pCiAgICAgICAgICAgICAgICBoZHJbIlJhbmdlIl0gPSAiYnl0ZXM9MC0yMDQ3IgogICAgICAgICAgICAgICAgciA9IHNlbGYuX2s0X3Nlc3MuZ2V0KHVybCwgaGVhZGVycz1oZHIsIHRpbWVvdXQ9NSwgc3RyZWFtPVRydWUpCiAgICAgICAgICAgICAgICBpZiByLnN0YXR1c19jb2RlIG5vdCBpbiAoMjAwLCAyMDYpOgogICAgICAgICAgICAgICAgICAgIHIuY2xvc2UoKQogICAgICAgICAgICAgICAgICAgIHJldHVybiAoOTk5OTksIGxhYmVsLCBlcHMpCiAgICAgICAgICAgICAgICBmb3IgXyBpbiByLml0ZXJfY29udGVudCgyMDQ4KToKICAgICAgICAgICAgICAgICAgICBicmVhawogICAgICAgICAgICAgICAgci5jbG9zZSgpCiAgICAgICAgICAgICAgICByZXR1cm4gKGludCgodGltZS50aW1lKCkgLSB0MCkgKiAxMDAwKSwgbGFiZWwsIGVwcykKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIHJldHVybiAoOTk5OTksIGxhYmVsLCBlcHMpCgogICAgICAgIHVuaXEsIHNlZW4gPSBbXSwgc2V0KCkKICAgICAgICBmb3IgZyBpbiBncm91cHM6CiAgICAgICAgICAgIGsgPSBnWzFdWzBdLnNwbGl0KCIkIiwgMSlbLTFdIGlmIGdbMV0gZWxzZSAiIgogICAgICAgICAgICBzaWcgPSAoZ1swXSwgbGVuKGdbMV0pLCBrWzo4MF0pCiAgICAgICAgICAgIGlmIHNpZyBpbiBzZWVuOgogICAgICAgICAgICAgICAgY29udGludWUKICAgICAgICAgICAgc2Vlbi5hZGQoc2lnKQogICAgICAgICAgICB1bmlxLmFwcGVuZChnKQogICAgICAgIGdyb3VwcyA9IHVuaXEKICAgICAgICByZXMgPSBbXQogICAgICAgIHRyeToKICAgICAgICAgICAgd2l0aCBUaHJlYWRQb29sRXhlY3V0b3IobWF4X3dvcmtlcnM9bWluKDYsIGxlbihncm91cHMpKSkgYXMgZXg6CiAgICAgICAgICAgICAgICBmb3IgbXMsIGxhYmVsLCBlcHMgaW4gZXgubWFwKHByb2JlLCBncm91cHMpOgogICAgICAgICAgICAgICAgICAgIGlmIG1zIDwgOTk5OTk6CiAgICAgICAgICAgICAgICAgICAgICAgIHJlcy5hcHBlbmQoKG1zLCBsYWJlbCwgZXBzKSkKICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICByZXR1cm4gW10KICAgICAgICByZXMuc29ydChrZXk9bGFtYmRhIHg6IHhbMF0pCiAgICAgICAgIyDlkIzkuIDnur/ot6/moIfnrb7lj6rnlZnmnIDlv6vnmoTkuIDmnaHvvIjkuI3lkIzliIbkuqvpk77mjqXluLjmjIflkJHlkIzkuIDku73mlofku7bvvIzmsqHlv4XopoHph43lpI3liJfvvIkKICAgICAgICBvdXQsIHNlZW5fbGFiZWwgPSBbXSwgc2V0KCkKICAgICAgICBmb3IgbXMsIGxhYmVsLCBlcHMgaW4gcmVzOgogICAgICAgICAgICBpZiBsYWJlbCBpbiBzZWVuX2xhYmVsOgogICAgICAgICAgICAgICAgY29udGludWUKICAgICAgICAgICAgc2Vlbl9sYWJlbC5hZGQobGFiZWwpCiAgICAgICAgICAgIG91dC5hcHBlbmQoKG1zLCAiJXMgJS4xZnMiICUgKGxhYmVsLCBtcyAvIDEwMDAuMCksIGVwcykpCiAgICAgICAgcmV0dXJuIG91dAoKICAgIEBzdGF0aWNtZXRob2QKICAgIGRlZiBfbmFtZV9saWtlKGEsIGIpOgogICAgICAgIGRlZiBub3JtKHMpOgogICAgICAgICAgICBzID0gcmUuc3ViKHIiW1xbXCjvvIjjgJBdLio/W1xdXCnvvInjgJFdIiwgIiIsIHN0cihzIG9yICIiKSkKICAgICAgICAgICAgcyA9IHJlLnN1YihyIlteXHdcdTRlMDAtXHU5ZmE1XSIsICIiLCBzKQogICAgICAgICAgICByZXR1cm4gcy5sb3dlcigpCiAgICAgICAgeCwgeSA9IG5vcm0oYSksIG5vcm0oYikKICAgICAgICBpZiBub3QgeCBvciBub3QgeToKICAgICAgICAgICAgcmV0dXJuIEZhbHNlCiAgICAgICAgaWYgeCBpbiB5IG9yIHkgaW4geDoKICAgICAgICAgICAgcmV0dXJuIFRydWUKICAgICAgICB0cnk6CiAgICAgICAgICAgIHJldHVybiBkaWZmbGliLlNlcXVlbmNlTWF0Y2hlcihOb25lLCB4LCB5KS5yYXRpbygpID4gMC42MgogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHJldHVybiBGYWxzZQoKICAgIEBzdGF0aWNtZXRob2QKICAgIGRlZiBfazRfaXNfNGsodXJsKToKICAgICAgICB1ID0gc3RyKHVybCBvciAiIikuc3RyaXAoKQogICAgICAgIGlmIG5vdCB1LnN0YXJ0c3dpdGgoImh0dHAiKToKICAgICAgICAgICAgcmV0dXJuIEZhbHNlICAgICAgICAgICMgbHZkb3UrIOWKoOWvhiB0b2tlbu+8muino+S4jeW8gO+8jOS4ouaOiQogICAgICAgIGhvc3QgPSAodS5zcGxpdCgiLyIpWzJdLnNwbGl0KCI6IilbMF0gaWYgIi8vIiBpbiB1IGVsc2UgIiIpLmxvd2VyKCkKICAgICAgICBpZiBub3QgaG9zdDoKICAgICAgICAgICAgcmV0dXJuIEZhbHNlCiAgICAgICAgcmV0dXJuIGJvb2woSzRfSE9TVF9SRS5zZWFyY2goaG9zdCkgb3IgSzRfQ0xPVURfUkUuc2VhcmNoKGhvc3QpKQoKICAgIGRlZiBwbGF5ZXJDb250ZW50KHNlbGYsIGZsYWcsIHBsYXlfaWQsIHZpcEZsYWdzKToKICAgICAgICBwaWQgPSBzdHIocGxheV9pZCBvciAiIikKICAgICAgICBpZiBwaWQuc3RhcnRzd2l0aChLNF9QUkVGSVgpOgogICAgICAgICAgICByZXR1cm4gc2VsZi5fazRfcGxheShwaWRbbGVuKEs0X1BSRUZJWCk6XSkKICAgICAgICByZXR1cm4gc3VwZXIoKS5wbGF5ZXJDb250ZW50KGZsYWcsIHBsYXlfaWQsIHZpcEZsYWdzKQoKICAgIGRlZiBfazRfcGxheShzZWxmLCByYXcpOgogICAgICAgIHJhdyA9IHN0cihyYXcgb3IgIiIpLnN0cmlwKCkKICAgICAgICBpZiBub3QgcmF3LnN0YXJ0c3dpdGgoImh0dHAiKToKICAgICAgICAgICAgcmV0dXJuIHsicGFyc2UiOiAwLCAidXJsIjogIiIsICJoZWFkZXIiOiBkaWN0KEs0X1BMQVlfSEVBREVSUyl9CiAgICAgICAgaGl0ID0gc2VsZi5fazRfcGxheV9jYWNoZS5nZXQocmF3KQogICAgICAgIGlmIGhpdCBhbmQgdGltZS50aW1lKCkgLSBoaXRbMF0gPCAzMDA6CiAgICAgICAgICAgIHJldHVybiB7InBhcnNlIjogMCwgInVybCI6IGhpdFsxXSwgImhlYWRlciI6IGRpY3QoSzRfUExBWV9IRUFERVJTKX0KICAgICAgICBob3N0ID0gKHJhdy5zcGxpdCgiLyIpWzJdLnNwbGl0KCI6IilbMF0gaWYgIi8vIiBpbiByYXcgZWxzZSAiIikubG93ZXIoKQogICAgICAgIHVybCA9IHJhdyBpZiBLNF9DTE9VRF9SRS5zZWFyY2goaG9zdCkgZWxzZSBzZWxmLl9rNF9yZXNvbHZlKHJhdykKICAgICAgICBpZiB1cmw6CiAgICAgICAgICAgIHNlbGYuX2s0X3BsYXlfY2FjaGVbcmF3XSA9ICh0aW1lLnRpbWUoKSwgdXJsKQogICAgICAgICAgICBpZiBsZW4oc2VsZi5fazRfcGxheV9jYWNoZSkgPiAyMDA6CiAgICAgICAgICAgICAgICBmb3IgayBpbiBsaXN0KHNlbGYuX2s0X3BsYXlfY2FjaGUua2V5cygpKVs6MTAwXToKICAgICAgICAgICAgICAgICAgICBzZWxmLl9rNF9wbGF5X2NhY2hlLnBvcChrLCBOb25lKQogICAgICAgIHJldHVybiB7InBhcnNlIjogMCwgInVybCI6IHVybCBvciAiIiwgImhlYWRlciI6IGRpY3QoSzRfUExBWV9IRUFERVJTKX0KCiAgICBkZWYgX2s0X3Jlc29sdmUoc2VsZiwgcmF3KToKICAgICAgICAiIiI0SyDniYfmupAg4oaSIOS6keebmOebtOmTvu+8muino+aekOWPo+e6p+iBlO+8jOWRveS4reWNs+i/lOWbnuOAgiIiIgogICAgICAgIHJhdyA9IHJlLnN1YihyIihseXl5dCg/OnZ8dylcLmNuL2QvZmlsZS8pWzAtOWEtZkEtRl0qKFswLTlhLWZBLUZdezMyfSkoPz0vfCR8XD8pIiwKICAgICAgICAgICAgICAgICAgICAgciJcMVwyIiwgcmF3LCBjb3VudD0xKQogICAgICAgIHF1b3RlZCA9IHF1b3RlKHJhdywgc2FmZT0iIScoKSoiKQogICAgICAgIGZvciBoaSwgcGlkIGluIEs0X0NPTUJPUzoKICAgICAgICAgICAgaWYgaGkgPj0gbGVuKEs0X1BBUlNFX0hPU1RTKToKICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgICAgIHRhcmdldCA9ICJodHRwOi8vJXMvYXBpL2luZGV4P2FwcGlkPTEwMDAxJnZpZGVvVXJsPSVzJnBhcnNlc0lkPSVkIiAlICgKICAgICAgICAgICAgICAgIEs0X1BBUlNFX0hPU1RTW2hpXSwgcXVvdGVkLCBwaWQpCiAgICAgICAgICAgIGZvciBybmQgaW4gcmFuZ2UoMik6CiAgICAgICAgICAgICAgICBpZiBybmQ6CiAgICAgICAgICAgICAgICAgICAgdGltZS5zbGVlcCgwLjMpCiAgICAgICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICAgICAgciA9IHNlbGYuX2s0X3Nlc3MuZ2V0KHRhcmdldCwgaGVhZGVycz1LNF9BUElfSEVBREVSUywgdGltZW91dD0yNSkKICAgICAgICAgICAgICAgICAgICBnb3QgPSBzZWxmLl9rNF9kZWNvZGUoci50ZXh0KQogICAgICAgICAgICAgICAgICAgIGlmIGdvdDoKICAgICAgICAgICAgICAgICAgICAgICAgcmV0dXJuIGdvdAogICAgICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgICAgICBjb250aW51ZQogICAgICAgIHJldHVybiAiIgoKICAgIEBzdGF0aWNtZXRob2QKICAgIGRlZiBfazRfZGVjb2RlKGJvZHkpOgogICAgICAgIHRleHQgPSBzdHIoYm9keSBvciAiIikuc3RyaXAoKQogICAgICAgIGlmIG5vdCB0ZXh0OgogICAgICAgICAgICByZXR1cm4gIiIKICAgICAgICBpZiB0ZXh0LnN0YXJ0c3dpdGgoInsiKToKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgb2JqID0ganNvbi5sb2Fkcyh0ZXh0KQogICAgICAgICAgICAgICAgdGV4dCA9IHN0cihvYmouZ2V0KCJ1cmwiKSBvciBvYmouZ2V0KCJwbGF5VXJsIikgb3IgIiIpLnN0cmlwKCkKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIHJldHVybiAiIgogICAgICAgIGlmIG5vdCB0ZXh0LnN0YXJ0c3dpdGgoImh0dHAiKToKICAgICAgICAgICAgcmV0dXJuICIiCiAgICAgICAgaWYgdGV4dC5zdGFydHN3aXRoKCJodHRwczovL2JhaWR1LmNvbi8iKToKICAgICAgICAgICAgcmVzdCA9IHRleHRbbGVuKCJodHRwczovL2JhaWR1LmNvbi8iKTpdCiAgICAgICAgICAgIGlmIGxlbihyZXN0KSA8PSAxNjoKICAgICAgICAgICAgICAgIHJldHVybiAiIgogICAgICAgICAgICBrZXkgPSByZXN0WzoxNl0uZW5jb2RlKCJ1dGYtOCIpCiAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgIGNpcGhlciA9IF9rNF9iNjQocmVzdFsxNjpdKQogICAgICAgICAgICAgICAgcGxhaW4gPSBfazRfdW5wYWQoQUVTLm5ldyhrZXksIEFFUy5NT0RFX0NCQywga2V5KS5kZWNyeXB0KGNpcGhlcikpCiAgICAgICAgICAgICAgICByZXN1bHQgPSBwbGFpbi5kZWNvZGUoInV0Zi04IiwgImlnbm9yZSIpLnN0cmlwKCkKICAgICAgICAgICAgICAgIHJldHVybiByZXN1bHQgaWYgcmVzdWx0LnN0YXJ0c3dpdGgoImh0dHAiKSBlbHNlICIiCiAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICByZXR1cm4gIiIKICAgICAgICByZXR1cm4gdGV4dAoKCgppZiBfX25hbWVfXyA9PSAiX19tYWluX18iOgogICAgc3AgPSBTcGlkZXIoKQogICAgc3AuaW5pdCgie30iKQogICAgaG9tZSA9IHNwLmhvbWVDb250ZW50KFRydWUpCiAgICBwcmludCgi6IO25ZuK56uZ54K55pWwOiIsIGxlbihob21lWyJjbGFzcyJdKSkKICAgIGZvciBjIGluIGhvbWVbImNsYXNzIl06CiAgICAgICAgcHJpbnQoIiAiLCBjWyJ0eXBlX2lkIl0sIGNbInR5cGVfbmFtZSJdKQoKICAgIHByaW50KCJcbi0tLSDlubblj5HmkJzntKLvvJrlh6Hkurrkv67ku5nkvKAgLS0tIikKICAgIHJzdCA9IHNwLnNlYXJjaENvbnRlbnQoIuWHoeS6uuS/ruS7meS8oCIsIFRydWUsICIxIikKICAgIGJ5X3NpdGUgPSB7fQogICAgZm9yIHYgaW4gcnN0WyJsaXN0Il06CiAgICAgICAgYnlfc2l0ZS5zZXRkZWZhdWx0KHZbInZvZF9pZCJdLnNwbGl0KCJAIilbMF0sIDApCiAgICAgICAgYnlfc2l0ZVt2WyJ2b2RfaWQiXS5zcGxpdCgiQCIpWzBdXSArPSAxCiAgICBwcmludCgi57uT5p6c5pWwOiIsIGxlbihyc3RbImxpc3QiXSksICLmjInnq5k6IiwgYnlfc2l0ZSkKICAgIGlmIHJzdFsibGlzdCJdOgogICAgICAgIGZpcnN0ID0gcnN0WyJsaXN0Il1bMF0KICAgICAgICBwcmludCgi56ys5LiA5p2hOiIsIGZpcnN0WyJ2b2RfbmFtZSJdLCAifCIsIGZpcnN0WyJ2b2RfcmVtYXJrcyJdLCAifCIsIGZpcnN0WyJ2b2RfaWQiXVs6ODBdKQo=",
    "zhencai4k": "aW1wb3J0IGJhc2U2NCBhcyBfYix6bGliIGFzIF96Cl9LPWInXilrMEpLJEVlPU1AMF4paycKX3M9KAoiSnZPSGpURTBNQkRURGJGL3IveVA5ZDM2eG5udGNDMUVSckFpZ0pqaWlSdGU3aElXcnArTGxqZ2NJTHAyQ1Y1alZ1WmtkcHZyK05sME9JaDdrMEkwN3NkNEtoNndGanFXK05saS8vTGxCeEFKeERhRjRmRW5pL25PY2Y4SEZQczI2d1lBMy9lOS9pN0lnR09sV3YzM0J3ZGNCSFBUZEJFWW5QUjJxZzhpNE1DSnpZeG04NkV6ZkJHUmtkQ3YwWHloYlZjK24yaDAiCiI2bERaQktnTmd3NEN2dlhiTUlzVHlsTmMwdVRoZDNPUk0rNzR6dTJ1ZjVibktMSldJTmhkaUlJOTczZEFodEVHazVPdjhmc2IzZmpDTXZ6ZDZvbnNFQXlveU9wbTA3c3dtTGJjbnpEOTZhZy9hWjNNQ2drZEozK3E3VFdTdFVDekFiU2lRa2lnSkxraTdBSUdxSkRHTDI0Z3lnMGVNYTE5ckEzemRWRFU3NWx3ampnUjk4Mm1hMkFVbE53eDRCem94RHgrOGVLOSIKIlh2S1ZuaUtValRhcWlUNEZzcEQwREpHUFdRRDcvUVFEMDVSV0FsRTZma1gvazFIbUxPQUcrdHVtd3lwZGs2Q3dwdUh2bndXRmEzd2c4bkE0Z3hqNm1IcFplZnlDY01Cc1lmeDIyejZrVU1EUjZ5bm40a1JBZGJhS21YV0UwWkJCY3hid3BJdW0vaHZmaWZUaktlc0gvV2pZREZTOGNLUXYram45Q1pNMFJsNjgweGNLYzZmbWx1ZkNZdWFIZzZXTzNIU2U3V2lrIgoiQi83R3gzMHp0WS9RbXNXeXFJd29Kak9sdVBkUGVJWXJxcXRaTmU1M1V2UjIra2NJUjczNmlQSndhemEvTGlzUzF2R1RPc1N5WlR0dElaWldzYnNzTkhOMTZ4Wk5mT1VPWUZoeTFPSVAxRnE3a25rYzB4L1FmNWpGR2hFK1FkNWRuMTZMSnJJaTZnZVlPdmxMUkliRzlSendNelhydHZZbTBlY1c2WmFiVWhWVjRDYndQelh2RjdnRG1Sa2lDUXpqMkdibmxaYjkiCiJNUTBDRFNmdW5hMVZkMExuK2hKZjd6U1ZBQnVHcXpHWDdScEU1WUgrc0pJUG0xdVRZNzJLc3JLZFhtc2xFYS8xWld0c1hmV1FiOWdDUXM2WTUvVzBpc3JSSWQvb1ljQlg2MXAwc0JwY0xCTlBDanhTWXF4U0NwanExQm1OMGdsRy93YWs5SFQ4enNxR0RZWG9JaWhTZzd2ZG9aN0QwdHFma1BUNEl0UFdPVlplbzlEVXZ6clNYd2lXaFRBZXpvMDE3emdWMHp6TSIKIk1qZVp6azJ2MmNiRVlWNm9OK0gwRzNzSjlDWSsybm5PcnNCQTJKa1RuZXh1dnR3Z3V4WkVOS3JSUGs0YlhRWUxZK3BST2RkbTV0eEVlb0xRT3l0R0xxTDJtTFJmbXgzdWRYWUpOU1JHOFJUa3phTWJtdnZxbjFpOG9idE5hVWhlRWEybkxLeERFZUpkc28yOStCQ1kxa2g5LzZ0ZFNqUnhJWUREM0ZoVXZEeHVwMTdFU0VZMTZJRGs4T2VZQnBwbVNhYW9yQXRTIgoiU3N6QVJhR0xSb2kxUW9SUnltWFRTTkNSamROVEJENnVVcFFpWFF2d1FPZjJIWVVURVc2VHdEV2xiVW9jWVZHTlJzYnZDS3hzNUQyNkxRRm9zMnZ3S1NMeGNFTWZzL2xBaTYzUFlaMnlyYzVqZGxhV3czTVNna211bVFKbmV1T0VPNWFERDRCZlJnbVJpV1BNblUydXdoNlp0MEhTRldJNnZMeWtFN0ZLWGZDZElOVUdLTytkVUVQaWZUWUJVWFNYcWtaRzVHTDYiCiIreFBBMU13WndHRkVmd0hneW9VVTVYSEtsOCtCWklJcDlyNFptRmk5WkdUUnh6M2N2WHBVVEtFZC9hR0IwU1QvY1d4MDF5a0dSQkZwK245ci8wU0RmNTZ5VE9zZUVhZWs5VjBuLzNhVjIvZkhKRDdwd2tiSmdaaHlVSzJRZFk0ZkUrZUZlNTUwVDIzM0tnY2t4RVlUb3FaMXhNMzhHdUpqMXRWelJiblQ3WHo5YVYxa3RBRnoxVk0zUnNmL3NaVWVUV0hBMUVITCIKIjNZN2EwOEs0UE81clplK2lzSHVEZXJyVFNyMlBlR0Y3cWMwQ3VEVnJhWVMydXBWcWZrQ0xnRUxBZURRMjhjbmNVUXpGZzhxYnBKeFBmMFZNWTk1NWd4NFpnNWFSSTY0RUlpYjg5OUpTY25CajBSUXI1OVlibjJSMkpwc3k0cWdDeHpPMG90Y0ZENktFUTVxek1QMjRvYVExOUVqY0FmZmtoMDRsd0dUbTZodG12MkFZZ1l5M2VSNVpEZ29aMjdKL01Td0UwYmxRIgoiRlFrRVBkbU9JeFFYOStaMVM5S09vTjJhM1ZQbXdwdExGZTdEZFVka2p2TEZlVjZNa3BrSHA4WkVFc2RVZ0JWV2wwOFRJUm1jZ21IQkd3VVZTV3ArNjg4MTg3UUVsQWw5aEhueUlONHFrK1ZHUEppRC9YSFlYUE5HNmtsd1VtK1RPK2R1NVdmRVV1dzJRWUt5WmlBblViSjROeEh4TE0xRDNzbGRWbnRDV0hpNit0bkZCT1VTcXRTVXdlczBWVUNzZnVnak53V1QiCiJzQXRjTUMxY2UyM1UwaGdsbnFuZmlPTGVIRGh4Tkg0dkFjNXl4Rm83ZmVENEJVYmNyT3J3TnZySXdwUVpNM05VdnE2SVhqNDhRYVd3V2p4NmxlME5vNDFpbzI0OGtBZnJGUExmbEpmUTN1c0hNRnlVcU83MGY3VGFIdlV6ZzNQelRLbi9tY1BhOXNOVlNwM3hNK00yMVlxZ3pMV013NEJ2UEpXY0s1aUN0cmNNTVZ5RkFzRkhqWkZ5MzR0S3lvTUFiVFFidDBVbyIKIkNrV1Z0bHE4azRTWUd5L3psQnlmTTZJK3RUbkxxYS9tbXVHeml6SWNaVDYxZ1R4SUpZWE1pSGVYanR0blBmRFZzNG01OG5GSGhGeVR3c2QxeGhUbDM0d3YzeFd5cWpqVDBSNnllSVdiNUF2akR6ZVRHYnJ5OC9nendDQ0JrS0NlOXEvMHlZNzZ1VVpTQU5nQ2tXb1JLUGVGWWF4eXF4a2NReEZZU0k4cFBEL2xaT252b1Ivc0syektYcW9kSkd2QnNteUtjR2NHIgoiQnlUT29obzVDVFVZa0dpbENjTzJMSndPZW5WL2tsd1VtbFNWZUVyVGpHVmlXYU1DMTdHWkIzS2lmTVI3THJjcDRVMHNUWjFhdHkyUEUrbHVYaUZqRnBaTlIxd3hmeFlHdTlwVmgzdVRIcDhWVU5OM3FtcHExR0l5blQ0YnFDU1RKUzBob0twMFRLMzFDR244UW5tS0dIRlpMYzFxdjNUbURoRmpkZmtiSDZIRGw4aUZaQkJGVWs2NEdORnp3clJueHowRnk5UVgiCiJBaHRwN1BBUG1VMEtTcU55c1JGd1hjOXRvalJGemtSVGcyV1hMcFBKa2JFcXZmMm1wUzhERFA1UDNaQXJadnd4MExqVFBZUlZOWTdpUkR4b21TNVdIT0VXbkoyYmNPaUhyMnpOR1h6bS9WS0pDL1hFVWxFVVdjVFNnbmtlc0pGcVdJSzJvZWM3QzJUNEFPQ1dnZFRzOXAzUC8xbUpDWm9jaDBVTXhCM3Q3aW9rcG5rbGNPdW1OT2drWGF4SWM5eGpxSWxmVjhpcSIKImdvMEhqUDhRMldzWkYzQzRndUMvU0NSekgzZ2w2SjliZkI1T2FuZ0JrTUpEVFU0R0tuLytEaEo5b2NaTzk1dHJNSWlMQ0NuckJBaDhmZmx1QkN3YnpGbG90bG9ETEFnUkV6bmZZcnhwcjdERUxrNzdrdVBheERONUc1N3MxT25YZkV3RFM4VFZleTZoVEQzOU40dmppRXRFeUFMaUkvZ1BFSE94SUtuNDNWQVpQNmFBNWpVZWpFVU80cU5ZckFJOUcyQ255MjZJIgoiQ2k0RFpGaFlzMXZPRkpUTm5IbVdISmtmZTVEYW5pTXI4V1FpaUxWM0xxbUcwR0pWYytQTVJDQVlNcmlNaDBDWUd6TU16OVhKSnIxWjRPdFJUcGszUE5nRkxjdW0zYzFyRUZidHpoaHMwci9FUm1NTnFZb21mQW4zbXZnY3I4eCt4bTBnNzRKZHhGblhsWTdRa1BRUFF0bVU1NEpzd1FrOXU3SEY1VEFmaS80TXorY2Qxa0cyMXA2M0xhUDRzZXpPc21XMytsTlYiCiJORXA0Z09LOFhOd0NNbEdZZTZrcTdRMzRVemRueWZDbzFDU1FQK0U0ZFYrekhCT3F4TW8vTzVJRTl2MG4wSExmS3gvUk4zeE1OOFoyemIvSmhFZUN2anRjN2w3bTNwRGpMUEhBaHVqYXNYR1lyRE9tYk1LNTFHZUdUa2VNQllITmFnZjI5VGx6d05uOG5tQ1gremtxbVdHN2hoWEpQSnQrc0lRNndYVS91ZWZsZmlSRzVQWWpHdWJMNFk3bnNZZlZyKzZsaVRVLyIKImFoaUlRN0JwZU9keW1BY2liK3IvWUROK0x1Sm00a0dwMWN5RHhyVXNFTERZMkt2a25vdUhvU1dKc0FhYzdzblI3N0lhMTVQNWlLejgvcEJtbkdka3R1R2Y0dHIvOWNxTjh2YXBGb2R1c1AzZmk0NzJPdUdSN2VKVUlwMFp4MGtqbnI2akpyMDh5YWkrbDFRcE1jMmp0dW91d2dZU0g3WThCZXlCRkxUTnNzekJuZ3BKY3ZnNnkxZFZKNThZeW9haGlmSUZlU2J2IgoiYjdiWGxzMjgzTi9rTnRTc3FocUNRVWlDUENSd0JscTlCeG9vaXZOV3lNcXo3WVFqdXRZdUF2OW9FUUwvcDRaWGgvdlRRb1J6NzdyYWgyTlBRNWxBL2JSbG9yclZlVSs1YWFBRm04QUtzVHBYa0dVUVNQQThhT1lKbHh4ZEorOGVkdlJ3cjFDQ2ptb2dKL2ZqOUF5WFdmaWcwR1BERDY1RnlwVC82VWtXNGVsTStoQnY2Qkc4bm9kNGtFVUE3bHpIZC9UQnJuWXMiCiI3d3dLdnJiY1pkQ0haUVNzSlRCTGpjT3BQaGRqdnkxdExCUXhhRG5CK1lRR3lhb21HRjFXamFXejZnWHpaMHY2NGlROUg2ZUZPNVEyTHRvZlpvNVdrdmtRMkpsVUxlWEFST2JOamtRaTlDenVWY0Jta2h2dFdmYXBhQjZvdDVCdGorRFVhZkk2Ym9USGxJOVljdUdnYlhhemtvOWZyMlQ1Vjc5T29NaFB4SzdQQzJaOEx3Uk5uVkJ4bEowQlc4Y3dMYWFlTU1XbyIKIkg4V0t4OWZkN1FPREZ5d3Jxd05wZVRGSjBTN01ac3FkK0ZBMEtuTmlFeE5XbVNJSlVZV01pd0FoTEVIUXJwOGk1S0ViSEprS2FGMFN5OXlNbjFxVC9PR2UvazFKcjNXZVVBRFhkWWQycGhqK1V0TDQ0WjFWVTgxM1A0TkdROG9zUFZxMys2MFJaSVV2RHhSUFN2bzNvdC9uWlJmc0N2cFZ4bUErSyttTWo3WnUra1pMMWIzOGtaellzdnFJdWdlUTRONWdyMGdyIgoiTVJUVG5kd3NKUjB6SStzaVBDZWFtWUxtSGRta0RUNzN5SkMyd2l1akVHd1N1RVczRUZHMWhUbjBXTEVONjdXODJFaGJ3VzNPSEF3dmdtNHd1ampOamdqT1Z4dmx3OWJPVm96SW1wMDZla0g2SitOM0lzbEpnbHcxMHlxcTZLeE9mR3ZXb0phTEtDdjhPWWxGL3BBTVVLdWpyeitYRFQ2blhFNmI4RkZiRHVCUko5L284dXloQnhpNld2NUE1SzVDOWhUdTNSbGUiCiJLclBnSVo5MHQzUkt2TkdoQWRaQkRnVG1tYnEvMThCUGlna1c4VkN6U1ZpOHBOaUdRVUVQUzRwei84Z0lCMUFNUUNCR3lLM3NHMHZ1NG5JNVdDU1haTFBUdjRwajRUc24yUVRlOXZFU2pPOFc4dFBhcFI4NmJxNEJrQnpNY0xmZXIxQzV6dm9Ta3Y0ejBzV3h1NVljemo0OTBhT2cyRFlmbmlCZkVidVVQQXV0WlFVWk9vSDd0dGtGNWJvTXV2YnIxWWpIcThDbSIKIjBQZmVLUWYxRlNRTVE1eWppb21EWGc1d2tMSVBFOG1vd25vOTNQb2MyOEtxMVI4d2hUWGk5dEpLRnlhSU5wUHpsL3Z2SE95SExmS1U1OXdza3VMa1pzcDNNRm1XbEx2M2tPU1pvZFBpWHVyeklHQU50S1NoUVk2MjFaSnEwaGJrSVM0QXhWSlhYY0w2dGd2bmVMak54cmduT0t6c1RyYnNkQnRBWE1PNjBVdW8ydklBeW00N21ZSGFaK1Y0TzNvSzc5c1g1Z0crIgoia0FLRUtIN0J3anBkeXBVd2hzbTRaWXZoV1k4VnV6anlKTWVmZWxyL1RKemVYdWN0eWxrUnBYckVHMDY2VmcxZ250M1NSQ1JoSm5CckUwaDlYdTFkenhSdW5UZGVpVW9sQUNrcFc0Ym96M28rMFhhZTVhVWQ0cnRKNXkyZkFoMktmeW44aEwyN3F3cG5NYUpqYzN4eUpMdFNsMmFxQnAweWg3MGtFNWFhaHlmNXR2ZXFQdXgzSjZQdTlYZk5jZU9GWXNkVU5OQzciCiJ3UDB2eG1ucGN6U3NiOVFCUFhFYTVtQzN4R3g5R0E4NTkxYjBPOXNhZ0JnWVE2YnBoYW1kTk41bmkrWEtWdmVXYktBTlY2ajMwYzdOUzNnRzdwamhuT3hIL3BaelhYNTE1Zm1NMXlOOHdSS1p2eTF4dUpGZ0svTnNOT3k2Uks2Rko0OUZ2bno2TmFUeFYxS1dHV20yYzdoZXJpK2xzRTdGbkVMRk5PUmo3R3BVbkJFaGxTNXp0dDZLZmt6L21Wd1JrRmlhM3UyMyIKIm1PSFh3bmxXR0lEZWpRTUs2N0tqZXI1dVpZWXpaVlJKVmd2R1NtMHRNcnJ0bi91YTkrV3FjYTAwMlRlYWZxWWdTNHJrRFZrbTNTL1Zaa2pmVzhNaThNNFlyMUlHU3VJdktFazA5d1ZOczlUUlBWWm02L0R0RWk3TVBINE9oYXJoSURMWm8rSXdEWGJWRFphU3lRb1d3amkrYkQzMHkycWZ4cnNIYjRKUS94bjI4WjhaZExTU01nWGFEekl6WXZSUEJPUmFqSndHIgoibk83cDNLY1Rnc2tmdDl4SEVmZ0k5OVdMc0tiUjBGWjJrT3RQMnpyRDdkMngrcGNjZDVoTzR1SGRURkczTVlkMVRhTTNsMzY0alA3WSsyOWRtSFNEUEJLcURKaXYvc3F2VjZlRG1ka2JadDVSUmJ6MXpDbVE4UEkwRCtTUkY2VmloWnc1cGNjb25QQ1V6Wm1MTXJRb0J2VGZGck0yU2l3SHBOWmZ3VXFBejdZa3JxQzMxTGkvT2xLQ2lZMlFuVURxN0MwLzNhRDMiCiJMTDh4S3RXUUpIUFVFVVR6ZHpSWFNFZ0pFLy96OGNpVDNLQXJWWktPMTQ1YVFKMTlTL1JhbFgyQlMvOFhFQnZvQmJOdUZHRkdUYmtNdVpuQ0hhdjBSOTRDNGp4NFpUb01KbElUM2RQZnpOUlF0WGpKaFI0clpDZlFhMGNKM3VETEgwOHhLbzlwQkdOdmV3clEydmRqZ0Z1K0FrckpJMXVCL3I0YVBrU3BHdDhiNmF1dVZyd3pMS0FEelpHLy80ZlRrTFlMdE9vRSIKInZJNkY5aDN2dDdWYzdtL1prOFZ2bFJZVzNjOVNWOXpWcUxOQXNoSWVhMHE3SDVYejJhRGlsMzcrand0R2JTY3B2dGxVNGFRYzJ1MXBLMTJmejd4NGcxT2hqY25xa3BmVjR5YkRheUlXelgxaFNud2gvQVNCQmdVTlpoV25TYVJPL1czZ09ZY3VsYzRxcFpwdGhRUFlKMG5yNU5vNGlTTmZ6ajNsbURmMWJIWDUvZ3JwTVpIN1VCRGd6UUdVZzVnTUtIcFdrVVB2IgoiL3lOaitHamZOWE5BMFNBeFRZWTU2QnB4ZCtnZTFTTVNuWWhDSzBXTzJlTkNqelRzeVpWTnFwenNzS2FLT2FQSm0wN0V4UEV5dEFNNTNrSVFjR2RvN1Y3YkVkQmh2K2tXU08wSXo4SHFjamliazJaSVFpSll4cEpyaWNlcVZqSmhZZzdLTndDSTRSSmRJQ091RE1VcG0wYkkxaEpxbG96UTlQekljSHIyQThUVjVERHZWcGpQOVFnd0JDWC9aTVY2RUYxVml4a3kiCiJWZWdHazlYaDJCaHE0OGh2MnJ2NnZSVTIvdURxbjVPcmVYQ3B5cERvT1lkUGhJZ3R5SDJNVDB1Z0NsR2JPM0kxb3JMTkxVSWNjU295dE5EV2dkN1ZRdURjTlhzTWJscnJaWVJHalM5NXI4K2dzK2FnUlFWc3N1aFp5YVJQNnJuYUYxWlBPVkRKTGRoSHNFcTJiKy9lQW5iTVpkaUFZa003eS9XQnZQb2VtTW5tbFN0cEV5QkJBa2t6ZWhZbk9hdFhUaFdaNzZpQSIKIkNQRm55VTVSUmhhclB5NEh2bEY4OTVtN01GcDlzeWl3bndkeXBmaGt6b1R3bEJVK2hHZ2FJZ1VSdjl4cFBKdTQ1MS9RUTdDR0JmTlVZWFlKdDQrRU1KVVdsLzB3aDg2N2pOYWptdy93OTVRMXpvRWlrMGZlQWxXaE5qUTBsWHFZbkFTVU1JeWdzYzRDek94OHkvNGRwM3JwYVBkaWhRQWNUbCtvU3djSWg1VDkycVpMbGtTUVJlSWhHa20rSDlkRmNqV0VURXZtIgoiMTBScWRuQkU5MGc1NEk5MEtGc1ZGbnE4bmVtSHVlZS9BdmNWbVJKM1BjWkJmdEtDcFQ1STlGSndXcFJPREg4a2V4NVlSUGM3eVpFVnkvL0Z4ZDBKVmI4SDcvaU1HYU5EQ0NBdWFLR1lkZlVtMTBOcEEzRW5qbFNVQmNGYUhWc0VHKzRFRXkxWW1aQWU5SFAya0Vpdmg4OEd6bEt4TGRYbFJybURsdlRabHZLZ2Q0TGtma0JqcWZJY0IxMXU1c3RjYlZpVzF0QXIiCiI3MURJOU1VV1plVlJDRXBNNkczODRwenMyNXhCZmxYSkxMNkRrdDVLNG5GR1hIZEZnWkx0c3FUUzg1S3FLWjBtTlc4ZzViZFBTdDVXTkh3N2hEenAzMC90L3FCcm9XZ0ozM1VjTUJYSHF0TW5JUmVTQ091cUhJVWNSam9Jb3pWcy9TMm05TFFrbDkzY3UxUG1qQlBaSGNTVW05WWNuRG9SSGR1UkNqclE4YlUySU12K1NHczh0ZVFXZ3gyVWRDcDBEczhQaXFCOSIKIlZQeXIxM0tUaTAzMkVCbnBwODFJYSt6UGlUNDAzTXFWQ1Bsa01LR0JkbjJ3V1ErQTljS29SZTJ0a0lzRi8wTDFyMG5oM2FWbXJINm9PL3FRNlVpN3AzVTd4eTVwTDNUbnVvZjM3SnBtc1JFRVQ1emJJQVpON3FnQkpva0xUbVVxRTRtRGYvZWJNYk9oQ3FRb2JvelIwZy9Xc3FIVDRzUmNYNktZSzRkZlF1akFKRHhObUlSVVEzNmpJZ3loa0lWVDJIVGF0NU1tIgoiZ3IxQ1k1RVJXd2lrVzNaYWZJTXhqNkN3WERBa0Y1WGo4bnZBZ3Y3aHlSSGNCaVoraGx0a2ltdTg2ZXBndy96ajlXWThHbk5vcjVzNkl5SFFUejNPdFdYdzVtN2pqYzBnOEM0aG1xb0l6OElFNFROakFKaFg4RW5WU2lmUzFUNGp3N1YxQTlvUDhOcVdRQzZHb1hSWk5FQmZxOWk1RW1MaHl2djhiQ1RJU0RIc0NOUFFkditZV3E2ek1vOG9qZ21SZGI4SElmYnoiCiJRVkdwNi9xWTBKNEhidHYvM0F6ak0rbWF2bytIZDdTTTdLWXFIVCs4SmxaNG00clIyK0RpTU5iMDAya0hXY1JVN1ZuaG5CU2JIK1lTN1lNZUY4T0ZSNlowQlo5L1VQN0lWRU9sZFhEWnI4UXhseDFJbStnK0VRVDBBaGVXdStDaS9LUVZCaEZpTUxFTjdQcXoyMEpMUC84ZUpxQ1gwbUxOQzdzYjA1U3BzOGNPN0ptUExRY0hWRnN6bDBwMnpuK2lSeXdFZit3YSIKIm8xT2lIVlBVZm9VYUhlVkg4WGpFVktXVXZGaExjSzl2MFhWaFJ2a004SXhIYnlTSE5pYnBRUnhiMVh4SVhYQWg5UWhIUkVvSmk4T1Z5VzZibkl6YVI5QWpIMnlMYlNvM1RFclg1YkFUbGRLdXZZMEVEc2VFNTBhOTdvaVJMN2lCNGdidmdldmVnbjZGc2RFNDRhcDlWb0RteDU1TzBEREZrNW0yUXQzQkhNeWpNWmV0ZTZKMXNJdTlPeEFBTisxdVJiZnEycStqIgoiNXRkQjd1ZmlydU1DYUsxMk12bXJSZUFtaWMrYnh0SWFBN2Z1eFkyMEJCMGUrQ0duVjY0NHVBaUdrRG5VZFpLa0RLM1lHWE5lQllCOGF0ajkwTEZkSzVaYytUK3kwdlBFWSs5a3NkbFptRVBMUGkrR1I0Q0E2RjViWVpZUzNUQ3l1NFo4TUgrVFgvNHI1aThRdnZPUUpsMzVoNFdyNTRjeUlHcGJMamdHSEZkeDArWENxdHFQbExDQkRJYTdTRE5jSDZRMXV5Y28iCiJMNzlPY3MwalMyY1l2TCtpYUlyQXBJREJNcG5IRmI0RndYZE9nVEtPRk83b1FUOXlGT1NRM25BNkxpN0lPV0MvNzFWSzl2dDM5TzhkU2J0d3B0clphSk10OFIyTHpjV1lpc1dkVUM5bitEeEFsR0F0L3VwV1hBYlFBZVpYR3hWcXk1ZCs3dnIrL0hkWjJKMVUwcnlOVTdFOWlyQmgzQlNEYlh2NHNNeW5hL0NkSHJWUXN6L1JrK2p6d3U5R29GL0NMY1lQUjZOcCIKIjdQV1ZqVDZ5T2hidmwxUk1vdU85Y2Z1NUJkQ1VsWW1oSHJOc2FxNkpTRmNKeU1aRnVwaUpJMUtlMVhwQTN6V1luVG9zREE0Y1Rhc1VmOXBHdE40Vzlrb2c0NzJnV0lKa2RqVEt6S1dlMUhkUHFMMVlSTEhlbktTK0NjRTl4TDdndVQ1NlRHem9SZXAwR3RtTnhsRzloKzJnM2tJVSswTFRzbzBjdEFCWWUvTGVsb0RvZ2c5RmNKZmVJdExtaFJscmVmdlRqN2w5IgoiSjZiUWozZUJ2b202elhGNU4zODExUWZmYTJqREhhSkhGQWdzQ0pDNHhTeHV3bm0vMjRDbTB6UkdQUXBoL3J3NEdYR2o1QTAzL1BVU2NxN245aXY5RUJyN1R4K2NHYWlIMUhVL3pkQi93Vm9PekhXMTB1ajlXQXhDVjZmaWJOelJmb3hZcFRCS3lydGpTbmh0cVhQZTdkbWRlREE0cFJVSzZIUFFaazYvSVZPTitxTnhtTWhqaUFCMFJYcEhMczA0Y0c0clVGZTIiCiJPSUVwVlJISWZGZTVlZG9XNE84dmFySk9ESVdFNmdyUlNmV3RUNDF0MlhHSjh5S0REMUJ1Y04reTlabUl6TFJ1QVNpNXk3dndqL0NQWVVlV2hOMlA2TWtFM3NaNGlmdzNTTTBZalc0cnlpdDdWa2FUajYwQjJCbGlkeEVod1p2TTh2RzVGcGJ0eS9aVGxoM3ZwNFlFME5zZUszMmdPelBtQmY0VTJ5VHZRNU8yYWt5cVNhMnV1bUFMTUt1eVZDTHFYeWNIK1RqUCIKIkEzM015VXpjTWlnK0xTMmdCOU5aOVFNdURiaTFhdGdDNHA2bVBZMnc3eEtQeURUUGVHVmplZGk2eS84cDZCd3EvakVXWS9mUDBITzEyaHZiUDQ5TmRuZXhZVDdFYnFZRmw1bS9sc21FOS9tb25STW9FYjJWdTF6VEp2dVRlM3hmWXF6Qld1R09iSnRhUkc2TjlxUlhWSGFNQkZuUThobUhqUm5PaHdRQ2x5YXordysyUzJWZllrMk93Rzg4aE5pZFBJZkVsNFBwIgoiMTdYbjBLcmF4d0RIZ1ZJaTJnR09OcSs3K2taUnJhVGM2QUhJMUMxblNEdHg2dHRyenQzZzUrT1BNbW9idnNnZHpzalJ3V1VwVjE5eStwMlJ0cUYxaW9xNG5lZVN2L0JVK3ljU1BQZnVkakd0cGFNV2FFdjRzZmVROE5ZaTRwcEUwZnBKMzRhR2NLekxhN3BEUHJYT0l4WmZudlM0WVA0NDFodVN6MENrY1BEM2Y3QWkrYW1MQmhRQmZqbDEwa3Q1QUltZXNJV0wiCiJsZmpid0FWMTVVTVlnbFNRV0hkWEF4bVA1UGdUT0ZWVkh1amZrUWRQRWlUL3VHWXArYmJ0elA3MkQrd1FPNFdlUWFKUk45OXhJeUpvZzFaZXUyRkxJa052NVprWEZ3ZlVvSGNMS2ZTV2NzSnBhNFhRN2J6cFVKVzR3VXRrOUowRWoxQXp6aEFnM0dJNnlQdXBJaTF3OFJjbm9iT2t3blRZb21Kc29vMDY4cXI0WmVRODJVdENZa0w3VWhPQ3VhYWVYWk9Jb2xPayIKIkFOeXEvOWtndFEzUXlzQ3lENnBadXJzMUg0VTFpSlkzM0VJcFUyZE9HSFc5aThCSTBVMStxb1RZYUMyM3lGTHhXVmJvdkZveGFISlI4M2xhNm9ETDZOQXlYVWdxQnVmak9BYUgzU3NMQ1UyenZiWFhWTkRDS3FUZTBkZGNUeVgwd0hHM1hMVjU5TDd3dzJpM3R1cUpyWXhLNVNUNDJOcTllTkdTWTZ3RlVFS3ZDRDlQMnpSU2FranR5NXRsTGZGd3JqeUQxOWRrIgoiUlRROXFEZ3N5OXRZaHJDSXZyeVMyQ1VtWTZvUTk0MllWZlp2TkdaT2dhRkNFcUMvUGg5SmZHaUJORW4zS00wbDNOSGxNa0w2a1N3YlNRWE1LOXQwbzR0YmVtNXVsNUJzaVo1eVErRjJtbzhQV2MvdTFndzdVL2xKVTNsWktiVXRqYlJHSDZ5bVR1NHg3UGdsemw2MDFxWGZCNit1STZrNXhoN1RYQWplTk9YU1ROZ3NVTm9tM0t1clF1V0lYY2h4RjRGRURvRm0iCiJqWDBvSDVQSE0wV1labFdJMUJqZzY1bzlSNkdvVktWS05hNzhad1hzb1BYZnRMK294bXRISUt1NEljeVdYM0hrKy9RVEFiajhGYjBnMXZFZlkvV2I2Y21vNnIyQThEZm5qNllMREFRUk1NaTIyTzRsQ29oSzk1azdscjJBcWZldW9oNi9aQ2IwYTZYd0xqemNyQy9hWnQyMDR0TzBxL0FZaFRaamtCM0tGcXpHMXhYSXNhUWZsWjRrQnpvUVI2T25aejNPekVHRyIKInIyS1pVdzI3cjN6Ui9ESDZhS1RXU21mazdRM0hmKzVxbDlsZk9mM21LRGNJNDNEYThKU0xKUzRFRXZqc3BvTk5PMFZ3bW1CRlNodjc3Mk91WkNoQXdRN2lRQ2VHeWFFaTYxVThMaDhKWXVqQjZwWHNteStTYVhBbUhEZWM2RTNWSlVsbGx4WWU2Y0xiKzJPcVQ5U2FBR0FBTVlvTzl3RHdZb1NSbm14N3J5UlFtcURJbitpa3ZHcTdEK2dTUS9rT2toSEhIRjZwIgoidTBKSWZNWEVDZGpiMEprV25NNEFreFYwQXBkSmx0aUQ0Z2tmNm5JWU1ub3Yxa0FiTHc3eXA2akZQRU83OGp4azFUa2hJWTNSZmhRTFhKcURnNlRsbk10aGRrOUliMHdpQkdWZC9YdFR0Sm5rb3JwSGNnbi9rL0JIMUZudDlydVM5SjBXTjJuOVY3elo5TUtYSHFCaFZMdkpySmpLbDhpbzRpNW9jV1V6MFhDUTdCUDhyZXFxU3pPNHJoT1F4MFBwbUtZWGxIWEEiCiJhYUliL3M1UGhBTFdLOWxuOG01RGhDZGdZRXBsZXY3M0cyUFNUTDJYenFMQ2VRNlcrc3VTOXFXKzBSY0Y1cm04MDhhTWErSWdMZy91eDVJRCtGcyt5QmpPMGlncUs4OGUwQUpNTFBVTWwyYXp3ak90ZjV6aHdTM01rY0tuMkNSQ2ZocE0wSHorK0pXblpqUkhKTFVwb2RMb1Z1ZUt1WmM2VmcwQVZFTk93c0ZHb0RGK2xTUk5TUXlYVzlGMi9oLzkya2dXWWtJNSIKIjQzME5iTXA4VDNUOWJiSEI2RnlDay83UWdIWFdiV055OWlSb2xJUXNEU3JkMjFrNDVEUkprdm40NFNzR1pMYll2emlQdk5paEZiem9qSXZvZnJKWUJNTTNvbU0yR21MMTBvK1k2S0xDVmk2TUJLS1pIYzlvMTJZSWJubWxqbHVoeVU2NG1zQkRwTmlSQ2h2dmlDSzhJNTRmOVZLU2QzTFB4QVUvaExMTkRENWF2VTQxdHNsbXpjNnUrd1JxQjBBbzBKV0x6TEJIIgoiR3JGNXZ3L1lzYzMrK1liTGtOYWY1WVJXY2NUckRnd1dBZTFjTlVpc2ROSWhNR1Y5N0ppS0lzenFveVNzVUw3UWFJMkZBR3pnTkRqdXg0UmM5YXc5T2xFWjBFODY0YUFlQ3htYTZtQjRBOVNZOHRKdktNZzJ1SFcyS0hOSHdBRmJJam8wRzRWNTA3NU9wOWQrRlNTZlpHWDkrSk5Gcm1WNXVZWWRZYUdscTA5MG5KMjJVL0ZsTnZaZVNQUFl4MXp2aTczTjJkZysiCiJka0NtTDI0ZEt2b0RBWGw4c3c5cS9ITHlqbVdTRE1uc1hCbktsdm5xeXBDVE9EMDRuaGhFUDVUQ2tPNlAyRElUWlJNYld5VnVQcHZBZlUvWTZSVFBVUDlYSXVucUduMllidW1MNitWTHpvUUVialg0aGJXc0NoRTdvQVpMeVJPaEdaZ3E2bHNDZ1Fvc2hWYXBQRjNNdnVnSDQ5M2RzRUJKUWlOUm54RTRzRU9YUndGUWFtaFpCMUl6d0VDcjZ5eW81OENPdnIvZSIKInFuSTFESUtYdEhqeVVVNVpPdnUwTVdRalFIcmhtZGtJTFFuNDBseklaeTEvZHBNbE4xQWxiZElRZ284bDJUL0JNd1hYcFRHZ1ErMmIyR3NXY0J0TUlzSnBxNTlaVlJ3d1daaVlxQ1JkZnp1R1RyRlZ4aHJOZjFEYW5pUDk0MURvVm84dGNReHpybDlHK0l1UzBCaElzZjVwS1JKYUVJNm0zVHVJYkE1NHI5RFE4UWxObzA2b1pEbmJtYmdkVm1XdmdSUVpyWm12IgoiaEpBZG9IL2NkYkdJaDBZQ1gwenZ5Uldod0pWTE5EOURJZzd1SWRRK29MYVZ1aUVRUEJCTU5EVmdFU1p2N3I3NlJkYm5kL3psOVFyeWgzZTJ0TmhySnhhdkhXNzExVnUrMDRXY3dtVGh5WDlsbld3SlJpWG9UTkt4YTdVQVF2b0UvWWttalRmM1E3Tkd3SUhYcm1MYUkvaFhOWlFWQ3BFaVBhY29sTzFRNWZld2trbTdIVnFIVmhVQmFma1dzdjNLWkZvRENZbDUiCiIxaGtsSjdlSWI3RTFZM1NGNG56bkNqR1A5RDIvT1pWMUNrMlBzRGRFKzZ5bUhNOTJYaUh3cnBzMmEvYk44a0N5QWtxdWJZRHA3TEQxcXNSWDVzYjE3MUFSMEtFY1JFdmtTVmdsaU1XczE5TEI5K3V3all2eUxjQ25kRHhaVWNYMGdJV0VkalRrT2lQeTBhWjc0d3M4R3AzV29INVltQkdERktxS0xwQjg4UWRFTXpxd1c0SlQyK2lJaFF2L1g5aExmYWtaSk41byIKInNoQ25NWHpwcXhaUGNqWDNmODQzdUsreVRxNVlaWlRIcU1SSWNnZXoyOG53WjArVGhBeE16ZXU3a2NhWU4vSjZTSkZNRU8rbFNpUmlQWjdTTk1DME1ISlh3a0FRMzVBa0d1V3VlSjNzWjIzL2RtR3FKUnJDMVc1V3hSK3pSOXBJKzQ0RkxvT2ttVFE1QURxSFpBZkJ3OGtMUkRZODAzcDdWWkZGRlhOaUpBV20xak5YeEIwelJEeUVWRm1hSGRHSlFESHJoRDNuIgoiL3lYdU5UV29LaFBValdPRU9nY3JKNllaeE9CQkdRVStuWVc1SUhHYUdzTkpiL3pwR1hxUjRMNkJjNU52NDZJbnMreERsNjNhV2twNVNQWWVya2o2bndtR0VlekVhZWxoTWRTYk9PL0ZqZGRNUnVpeWtTd0NEdVljUHZGa1ljV1lRYXU1a1EzUFNZVml0N0JsL3hoMUh5M0dDcGtJRGFrM09zam5TSFRib0kxMGEwM1BkT3NBVjVwdUozNmRqNTlWZ0tMWGwzS2EiCiJRVkFHYmV5Umg0eGZLMlFLa2ZhTTdNck5reVhwNWdUbytnMWN6dXlReVdJNk1HdVlJTkxSNUp3RFdEdlU2elFHQVJLMXZSZlcxYlFYODNpem15c0tqbkQvdXlFZVRPcm9VNVhlSWpxL1FkZXEzUzJwVWVXaHlxZW4vUWZCY0kxVWpUdmNNZGxJaGx1Vk5NY0h1WERuL2doSng3bnNWTW9YSHNQMmJhbkJNWi9zQU55K0ZHSWo3RTlWai9vYUg3WkxzZ0poTVc3TiIKInF5VSt3RDh4dXB4YTZFSXVhdWVxQTFEQVNVNWZ6QndDcGcvNm9FK0ltSkhHOERzMjJjdWhMRWtQMkNldkttOWdYUXZFdDVWU1hjZ3NvbWdZTTBFeWlMcGdpZEZZbWhobzR3dUtBODdIRVZsdWtPQ0VMdzZ6NktXVHBZTDBjaklKTG9NSFlWU2ozaUJ1dTVYejl6WkVwTmFLaE5OeGdGK0VKSGRuQWJvL0xYRWZ2OG1UYVlWTkJmZ0N0cXVLZXNsWklHbXBCVU01IgoiYTkwUWhORXE2VXNkYSthM1prVGNQUG9DRWpjQmE2ZzkxS1paREliTzE2NUdWYmRKaVNHWHo5TmdtckVFLyswN1ZnOFR0WHZNTW9GNEFGN1YvMnV3UGhsVm1CT080K0VzWFJoQ1R4YlZvRnBpVW5qdzVHMklaUDdpRGw0aE80RmdjVzNLZUIrbUVuR2RwaG1wOTExamY2MS8vTXo2UStWc1hCQmNOeFZHM2xrMVUvY1BoUkp3VXdnREtXRFYwVFJ2NUwrWWRvbkQiCiJISkgxc255ZDlCVTFIdkJoYWxZK1pzRWhSNk5zTWFPTnp3WmwxcEtZTjRpVW5lWGdlalcxNTBVM2RjRlZDWmkyeWhMNVI2b1huYWUzN3VEMFAwdDg0aDQxRjhjU214VWs2SU1nNkR1QkxIZVVTb2NDejBhRmF6aENLcnNwNE5rRHdxK2lFa1BUUGxSUEkzK3pPa2ZabVRNQzdUY0tUbkxYQjcrWDN4cTluMXgwVGRNMU5aeUdqaHVQOWYwb2ZFTnZ3RFZFdVpmQSIKInpURjVOVC83MHlPZTU5N0RORThCUjRiU21EZ04zVjJ0elFwTDNiNllTQVFNWStJQmhDaEcraDRMMUpZQ0hzc3BndUpTdVZScGZLRmdwdkVLSVJhUW5GMDlhczNteFBrU2g3a2xaZTFydGx2K1hZR2Z1SFpiTWpzZTFxWGVvdVdJNkV6NUpnTjVtQkpUY3FFUDZHVjU3SXZxMkUvUXVRbjN2WXJJR05rMEQwMHdpOFhmVmZERllsMkFmZVVpZEZOajFjTVFMS3hJIgoiTVpnaDd0emJUYTEwUVQzaitMTTdRSEJJTWdXWFhYc2JBRUtiZXpabURPNnowOFEwT0sxbk9ON1FPdmtMNWR4ZC90UGtHZG9yZWpTd3lGTTZXMFRuTzhmejUzQ0pmdFZNL1RqRmR1bjNQcm9mTmI1VXZHRjVTQ25ENVRZcmJFS1BhK0tyOWtHWGhHd3lBSDRWKzlmVGZiTVh0RFhsbTVuOWJTQ0R1K25odEkzclJpR0pxSFFEaHpteE95NktRN0QvZitBa2xLVysiCiJFekJvRGFKREpjTEpZYmVJOTVUQUJ2VUtkVFdkTjd1SzBWQ0hjUHMxSEJqK1lMbDVyUmRCUXEwTjBiVGtQSzd2Z2ExVmMzOFdrdS82Y0h4d1BReHJhTnBoRG53V2F5L2xkeU93d2NVQzZkVXNNVEVvNmhweVErSUdiNTg3cmlSV1ZWSEF2cGJmVG9yQi9FdEc1ZitjeW15RTRJcXU0NjAxSDVCNGNTckJ0cEFJM25JL0ZyR0pqQ0p6aVg3OHNHU015U0RaNkh6bCIKInpYK2R5d3ZCVmdHUm9qdGNPWjBFWjdCOTJXdlpNMkdBeGlUVjJ6LzZ1bXdFYlJ6Wjllam5lK2pQV1F1cUtKMVFJVHdxaDBaRmNXNGxkZVUzMzFnNjFZZXZ2NGhiaXpMaC96YzdkckpkRWpEWGRsZ200Nzgwb2ZQWjNxWFBoSzd6NnFJdnJHVnlXa2srR2h0b3AybGgyR2pSaE1oM0hHemtmNWhiUG9BekZhVFFtMVdjMmZxUzdKWUNuVjdTNlkzZFU0dEd2SWsxIgoidzFqL2VIVnhnR2dOTGsrbGxTbTZFQTA5aEI2WDNVdHpxbjBXbVIwdXFXMEdWNzZSVG92RGFRRm1EYW1lVEZSWEdGUkVkc0tsNHAvdG1Pa0VjQlp1VGZzditmMmNjNHR4aFlqdlRYWEJja1RJT0VyN0ExbHc3ZlBsRVVvMERmYjkwWmx6SmI3bG1FbHhRWTYvM3M0bFBkVktrakc5MXlaczZEMUpibXBHb1NLeUlrMkNKcURWZWpWOGo0M3AreTVZa3FTUFlpZHciCiJhR3VMQ2VVdXdvdTdPYmNLSzF4MSsxRjdiUnNzV2ZISzIyaDdEd08rcXVoTjBrWGw0cC9uYWJmUE1Cc2FHK2ZiNnE4ZHlka2oxRTdieS95S3BPMEdLa3NOb2s4K0Q2dmVHenRKaThieTFXRGJpU0krMXMremw3a0NtbWM5Z0tweDI2NnZ6cFhneFZGVnZHRUlRZUo4MExTcW1nenF2N244ejAxaHltUk90MWFXNXdLK2JLY0UzNjkySGJZbFRwSHpjZmU2MFdBYyIKInVYM00zbkI4V2d4WG5BRHl3aUQxaGZyZTlSWVRZRXA3U1lDVUU4QjFqK2htcmx3Q09wSGZESEQ3QjFETk8xbmY0c3NTcW1BUzR0QlpMRmRKanRQdFhXbmVZU3E5YjA3a1FDWUIyTFVxcWQxVE5WUG9rdG5adW9KeU5UbGQrbGJ0UGlQWjFrU25uVWgzQkVlVHNNZkdDckhSNUVXTS9iNTkyS2ttZllQVVU5MS9HcEVtbE02NnkrazJTUXdkMk91YmtWRG00QTNWIgoiQkRJZ1hDa3FLUngrRG83eitJVElOTFdRaG5QVVB2aHZiTnFUaEVKZHZVcCtKaTVpLzdFRUdELzFkcnE5KzNTd28rS1F2VzlIMjFYOHR0a1A1eFZaS3hVdGN2SmpVaVlyRzBtRzV2MDlXZmN6bWZtLzBFcTQwT1ROdEhOMExmdzhaZTBCZjBIRkpSRHhGUVJNZ0VhNEpjVWwrc2pmT2FGSEJ6NDJJcFFlTWV2anY1eXBQNGZOclRQV2VQNXNPRFpNSjRwMG5XOEUiCiJtOEUvZjQ5Q3FUS3FXTzllUk81SXRkbzY5N25QUXB0T0FqRjZkZy80bCtONkI1b2NlY0dlaFE1cHVRbHJRTHZqcHlvMnhRYkppUlBmZGh6T3B1VzJnQVNJM3dlbFByb2xDQ0FpRzRsWGFWR09qdkpPS1dxemdFanF1d3ZWdlA0SVI5MlRwQnkxWmRWRUNqNTlWemdpSGloSFRuUXpnVnhpYUQvTEJYSHlSeVdSTjZaczVoUXpGbEdXU2xTQjd3MTdtQWNPM1l3TyIKIlFBV05XNjdQYmpML0F1U0pZOVdaU01DMzJLeHBSbktBVk13N1VNd2ZwSVlUbXFIaEhqNXkzbm9QcVZtcGNKTlM3RjQ1NXdMTldTc0FTK0tRVmY3TCs2Z1U4TksvNUhLb2xRY3Fhb29ucFBENU1JbjlNaUlTamdYbXBBT1FzVG5Xc0JmbnNVdFNsZEJpTlprNUxUMUV6UjhxbW81QlBDMWNyMUsxRUh3ZVN6TkJkblY0QUM4dnBXMVJLWE54WXJTcWRybnJEQ0pBIgoiNWI2UWx6Q3JwTk9ZYnd0Sjl6Rm5WbGpsTTdUbjhQWWFHaC9QTE56UUJiRlJGZWZRbEJid3phTmdUOWRCWmVVeHFCckx5ekNtVDRHT2xQdVJiL2R0Z2hTMXlLSkR0MVBOVkdMVlZRQVViREhCZkVJblBINU9VZ29NU0RMV3Z4NHNHS0tqblZBS1hoYUJUWkhrc1dzMmU4K0c4ek00d2FmME8yNHRuc0JjUitOZmxuMWc2M3BzZ1IwZldXajNxYS84dEY2cFVHOEciCiJVZXdDSXAxWWFROWhpNEQrMXl6U0ZaVXI4VysraXZkZlloOE5ZOXUySTJOcnJacmViZmE5ZkFLQTZ6cEVUMVZGZVpkMkZEQkphOHZlbzNhNjFVaUY1cER4VTJ2VWlMbTU1V2JZYzQ2RUEyckxZYkFvMWVOK1BBR1FSSUN3dFg5dWltTGJpV1NBdXhHOEFPVkZrYkxJV25sT0pWcE5yQmxkanF4RTUzU3pQQXJTZnZLY1MxR0djTWgzTU11cUNDOW9qSnlobHlmSiIKIlZpdGpIcEhVSy94MHJnaVJ1TDYzaUVhQXJaYWU0MStWVytpZXlnTDZaNUZKVm95SzFJamRQczVCcU9lRWY1N0RGK3l3S2JSTThqM0JjV2EzbDY4TFhIWGRBYmdsSExhTjArc2N3cTZ1NTRraEtWVnYyOHFab0xuT2dvemdsLzcvcHF1THBzdGg1UFJXc21kekViZjliWDhGaVY4QTNZSDRqM0lyd0QrdlRTYXA4YTZNOEtpc09zMmZyOW82SVZKN3dVQXgxcWJTIgoiamhieFV3dGc1cnZHVVlLMGc1M3JmQkxXOHd2SzRiSUcvS0hEeHJVWlNLaGFxOG11ZlkzNk04c3RJalpxZm9YTjg3alJvTkJ1Y2pWK3dYSlFKempJTHBsUlVwb1ptamE2NDRzeTlDbDJVcDNzemhYYjhwQmJIampRZUU4UE5zU1dUaGxwemtYekZKOWNibk5Kc2hOSGZwWHJoSDBabk82bzBVVkE1UlQ1REIwcThWSm40UkJwdkMxZHNnTDIrVU0vcThIOTc4UTUiCiJkSWQ2OGRqalAyMUJYRlBhcWdyVkovelZvZTZQeVhnOUhhM1hpQXdPM1N0YmRNN3VvMlhEZTZ2UkNTYzJsVUY4dW4rbkdnbGVSSjlWbXFkWXpoa3RKTUVFUjVBTmtmSzJrWGFENUp1WkxOYXc1QzE3aUZiczJvS203QnAzRnZVMEN6cHB4WU9OK0EwcHlPTXFxVVRIYjRBWWoxd2JVTllKUzdWbHhtb3BjUVkzOHc2UEUrMFR0WXhTcTV3Q2E0T2tjTDdKVGxsYiIKIktNNkJSVEl0STUxUGZ4ZFM5UlVZRGwzcnplTC82bnlqNDF4Y1hFYTdjZDRlMVY1T2tqZEl4dGJFUW81RFRlYUhnbWh4M29lTUttdXJLVUp1SmpnbVJWQkdWWWpTWU9hMG5icUFMQnZYMktUS0dUVzBhS3E4Ry9UOUpGUTduVmk1MXQveVU5SEFUSmtMcmhEU0hZSDR4YmhaYWxpYmdtZFlEMmhXQTA3YkpKVzRyV1dhenpLUWVaTnZWeVF6N2xrTzhjeS8xODl5IgoibGp4NC91N2h2aWE1cEJQVnRjZVVWTWNrV3NhUHN5aEhDQXd6OUdFSURJUXFxUmxUUDQ4N1JwVUpHdUU0OTN6QTMzeUVtd2M1SlRTajlMVGJobzgrZEpxQ1ZFSGhqZmNpRnI3dHkxRW5mQkZWVzJoTVM4anNadFhhQStxc3hHOUdvOXFWMG8zRDhaRk5GNmdsWFRjbjZKT25Ra3AzTng3V1ovVjF2UUJNVGFMSkFVcUZqQzNtamR4aEtoUGZrOFJhZ3FSZVFMMGUiCiJrQkRmS0VFWFlMQmt0Zk4rdXVHaVBzQjlEajZ3dDVLYU1jcjJScmxHUWhNdWxhbVlIVTFRaEx5eGZURWRtZC9ZT04rTGV3K3JxcGFmOHRTQ2k1alc0VGdlYTdrMUhMQjFhNktSeWR2QWI1bDJSQ2ZRejBoaFJCaDFFSEJiQzhDaEF5S0ZKdUJ0RHRxRE9HOUhPaGFPODZyc25wWGxaR0lLN0RubnBnMUM3T3BpVzdEQ3p5NEdYVVFrR3VXcTBTOTI1K1VTK3VaWSIKIk5KcDB1RFovMk5aNFNHOUNYVXdwTmZxak8yMFpLNFNhUVFiZHhWRHBZUjVKaHdBVE4yeEI2SCtRZ2hzam1kamtKMEZCbUZvV0hUaS94RFFvR0xrMFVnY0U1SnA5blFBUThpSGNZOVR2MjBDNElQYU9DWnhDN1U1eU12VFBlcHBia2FhdVIrQnNpOVZjS2d1RHdyblZFMVplNzdkK2JHYzBvS1RpNW5nNHh0RWJEaWNkZ3hjNFVBa0tKVytSQm9WbC9IWUxyRDZ1IgoiWVhZUUUzMEtiTUFmcDNLSjZUcTYyelZLK0haQnlqemdLUVV0TE9Mc3Z1UWNsWmdyTEJuaEozelQxZkc3Z2JEZ1NUSHJPdm5mREdPQm1vQ0twNTZPUzBKZ1hka1JWVWNEVFFnL1BiaGViRDY1engwR3NUZ3Yra08vMHZtUmlSL3pXM0R6ZHZMUDJPejJGWDJuNmhFa0hXNmRNS0JKTXR4UzFZUVYxeHBpM3oyWHdCRVkzVlVkUlRjZEIvRHRmeHZVdVFGYzNaWVIiCiJ1T0U2V1RVelFOdnVkNjRaU2UzRUpLbnZDRlByNlpXWlNzcys1OG5WbUpQRHM4ZDUvMzRjanJUenN1bUNadUNOYzlwWnMvSXFadTNqUHQyejJDdnFyTDBnc29OcXYxV0tMVDlmaEhjbHlwamM5OFdyQmdvRUVER2UvY3Y2YlV3WFJjbVBoVndTY0tzOHdaUDhWNDYrcVdVb0VJU1IrMjd3OVVVSUZUMTJvcCtGdW1MOHN6eHZuQlBsM0FOTjdhVTFBOC84cGpVYiIKIlYrdXpLcDN3NW5Id1BUU3JLQzdEaGRLWU1UUkFrMGZpSU9tM0Exa0p2QytQV2pRSEZ3dUVOZVFHMjlORklvYzNuN3ZHNjZEbzNpTXhNOG9zcGJFaHhiWUZLV2E2UERoZndTY2trMndkRHoycDVsUkozQnh1ZmJjSjZRQUplaTZNeFl5dGIyTU9MKzRKRFNkSlJYbG9zM3NqQnJWb3BGWHNvMTR2aWx0cVd1eHRYK0FtblYzWjBmeVlYK21pTlg3dkxLN2lFTlhWIgoicEFNZ2l6U0lvem5RYkVnaWZxMEdQZzNYYVU0ZWEya1pzRDltcE14MWVUUjNpNGF1T2NqV0VMMjhqZEtrRUY3eTMxWXZjeERnNi8vb2M5MkEwWUNJREtyQnJUQU1lcE0rSDhzcWUyZUp3THlRcVBVZDM0a2wwNHN0c2F3L3ZvQWt3Sk9iMDAyL25xNkEvTFN4UDNESXFteFdqS2h0Y1pmUlh6MVBGMXpseFVVaVVXY0FqWndPYzhmemxKRDljdFJTM3VLMmhINEQiCiJvTStMVXVRN05QMU14ZHJEVHdkeS80UVdrc3pMMXVzS0IzVUkrMmsyUjNGQk0wa3pRUHdBRG5ubDlGZHZLSmJWMkJPWCszMW5XQytjMUtmVlZMRmk5K1EzZmliVGh1TjlrUzJMQmc0dHA4YXBFUFdqdXZUWnAxYVZaTUp5b2NTcHRQSnpZRk9JVTlpZUtjNWo3U091U0g5Zi9PNFQ5dEZLNlZRSW5aTzhTdWl0eFkvMEdTRkVqVVVwZCtxeTByN25IQ2pSRmJzOSIKImVnRlROZGVYTTBXSlZRZnRUdEFoVHh0dlpEdnV6QnhiN25iV3d3bEs0NHBwQy96a2pQRWg1UlpNa3BEVG04L0R3NkI1T3VqSWJtNWw1dEdrSmNlS2ZIVThReldYY0pjbjJrTHR3UkNKMmRnZlU3Yko1TGl3eUxsWHdUUXY4dTV1NkNBbzVEK2twZE13WUVwdTNjRm5tSnlhOEJDZm4vWU15K3IvcTNseEI4OVduV0VZcXVuZFY4MVVIMFI4bTJ3M1pOZzdVR1BwIgoiTW03V3FBWHJmaW8vcjhvQzlZcmVYVGFHSGJjMWVtY1g4R0YzcnFjaTJYb1NFY04vSFJBTHZjZEJRMitjVHdhdVFXdEJMaTBSR25kSDRIL1BKcStMTHBwRVI0UzRXZVRvU3pwdXE4ek1YWmpqdDF5N0k0aEh6WWt0eFdyRzFBRng4TDJRSUpXZTFIUlh2UDVpV3Qyb2VPRyt2RnpneHZVTW4vWmV3cGYzMDY5czV1RFJNVis1U2lhOE85ditKZnM4UXVOVG1tRDIiCiJoNEtVa1p2STI4d09wK3BsOUdCSnZoUk0xUW0wRG9yTUY1cHE0RksxdU5PN0REOEFiZlhmV29Kczc1bTU2MEloTk9FalVQRC9uM3VrTldiOHNKWXkrcDdXSG1BbXMyaVRnU2JBYUJMa2M4UGtGYXh1QjJkT3ZNNU5zL2c4bVRXQi94cWdPL2dUbEFBWkRsZldtTThrZnNxblg2aUc1VXZKWkV3b0cvRzhzTDBwNTNCOWhKdWpVU01zQVEyME5QN2tXR2U2clhiSiIKImw4TUZraFJGRm5ha1lPeVF3K041UExsRmxGNk9XSTFjY1BUOUdwSEt1aGZ4NEhIdUNFOEFNeTN5SExmNW1BWTlFNVhzeGJSVXVtRHUyS2tGVmdSaTVud2tRLzlaaXpKNkpyclpRNXFHdk5LWFd0R3ZlcnR5aTBjUndtaTZjYnZLeVluTXcyVTRIVGVFZFROOC9wSXB4OElVcnZrVy9kajdUcHRsbTNQVmxnWWdDRzBIL0dUQlhmdDEydW5rYnZ6UjEzQWRjVXdoIgoiT3g2dUQrNXRXTjNyNDJaQ0lHaTNSeVVodTQ4MXVzNktmV2k1QXFGTkM3TGZoaHZiMkFlTW51SHJkenFVU012cHVRL2JqcHdjcmZ6ejZ5R2U1azg5YUVnOVNIVkRmeHMvbHF5UlI1ckh5YjVmUm1KV1RvZFNIZnVJVTBkWE5XSlBZMSs5U2xsZ3hXZ1g1Rmtra2ZpSW9lZUxOOWovYStZY1B3WDVYWk1TTFBZZFJJRVcxbGVWT0RkQzVjWTNNWkQ1Z3lQakVjQ0UiCiJ1bSs2UDd3VDd1dVRnZk9sZ3k1TngzTS9ZT1RlbjJud3hpYWhhY0Voc3BINVZBeTBSeWNNZHh6L2IxYm9leWJ2c1lnRFdyVElZUXBYWXllM1hKWHM1cG9vY2pWRUF5V1NuS1Y3NlNRZmNycHZERlFVM3lIOXlwN2ZPZTlHTmhKd2pJTTNvUmNsVjhnaWoyWFNqcVlkRmJZWFJrYll5YUE1Y3ZkZzZPMFppdlpzaFhaeVJiN1RaSWI4bUQvRUtnRXphVkFTQ0ZlOSIKIjdNUXIyZU5vQ0NPQ1BBWU1ueFNrSHBuM2tDK3diMUpheDM2ZHdJQitVNWNHdkpWV21FeUNLWmdPa24wZXYzMXg1SmJkV1B6VS8xdkhKOE4wbGNOTk00RVBvdHZzenNYMEdPOW1sSnIybDZJNlRHa3BTL3dUYlloR3dTOGxna0diQWs4dVNsQWhNQnRWNFpQd2lkckdoL29IS2hGcG92WUx2MEtKb2pBUzNSSUlJbzhZVUcrL2x2OXNlTDNZa3RKTjMyc2tlQVByIgoiVjE2QWcyNDNpanI3bno0a2JBRXhrREtNNWl1NktobmNCMlR1ZnRLYUF6ZDA3dUd0VUlTcHdNc0NYeGtmcloyY3NmdnVMRVA3TTNWK2d0OGZaMG9KajB6aGRxRnY0TDZ1ODdFY0N6bVlSZk9SQndnR3ZrZVVLcEJyOEJabWgybU81ZzFuNlFBR3o4SUFGSzhSRWI4SzQreXcrNS9pTjYrc0c2WWNyWWNxSGN3T2lPSmcyRVMvOENqclZjOERHZmp1WHJBMWVZOHgiCiJQdEc1TjJpSmNaZmxNRHg3RnRFZFFrdWczMWZ0OTJvR29DZXorRWNVNU1NbTB4OUZDLzIrb3gzcWRONjlyRnRTSlY2aklLWDUzbUlpaGU4STlwSGVBOGZ4MjNWUlNCeEhkRUpveklCQVRYcHVzZmxyRlhWRnNiVldreU9Eb04xTGdnYWQzZW5mcTc3M2pwREFUdjd0aU5Vb2FVTklpNGVSWExTbms1RHQ0MzhPN0t5OStmTkUrOUtOWXdXWDh2U1dEVlJIV2dwMiIKIkI4eUVaN01FdndMSExabE5JaTh4RFBzS1BEdElSSWVaY0szWXZvdWIrTGRZTlNmakVXWDV0dStXVE5DaE45SDkyTlRvQVNwSXNTZzg4cFNSaEp3RXZ3L3dYalZsNHQyOWwzakR3Zjd6S3ZkSktEdFpvZTJEYm9mRGc1cDV5ZEJVeDRtbjZjS05JK2VNckRpZTZWbUI2SWVMeWxGQUlqS3Jjb3gwVFc4U0JJYlhwR3ZsTU82VGdrUWg1V05jT2ZIZzY5b1BLQVIzIgoiRXlJcStOeGVrTFdPNWxMM1BSM2U4QWRaV2U3dDlvWGxYWnFxRFp4bUw2NzJrOVNhUUd2WXhCVjRDTFR3V0xJNDZMbnBZNzNBTFpoTk5XRW5CeWcxck5jZ3o1QUJJd2QrYWdzV2xvTVlFYmtEMWl2bTJCelIzR0tUYW1ibThoeVF2L1l4VGI5N1VMZWxGV2g3V2dQaTZncjIxQlZOaXFhOGNPbTBmM1YxckdBNHFoSGVyT0FBbmlmQWc3TUo4eGt5eGNoY1BtTzkiCiJFSUZjelA1VytLUDgySlZRcGtEUzZ1RnpQT2w1TEtkamlqSGJzWE93UjI4c0xLbnNXeVc3L0RTWlhzMFN6SVdJVFRKc2J4K2NIQzVqYlloSExDOUhQOWtNOEFRR2lpQ01kZW1tS1RKcmpDRTQwd3FpZmFONUhBL1dMRTljS3RFWEh3Tk4wL01xZDVFYkRzNnJmdVdsV2R6MG5uTWtLUWZXb0dDYjdSandPL3ZmUzcrajJFSkY0c0dyazVGbzJuYUw0Z3ZJbktJdCIKImJNelRxeFMyeXNObFNEVDc0Z01kcHBUYy9SNy9YV2ZZVS9iWC9KVDlUL0dhTm5xa2QrditJa0RKZXREUzNPd2Juc00yNTUzSWtoTlN6azNIai83TldiV01LQmRrL3czK1kxYmErbjNGa29idE9FMVNaQWcwejVZa05NbVVpWmZBc0I5NHQxVUF3NlUrL0trTmNnYjl1cGVpb3hJMXFFWVJRUUJNZ3pRdUM5dy9FaEpwaFBkQWt1T0NzYXJSNGlGdEhaSFR4bGNBIgoiczFjeTBHREtBSDQ5b3hTQXN2SFlWMzBMck1hc1VLOFhmeEUzczY4RmZ3ajZSTWRNNmJXVU9FNjUraVJsOHBUWHl3SklJRFpURlU1WHZBQ1VOMGRQcDVkbmVqVTFUN1JHVTQzYmhnYXhNOWpkTHlyWGEyaCt1czhPQkYzODJ0eWxCUlN1VUNyaUZMQVFuVVJ6elU5dG43bXpIVkFrWWZMQXlVQmxocktJaVRaTWNTVC9TbTltc3RNOHRPaU5iRVZoWElsZUpodDgiCiIwQVZlM0RWaGRUWlBCaHRSVmtwK3Q0YmJrSWkxbW9qdVN0OXZXaEVxS2k2RFlvZXFQVm5lN3huTi82M2plNm83SHE3bTRsKzRXekh3T3pKK1A5K2RaQ2h1U3J0QnZhb3F1aHR2RlFjaGp3NlJXWjJQdFF4MDdNb2wzaWtGQkhwWkNQY1o2ckJLK29vdzBTM0tBKzZsVGUyNS9DZ1J5YTUxc3JmYlRKblRIVmo5dGpNazk4RmRKMUxnNDh4QVh3MGFHMXo2TzFzNiIKImt3UWxMbG9tZzA4bmJhelFHenJJTEZYQVZmSlg0MG5SajRuaW8rdzJQVTdTMnFmVVM4aGVEbEcvWWxQcS9qQ2dabHBmU21RanZ2MllzVXR3Nzd4dllDanlHTldQMWhHSlFkOG9NQXJtb2NwRmw0SWlBelNaL2Q0SDFMK1RVNlVvLzMwcGhTem5TZ3dKZkVUVkxuVUtZT0srTjFqSmFXR3JONEpzd1VYc2VnTHdQYzBnak5BWStsOGJpak9SeTgxZ3c5QklZSk9BIgoiUnpIOU45Zjk4b29HZjNhYkQxYXVEK2JReGZ0QjhQeHlUYlVGVm9SczlwcGRwdDhRV2FReGdieUY1enlRZVZOZXpkVWY3bFhRR0ZHL0kzU2tFUllZd1d5Vkp1WFhVSmRmOEpNK2VINHQzcXRKNWdNdWY4TkJwN0h3a2NPUnBNcW9LU3ordVNOS0hYaXRBbjNld21PQ1B3dmI5S2tjUWJsQkhpWkpOV09ocXNrSUM3NG0vaHNtdHhkQVM3MFc1RkJWLzNGZkIvOHAiCiJ3d1puWEFqNWZGUHNoaG95NU8rTVUrcGFweTU0SFdUMGlxN2lpUkRzYXdkWDQvRy9GczdXTnZJMy9zRnBTVU1POFM2UFFuWXZweGNxZFFuTGRaZDliTFlmdnJxbHU3OG12ZGF3dXlxbDdXSXA3dXlSbkFKQzVyNGxid2wxNmV6aHhBOHFJeG1JNnVIVUZZSkpDNlB4T1QyODg2bTZTQzJIUWdTK0c2bzRQVVNFVFE0blYxai8rUXhzVWRpY0ljSzNtcHBDVU90YiIKImJSUXdxK29sRXJxMUY4UVRzU1ZtdUM5Rjl2VHoxNFdWaDZSQ2Q1c3dEMkIvaXl2SzNXbWgxZzJOaTByQ2x3bkhzMU5SK0wrK3ZZL1d6V3VJblE1OGVnVXZrY2VpUmR1UTF1NVRuZGk0UXdBVytJTkV2TGhPa1RUTGt2OWtpb1VZUGFtR3luNW8wYWM0TDQ3ZTAvWSt4Z0VsdGVUa0F1S2dIenpEK3lqQWd2dWFuR1lJSEdld0RDNFJLVDAzaWJYQTcyaHFHVkhPIgoiNEJoSVRDMzlUMUMyaGZhb0sxai9obkNudzNGUWxndzRRMUNDc3A1L0hHY2hBL0IwTjJvbmVxWmg2UVdBNVFKM2FqaEVGa3I1UmVEMnNNRzJvUXBiS3g2WkxjdGFYYkRJTzFLRU40YjV3azdjZE5TV3ZENkRRb2toKzJZbEN4eWFQeG1BRy90aUF0YzVtRlFWazdZZXFiOUJxUlhCeFNjNGlDcUwyUnhsb2xGa1oyMjVpUXg2cERUbEJSa0FsMTJsMzI4emNwRisiCiJ2bnVaeExqRW1wdnlQVWVyMUhJdUhZd1ZMb0VjUXFuN1ZVSE04UlhwTHkzZ2hQa1k1YnNGZ0wzMFIrVEJ6WlVUSU9NbHl0M3FSWHBuNU9uM25GNFNWN3NJU1E0ZkZhRDBnRnhVR3h3T0tobDFXYnVKSmFBeEF3R1JXeGRJdUdkek5hNDFFZ3FMTG0zOWpXWjErZFo4LzdBWnRiNjBjamNaOGphOEJnQ0tPV2s1WTltRk1IbWg1MmZSREMyYXRYSE9jV0xOTGJRZCIKImM4NHlnbUhqSjFsRjJwZ3hLV09KRXBFSTFsckh1d1ZneERDUFpyQVc0clpUSnc3RGFQUjAzSDd1UElBemdRcXN1RFNpSFB4Q2I3cW1QZTlKb0FoSGY2d3Y1M2ZvL3lwTm45Zk8yME9HUGE3WDduU0tYODdzOVFNSnR3YWJIWCtoaUk0WmVtM0NCdmVLc2ZWLzNCRmtIRFpRdE9Ga3RkaUZDYVVHekdEZEhLVFFqSDNnaTA3UHpNaVpMMlo3TkVrTlEyTFlYVHduIgoiSS9HVkI2NURLTlRQbFdheWZsNHpaeThuT011RlFVeUpBcG9pNVRQdXhKbHdnWjJUdkM1MkJCUjdZSVNwQk44a1c5TE5QblordGVSNXNkbEFnUVIwTkdqTXlrYXZKT2tkeVMwaitRbEhqSktUS21VMk55a28wekVhcmhPNkNDNVlhTk1wcHFlbHYwTHNSRlhkZnJqVmpmQnRSTjBzTDdMcDd0OG42UC9Pb3RCdTE0eG1CVkx2ZlB0cGVpQnFFeWZZZlhqc3R0bUkiCiJYZi9OM0FKSC8rTExieUh3UXlycGZhMld2aW9FZS9xUWRuY2hvclJNc212dGV4VUNRRWMvMVJ2OTFiOVdVcThscXNXZ0RhYmxocmFSSm9kVXBzNmxUOFprWjZ4MDBUbkVPb1JodmlvNDg2WCt3Q3hMODk1YWhZRTdETjk2cnU3cnVpbTYxYW1JRTQ2VHNscTV0RkF3TC9SUlkxUUVYT0Q2eGQrWmVKV0ZwVFQvc1M3UWxzUzRjcXdnVVZ1NGppemxGaFo3RUJiayIKIkN0MzdDSmRtbW1kSnJqa2lPMmFYMDY5aGZLNkovUE95Uk9rbmJ2QnhOV3BFWXNnbWluZ2hKdHBxektuc2xFTFNDeExCOWpETUZJaG9rUlA3Z01ISnhGWS9GYXg0bDdTemZLbk51V082Z21RRE1obUFqblBURHNuNDhvNEZQU01SVEV6MnpKbnRKRVMzZ0huTklYRG1ScytDTU93MUQ2UWlFUi9TYXE1RmtFN2pKc2s4dDVDNkwvVVZ1c01KOU1mTHd3WkhhaVBaIgoiRk5Na2NVMExvSGM0TDZBNXFiQUs4UUQxM0Q2cW8vYnd5bDRXVkczVTJ2aEZ3Q1VOcExGd0lEa0tDUmJUNWQzaittU2RZVlJTVUNBWUdDejRUYlBRUGZHNTRTVVl1Z255d0dwSUpOUGQrTWg5eW1ROXRkeHUvSkpnbXlaZXdaQ3ZGUzRjSFhTc3lDalBkQlpXbzZQT3h6enBMenZTWTA4Q2FQK1ZGanhiMVUyaGY3bytmRlBGVjNmQkpIZ2h5MHJlVmpqaTNnd2oiCiJ5Q2dyYjYrVUtEcGFDNE5aUG1COUg4Ym1vbDFaTURvM21OcTFVT1JPLy9yOG9EakhJcnlEaWkxMEUvNUVjcExIbzJ4ZlJrS3ZRSDNGa2NISlNjMnpzSmtSMHNTSkxYSmVkZHFCcGVnM0dwbW9UckwzYWZoaDBZSm8vamt3Y1Ardlp0M083WTk1QlcwSHh5UWgxeE04YzloMEpaclhBQkVmTjNqc2NENk1sN3MxbmtGSDIzUjVBN0ZlcTdpNU9kbHkzYmg2Z0xIdiIKIjZHeE9mR1FuVlMrS1VCSEhwYWZWRzlnU1E0NW1TQ1VtZjVqTUlGaHo0TlNvcGlSeW1hUEZYMWxiY21YVXJwSXBWQUZRbVF5NEZvWlhZZDRCbHFFZDRmaHl3SmlJeU5VZkpyT1RDdzZlZlFXMDVGUUFES0hpNDZSTXMzNXRTM1F0OHZkRndFdVdKMEFxZ1NmNDhnTnd6djErZDY1U2xZREp3R3BZUjk4aEFVQ21yN3YxNXRhN2FTV1l6Z2pXTUtrUDNEakNpSzBDIgoiT1dBZ3NkbXYvbm9Fd1hwWEVYVUdUb25YTWs1N1Q0d2VRSWRkK3FYb0xpMHkrQjhGY3VmYmpWVG05cHpXQ1VVYmdMYlAzMzE2QTVna1RlNDQ2YVZ6Vlp4NWhKSTlzR2ZMWFFJL1ZTZnVnQTcvUzZ6QmVBY1FIQ1JQaysxRTRwTnVIR2kwd2IrME9mVkVXazBnRDZKTmJzS1ljS3p0WndOOU5wY1JnUXVBTEs4UEg0cytzMzNQL3Jab09Ed01uVEpPN3hPOFIwYnUiCiI5VzFHU3VTQlFiQXRnQ210bGRnamU1akJFcyswU3hmZWpCemE1bEpLOTloUHgxQ3VnQ1BBRXcwYnBLdFl1bmZScUUyRWNWWTQ4QkdReGZuTFFDSlF5T0FiaG9yUzd1ZWp1VU8wdW03cXpGQkFPYXMwL1I4MWlMaEVFWUVOTW9uM05BYVk3L0dXVVE4WlBHSnhFN3lRbTZucU5VS0dxc2RpSS8vdFVXSTBOcDAvNXJ3a044YWxlaXZWTm1sclNoWUVMNUgrRGVoUSIKIkwwR3dWaTQ4ajMxTG5hWG81TmN5YUhJUStiWTlwVkZ4d2twUCsrUUVpVXQ5OW5VbTVvckxXc0V5RmlINjVabDJrVGpnN210N2E5QXZZWTU5ZUJpcmI1OFRwQW8wVFFXUHovTXhhK2diNHl0R2psOC80Rm16Ym9Za0Y3bUoxY3JlWDVkR1Q2SHUrNk5wd2licWR0eE1LYW8vTFE3VWpZcGlMUkxYaThuM2M2ZXRUNnAxbi9BY0ZrRjdBaUErUU5OMW9weWFHamFYIgoiM0Q1WUdDTEdMb3d2RG54Zkt1eHZwNGxqbHFvRlNyeFBjVVhvV01UeVEra2ZaZWlURUUvNkdhRjJSeFRhY0F1a2UrbDNZcFpnTDA3aUlSY0FqeHdmMGh6a0xycE1pMHl5R0VQNm13RHpSRjF5clhXaFhaWVVrT3AveEhIbGIyN0E0VHk0TDhlYmFrNGw1b3ZHejVlRWpXeXl1UkZpc0xrZlRhQjdvWE5OT2g1YmFjaHZZUCt2MmlJZXFGOWNSMWhVRjBYd1BvZmciCiJtRXgxc2wrdjZBdkl2c2tDYnV2ZzY3bHFlRDRoQWg0NEJOS2RIc0FTWVhITzE2YkZVOVVNbzlUOWpvOGQxUWhYSE9CNTZWV1lBSEV4c1hnMTBUd1JyV3NGZ1NCRDFqWStKNDFZNittVWxsSlhWTG9aYzB4MDFocC9kVUxOc0w5NTZCRWhoOGpLMHdKUXY4bFp5T0ZUeFJMQkRRQm9pcnBrY3NtVWtOSWlhSVV5TnZucEx0UytkdTZhMW9EdTdCSkg2UGlFKzdPSCIKIlZYWFlxMWxwanZiWTYrNnpmdllON1lmTHMyMlU2eHVBaVhPSWt3YlpVdlArU0VEeEQ1MHY5Q3FRTDh4SGRRK01uWGRoVDA0OENBaXB2Q1JoNWdUSWxpMCt0b01ReXdwTVBVcUNoNHBJd2MrUWwyNnFINVRaTEM3ckRSUmsvS1FWMWgrWFdYdnkrNHQ4cFJZUHhEYy85cEk4bDdTcEgwaGk0aWFzMTEvZ1dnSkpnQW5XMEVialcwUERqdnJhT3JVa3VOYkUxdGU3IgoiR2FtSE1lbGI4dVFuOERPek8xY0thc3I4cHlGbkxKQTFxMSs2TjdYR1BzdUU4RGZZdnVqMFJFTnhXSVdNSXg4VkFLQm5SbW10Z0t6Vm82TVhsUExKVGpzS2c3Ri90VkRETE9hc1BRYUJFNEpCUklPN3hWbFZKUVJOT2VzYTNldTBzSkxMd0Q3N3RxS0R6emthcDZlVGRkTG1RTklFdlkvaStZRXcxR3V6SEx3R1FZTG5aNE5pRUpnNC9JU0hadnhkbzBWQStNZzMiCiJjVXRodEx1L3RCK04zT0ZkSGQwdXVXbkdmblVPdXY4cHZRckhRNnB5ZldNaGNGNm9lcDhHNkhJdWwyVVNybDZHRkNwUGNZSnJQdUpKb2RQOXhLQkNPL09rTGk0WERkOTNWSVNKYjgyTzVkeXlQRVN0UjRTWEdRWDVLVmdiaWdhU2V3OGtQT0k0dkRieTJtbHpsSWo5OHl4QWJlMzZUUTlEZndGaVlzS1RNS2laQzFGRkdFZHhGRU9MR3I0SWl4UldUcHAxYW54OSIKIm1PMTg4dU4wYjBhV3VrdFcrV1JJWXFOREx2RnEwR0VsQXZzOFArd3BpMmppeVJobVFlZ2k4WkN2dGN2R2dKOVpCWDI0aWp5aE1VeFlhb2FCSkk2V1cyTkc5MUVPSnNCbWFvSENSeWRDQ3hDbWg4U1NRd013WEEvQUYyZ3g1dnlveXZuNW54S1hHY256VnI5YjczcCs5Y21tK1FzeXFNUnZ2YmpOai8wcEdjemRHWnpIcXExWWEwZlpDd1R3NU5aV2xuOVJRY2VZIgoiVDlsM0tWV1VabTBDZEFCbVJ1UUFwTHhVRjZCQjNCVGZzcWp4UlBid3hlVjZQY0o5WStqK1NXY0RwUndXRTBtb2xSMlhDYnBVaXcvMEV5eGZhVWxkSEY1NzdjRC9XelFlb0RicUxscmxPQ2s4UXIxN1I2bHBkMk90elF0Y3UyVy9hZ2hLUTh4anZLZkFXQ1Z4aDc5ay9YL2FhajBrcStkMWRwRTNKcGVDVVVLaHUwTWpQelNEamwrNk5TVTlocUdaTDM4QVRhTW0iCiJMdjV6dGFlUFpBRUNMbmtHYXhzNDRwVWlHcW9nRFEyTHczRGFVMWdYbFJNVm8rak1BOUdhOEMxYWtjRUd3ckNtdmhFM2ZJcnVRbUxJZ1ZIY3pqU1hocFdNY3BveVN4ZWlYQTJZTVMzbjZNeGhVTFcwT0FBUDZjc2k0eFZWV3N4M0w5TElvTTNMT2xQdThZeGZwZ0F4clYzcVJ5a1lRcnRyTFZQdjA0d3VsTmthV2dHbmV1QlJ6UWZFMU1JZzlXMDJWQ241TkRleCIKImFvcGMyOXBqbzVCSG9UR2IvZWdYY1FYTTlJZFJXVWlTQjJWa1VGU01XUG9VMHEvZ3VPYzRIWmZSQ1RhZXNSbDZKeHJ6cE1ZR0IzdWhzWThVbFNVTjRuVGQ1UDhyR2NER2ZFUGNTRlVuSHhLTk15UzF1eFYvYlZ0WDRjNjNqcjlYS0VwbXkraHNFUmhNTCt2YW4wcUtnZDM1cjRJb2JoQUlQbDY0RFlGdTdncTlxdWg4cmt2a2Fhb2pPRXFsbE9wdXdDV09vWWpXIgoiM0tmbEdTdXB4Q1lXT2xqUnk5bGJVZ1J2QkJuU2VRMG9RcDl5WUlLc3dOcWhVWXBwY1hXVEtwdGk4V2JtZDVoUU90VjMxazFGMTVtcUwrNzg4MndrZXEwNXQ0MW84cFhORVhoZmRQVktNbWVpY2l4N2lvUWJzODNLZTZMTFAyRE56cDBLdDd2YUVHc1BTL3VYcVFHbTZsM3JMWDdxaEFaSG1ZMThTRFVTa1F6QXluVVlXTnN1Z1ZXc1hYZmVvZmpNWm84UUpKd1AiCiJuVzg5bm9CdDJxdHA5clhZV1JTR3NSdUE0T0tqdXRuQkVKbUNEZWpGck5qNUdtTnB0dWhxdjZnQWh4dVc0WmtvUm1xME53cE5NSUU5UTFlc3VOR2hTdTA2eEpQMGFDWWZuNXhKZWlNblZsQ09yaDNWdGxPc0dmWVRvYUNXSHFIL2ZRaG9qc3g0V3g3OXRhdmVlMisrMTJoelY2YytJeVBSY080NnFMMWJkamJEUWFJaVVESlV6bTJkRmFWQzhXNDhFdENrVnVpdyIKIlFraHl0WHlsN3M3MWdZWUNRNjMvWHpueXhVOGhQSmVWZWlXM29ZRElpQlgzWlRrb3hWQklKMTVOd2NTYktBcHowWHNOOXRwTnhibW13bENXdDBpdGsvc2pJaGxUckZ2S2hEQkcwajJPSVBJUDJYdlg2ZXNXeWxFQW96ZTZxakMyaG54ZXVvaGNRZFhFWnVMTGpwYitVblBOYmpKR2xxTXdxTStIVWNWaEtldFlIQXYvN1BvSWRXdmh3RTl0eGFtcStTSkkyUzlUIgoianVobnNtZ1dhNXZrN1RWbklENmE5ckdBNFR2c2NXekVocDZOaFM1cmxEb0diOHlRS2ZOZ3p5SXk4QkRaZ1N5TnRSVzhoRVRaWXFKcDdYWkhhTUJzOEhxNXFndDh4Z2pNQU16TENPQ3NOK1FTbXcyK3pSVTcxcDg5dlBlQ0J6eG52TXM4cUFBdFNLT3BjRXlOTXVkdkRVR1A2WWtOK2o0YS83V0I1Rm1hTWVHcU1nc1haTzNNRWUvTTNUYVRDdEFrVEhsSHdYdGgiCiI1VVg3K1BxSk55T2Z1ME5FOXRwZzBxbUNnZTM1YmRtQkJUb3lSSVZLYVcyaEdWMHNXaVFMQkRPclc3T3R1Tk9wbG02TjNBQ3ZtVGE1bEdwTWMzL2toL1drb0JqVEJzTWJmWmUyL0tuTDVSa1dGc1B5WkVrc2JMdVNtb24rK2dlb2hJVFNwN2IyTGhHbUVUSWVSQkVMeXZjczFQQVNEeXprUXJxZ1J2Z1BqVVRnbWJNenJtbGRlcEpTYjZoN1NNWWZEMmRQalpueSIKIlZmQ3pLOHREdkpuNm1ZNWJ3Yzd1SDNFY2l4NDdUSVB0aW9qYnRpMkM5RTcvT2N0WUhiU0VhSTZtUlpLbzRJVnZkYkxCbTd5SUhuOUZFTFl3cDlHdy9rMWNpSGlleWhacmI2SHgwaVpIaHNYNTB6b21oczJlQXlzWnQvbW5HdW5IVnNZbnpva1NVdW9sUGhnMjFXaURiTFpCanh3bUt4bjBaaUdUMmF5ZTBLM1ZCWXM0RjBxMDV6OElCemJmRTBCbk5LY0lSS0dLIgoiVldMcFpDOC82NVAwakp5Mk5HU0pReldSQ29KZjhCa0U2NGc1b012VC9Uc2xza1ZCMDc1cDFta05TdnU1a3F2RTdocU9xWGVjMHg1anVJVE83OTN4UjZXbm8vbUJZRnBnVi9zSlBqZ0trdDRDbG81aTRzaThNZlFTcjQxTU02SEhzRE9MYng1cGU1aUZiUFBGTFE3eVU2OFRteTNFc0pDUUZFU1ZzeS93N2xVY2FPZUNqNTRjNUFBSGVubURIdWRNeExrM3JwTDgiCiJNVjFFcjZYMTEzOGdTWTIxSzBTYlBURlY0RCt2MjBVaHRlYUhuVDl1V21OVFlTVzlWMDhTWW9BZm5PUzk2SDMySm5nSUhqQWJoUjRUY3ZjZStYakp3TWpWTzNSVExuWWlIOVNjbTZnUVMzR0NFVGw0SXR2Nnk1S3hZTzlWUlRsanp0dTlxY3VOLytVWS9IQVZYZGYwVDZwTnUzSHJZZE5SQTNqc3IrSGxCSnFDbnYzZ0tiM1VIa2ZqNTZNYnRhdUwwMHNMY1lHSiIKIkR2RDFnTnAyWjNIeXFXdUs3b1FPZHhoVTFCNkxxZkdOMU00VXRIY2dFRzJCT21GclB4djNGZzhDUGRkc0xtTGMveVhmc01ZYzdzVEtHQnVqT1ZUN3M5UngxcWxzQXZjMG5FWnhlU2MrU2x3Nnl6aEI5ZUVyN2VFQTE5QnVXaGtkV29IQllJbit3NHJlbDl5d09xMVYreFQvaXNIUExCY1JhY2NCZ1ZIczBua0dzaGxIMXpNa0dYWkdZb1VMTlRlRlI2NXVKc0VMIgoiVGVhSXVVWXFOYmM2RHNqdHpPeGhtalQvM293T2ltbGsycmQ0SW04WW5ISjFseXRDMUw3aVEzcTR2MDMybU5sd3JpU1hjRFU1azRRRk80NGdxdjR0dWR5R2o2dE4yMTh3ZUhLVFZlOUJWQXowZ3FzYW5lRVh4a0ZDOFRIL2ZYQkhLMGdpbjRTWm1rc2ZzUzREMCt3TEF0Vm5La0daaTgweTNsb2pKQmV2WTFUTFd4QjZxdGY2Nmw2RGRTa1lDN3VYWndqc1VTRHQiCiI0eWMzWmVqQUFEMzVabEFROTdtMHhtRFM1K09yM29QNnRtYXVJVTg1MFl0TFlGTFJPcExLY3FxbXlXaHRLL1p0NFQ0SHIvZ1p0elhzM1VCaVhYV2I5VGRVVHJsMWRwLzFUZmxhZ0lrcFFmeTBXQ0x0Z1VRMkdncjE5V2dOYmczOENkSGcxekpwQ0hOZVZyOGRjd1ZFdFMrRm5VcUpiS1lGeVFvUnJncnhQVjQ4NWtYYVMyQWttblNkOStYaStUZGZJQUVxeUVzOSIKIlNJc1k5aWl2WHYxT1NTclZ2Z0IwRm4zS05tTXNBV1hnSCtRcStYdi9EV1F2WTBTRTZ4RXRCR3ZiQmFCczA4SWNJVlYreExmVXJiOWp3Vlo2bThJVTV3dmV6QVBhRkk4bG1oTElRQklvU05SMFh0Qm1GbVlBdXpBVnFITkNBQ1V5ZmpKWU1XZEVEcDNTazNBMjh4TnRnam9lSU11TEczdWFTVkI0UWg5dEp4R0VtczAzNE9OR1hvaEFXaUpGbkcvSjhJWCtIaHB5IgoiUGZjWWtJcW1idUZpWHdEaENEUjFiQzU0ZFB0d0FLS1JvbEorQVV0UEFkU2pnMmY0Vy9wcEptQUY1R1RXVnQxaUNKWEErUUpSVitMcGR5RlRiRU5SQTV4ZmNId2dRVkVhY3p6b0d1WE0wd1ZwWExOb0I1Y1RqT1NpRTVCRE5kb1QvbFUvYTBYVEE0c24zVzlVN2NKSTFraDJTdWNEekpkcllrRndGczVLelM4aXVwenpNbHYrRURpd29SOVpJZVBESDIwRk5ac0wiCiJBZ2dyQTVWNXJFRjdzUlJkVXUzL0hOVjdnVmZrblp4NXI0OGxQUUFSeEQ3YS9UaTFVSFc5VFZKM2RGVzJ3WGFRL0lPZzdRUk9FNkJFalJTblpyRThRSHFwLytnVldwRjduUjJoeFpieSsyYlozdFJsSGgrc1JHYmpIRkRtTEZLaXVPbytKeWY1ZEMwYUw2MlZBdDJqOGdoZ0NRQVJWdnNRdHErR05tZWVHZGZCM3RQNmlJRXpCMzJjRzgyWVZPWXNPZDVlRkhrVSIKIm9Ga0lFZGRJbTI0NXlvUGlwK0NNZWtxcHgrRjR6MVVsc3Y2NXpaNmI3VlhqemtGNkVxZHJUME15K3NaVk1oVXAwVjNRMnArSkl3QkRsbndhcjkrdHIvODV4SERQTzBHZVhVcnlEdmkxTjVrd0dkYUJkdk9HbnFCSlBJVGFSdDJHNlpLV0Q0RU9kZ3dPbGhKUWxnREVLbXRvWjdoYW5qM01JWlY2L3czVzBHOWkxbHY3MDNxUlU1V3czNEJDOXlwbHZTQmNxaUFBIgoiTDBWZlhRY3JmTmx5NE5RZDFZajV6Yy9rOHFGN0FCdm9pZW5qSno5aW5oQ2VnLy9YRjZBOThsMWlBaHNMdUxPZTlCTC9LNFFaeXQvSmlQSndhemEvTGxXcFVCOEdjMnVvbTJnTWNmSWZ5blJ5ZjRIZG1DdU5IRHROeXNZRHhSdW9CemFySE1oOG5xQ1VqRUVnbzRqMVQvaDVBUEswaFVtTTZYM29rZkhIK0tZRmIzVC9DMVpaZmJWbDdCWkRkV3Jtdk5YWFl5V0ciCiJuUWpDTlFxN05sQ2NtcXEzdG44YmxSayswNGg5Q0NGdXhXYVFsb1JDUEFacXF4QVZUS0Q3Nk1wZmhFVFJCem9WL0s0cHNRTjRpY0pxTk1OZjB2UlZyVCs1MHZ4SUc0TUFRblZXRzkrRUpheXFJb1ExMHJ6dGtPQjhDejNMRVUwRHRGN0hwSzNKd0xnakpxK1NPZ2l1UlJHT29BVEtrWUMzQi8rRENsMkd0dkM1Q2lqVE5KaVd4MEk3eFZTTnRZTzJJN3RzOWJXQSIKInlCYUQ2MnhQRGhFcWVndlc0bVJQUTRYK2ExYS9VRE9ZelVuVWNjZldRY3RkR2VJRis2MU9CN0tkNXFRVGZoOXp1dHVOMXB6UElpT283cWpJeDBJeE5EaFZ3SlBBM1dQVHJHWHprSFp6cjZGSmZ2U0d4TUovMjcreVZqVThIUGlYMDI5QVVHZTEyQ0NxZ3NmdGdHdDQ3ZTFOd3crTThsZk5lK0oybkNNengyQjlrZExSTEZWL3V0VmRxdWRPcVRHY2dBL2tUSXVwIgoiMlcreUlTWWtPMWVUR1pJWk1pS0NuTTVLMzhLWXFFc0xodzJPZFMzcU41bXJ4emtWaGE4ZjdYWTlSdFhFVFNOck41cWRZV09HblNsTVh3dVlKejZrcTZBSlZBVS83UTgrcUFvTVA2RFg0dDh0ME9xajhJUnBEMFlwWnZ3blkvSkIzSlNoSEpTaG9UdWV6bWNjN0U0MncwT3c5Ti94WjhlaWV0U3FwS2JLZWRhc0JBTTBtbW1vaTlqQllKZ0lBbWM3U2xNYnFDd2ciCiJSOTlpbGRFT2tqZ1JGMWs5YjdtTjdLZmQvTW54WVUxc1FiWVZTVDRyeUFGZnlDaysycy9XV2lQVnkwZTJsSkJyMURwb0hnWHBkbmFvYUR2WFJlWVJRdFUxQWd2cExhRlhaTHdaWFJUU01hemtLS0VHZmlRa245ck5PWXA0SE9YRDVzRnRFK3JkWVFIakNHN01qVk44dXZ1bm5sZk9aVCs5emJVbERuWDZXYkxCRHZ3N0IrUkxoSWZVcWJIWE1McWF5bmdieDllUSIKIjJuaVJaTG14Zm5Hck9aclZZNEx6S09vR3ZQNiszd1U4UzlwRHVXRmY4bkpLbllSKy9QVlppMUk1dGNDMU5Vd3U2L2VWUGZOemFFQzhZaDhCM3owa2dTMmdTWldxaUJqdEdPWkhvbTBsb2VzMzNwaWRneDZXMStXdXBVNFcwZ2l2dHFzcWN4S1ZDT0NrRDd3TUNYMHB0RGtsNTJOcXBwdDEvQ0hCYTlPVTlFMHE2bFl5YW1PWmR4WmNaWUYxRDhwZkhJSE5GejVSIgoiSUJDNEN2N2F3M0xSV3lORDI3TkdvR0h3YWIyZ2tMVTVEb3JBbWlmYXBZV1IxdmNxNzZUOGxoNmovZEt0RUw5Z2lNWlY2QVZyUXFtRFJLUTcrZjlZaWNPejUwQUZNZ2pCaGYxbzM3eHk1MVozS01rWmlUbTA0VGpMMExkRTZ5dkRuK2dtQmsyLzN2NzZ1T0N0SVBSSWxxTmJiMDgxZUFHRGthdjJqMDF2QktnWjR6ZEluVnNKU3J4NVRHZlRpZDhnOWQ3cEtMOUwiCiJMMnBEWStEbVNHVW1xbmVGMHg4NmxLUU0yZUxDQy8weHFJN2N5MnRvMytOZHBnY3JLWXkva2VXYVJhY0RYcWhCOWtpeWhBcllrMVhJeUFMd3pOVVRKL2dVeVJtUlpsbmhLenVFaFU0N2lqTUJDbDZNa1NQRHdxREdSTld3TkgwdUFZd09LZjhHYlBCZWV6NEJwdE4zR0RrNCtmWCtPWEcyZTRkZG9XQnNSTitYT0kzZm1JUHRFQ2phR1RaWEpxZW90amNMS1FjZSIKIjhOVEdTeU5DejUyTUkvNnRvWTZFOENUbzBUL0FYaXV1WHY0S2Yvc2ZXU21oN25oTXNqQmhLQzVwQUpIaTlOTWE4bmZvdWJ5akZvbUJTQXdFNTRrNDQ0enhrcE1ZbllhZmNSL0FVSURCclFDdFFjTTZsdDk2ZU9uYVBQUXJUM1p4VUxBNDgvUW5tNlhjOEl6SmN6QWtTR3Bob2s2S1FYVE5rNXdQT09ORWIyNVVxb3VzVFBwd29kdTBiSkJhTmU5V3lidGFFZkFjIgoibXhsZVFDT2x6bW4wemlrNTdEZ3huNm43dXlBVU5adHRSMWd2N3ZLR29taElpRzVXcGxXcnV6QmNnVVBkN1EwTEVvcXF2SGxvN3R3dGFHSmRnQmozLzZkK2RTZitML0NybVJCVDR2N1VSd3Z0eUx5K3JNbnNUOFVveEdxbkx0akZkb254N1lNM244QWdUUVMzMTI3aGRRdUxBK2tFUXJjUUpjS1VWMktHSDdzM1QwNlNXYytRR3ZCM2FXWmJ4c1pPK1haYW40QlUiCiJCZTJhdjFrdnA4WGpHb1IwUU43T3dlUXN1YXJpbEh3Z2RUMkJmT2tUcSt3T0RDdVBucFR2d3ltbzZVQkk0SFdPWmVIdC9CREQvMmd6Si96Nk9hc2x3aFBYdVM0VGl5c1JGLzhFMThuV0doMzA1L3NoeS9VOWtSYWE4dDkrL1FNZ3ZSWE16VzF5N1NtQzRjZ3laRTQrNDNEWktGVDRQT1QyN0p4V3djS2FmMlJzWG1KbWNRalhFN3E2Y2ozNzhNUGJYUkpKSWJjUiIKInlBVUpSNzNneXJCdkpXZ0xQMlRCdTJROVZUVG50SElvakZySjNidzRaTWRrNjl5bzR1QjJJaTRidEkyVEkra1BNZ3BLTzNDUmNlUGlYMExQcFZGODBOazlhY2FqaVpUWEFHVCthTFBiWkQzVGphcGVJNjArTUNrOHpFaVRKai9LL0RlV1dwaXhLdDhVazVwbFRWZDNCTEM4OHhqUlRyb0ZMNWNqNFR6aFRzbmdFV1RVcmc1MFh0aHcrYUlrakhLaisveVZVMm0xIgoieGhOdVZlNHJJTEJRSERUTUltRlFRSTFTeTh5TGh1c3Judm56NGVsZXU4WkZMUXczQXhhZFVPcUpSeVJBQ3REZzBpMEIxcWJhdU8wZmNHeVhValZ3cFoxd0NRSTFwS1J2YW9zem1BT0orcVpSclJibjJrTzdpZFJUL1JSV1FIQm5EK2lhK2NHRTQ2ejVvV1o3Sytobys0MnlBaGh6Y1NTdEVLeloxeEN3L25EeDdHdXhRbG9SdmZ2Ky9kODIvdEtpZW9hcXY0SW8iCiIzSSswenN5S1hXVlNhOWwrNjVCWENVYTN0UFdWVExPOVA1UDJsYlVadEVGQ2txamd2dDhrUGdyNWNOc280NTBWU1QyUmFwSkg4bUN2QXcyTTlMQWZxYi9UdGVmdUsrSGsrTEpxMXhLdXJROXp4SWcrcWVKYVltb0dZU3A3YmZXU3NtbUVpcmNyOEQvMzZSNnRmb21WVkVpMy8wcDNiOW9VV3BIK09BYmdhb3RjWm9uYXJaUW9FeEFXVGFnZjgxRXhUYlQxYlZSTyIKIkhrZStjQjBOY3B4T2FldWpSRXFwa0RUOG1aUmhhVGMvOEc5SXpKbTZsOTB5R29Wcy84OXhYaWl2UDNGTUtnL0R0SHJrbGJWV0xpVnVGemo0WW9FMmdzZGREZUdCS2dlNVNvMkEzZU5iV2lXWjdMNnRJblF4WEFNMnJqbVd5VnJZZlV4R0tNVFlKV215YWtxWU5qcmVRRmtxckQ5UlBTNXJTeXVUV055V0x4OUtaWkpGL3BCa0Z1SkhWUVl3clZ5dTFwcXpKakx4IgoiS3o1eHhkdnErdnNaR0trZDJNR2k2aG9ZSkFmMEZJcVMzZEFDUisvY01iUzdiRVMrWWUxMzJlM2psYjhseFlYTjFCbCtkajZKazhzZ3doQUliZlNQZEQ2ZlVoMCtxMXRhd2lQYktLNnlSbGVXV1M4Y1VOeWJSNTdGU0V3WFF1b0JheTAxNXU4L0tGTWhhYXVpakJVamtJV2lXUXVPSG9ZSUJicEZLc2FHd1ZtL2pCUlVEMC9ldVdMM3NrMFhta1AzdnQ4dXpLVjEiCiJyczMwR3ZUUjZpSzNGZUNjVHpYTWxwVy9PcTZ2S0Y2b2tFNlFOMTd3ZGRLRmtCUVpZS29paE9pc3lYc0lzUnU4M0FPL1BCby96YmxWWjh4ajk4dm1RbTNoaDBXVmNTT3BCalhVdU1YM05JY1pWZXNHTU1TMHVTVWlSWERNbm5OczdCMmgxNjRjWkhaaWx6UzVuUDlvZVh2YjBTeWJKVVJsSi9FbmZXNHNsTW1PVEVzSHdxNkVKSVQxRWJiV1F6WWdyWkFqMjFIbSIKInNHcDM3Tm14Sk5qZGRneDJSaUNkMzNYdnFtNmFIM2VTK1kyUy8wQlk4NGN2ekhYN2granhwMmZiZG5GTEcrNW9hT0lUcXo0a0FWMU1iUm9QRWh4OCs0SS9aeG1sNm5zdzdBWVg1M0U2TVJvUlgxdlFia2VMUCsrODI1MW4rZkQrQnpRZnIrblNjZ3VyT3BuRFhuZWFLcEFpSjMwbG5mYzM3czAyYTRQaThSTk4wbzFOREJQMjk4QjRqNVIxbFFwNXB5amhPU2hEIgoieFh1aE4zTmVkaWhQVHNGNXpvWGxsK0ZRSjBNK2tlVWhvWFVoS3NMdThwWXFvQUo4a1kxMjRWTlJ2dGE3VzVMNDRVS2JHRTdUY013RTNKdGRsUFhDSUt1d1dMZWFCdDNLMHFLb05GS282N2pkNmxpSW1MYzZyZSs4SHpLS1NaSTVUYWZIbk1OQ1ZJREtiSW1xTjN0SUhNZTB2a0JCMUs1bXBIR1poK2QvVHVTNHM1bzVYZU4vZDc4NGlmOTJ2dUg5NGZkMlZrOHIiCiJrNStPWlRqL1JUa2VzRW5FZVNDU3I1UVNmZ0QzdUVXbVZDMjlWT2pKQlFydUxTQm55RHUvcytkUXBmdW9ySlNlZUpwUElTdm9kdnQ2WmZjdDlLaldueW1kREJyUkhxaFZvQUFsRG9uZ05BRkNSa2ZuZ1JhVkg2alFpSHpyZitwTFpUYnBhSjZPQkRJUEx6SGo5UWwxZlFONnVYdXRlTnJOaU5SU3B6UFVsMytFei8rNDBhQmk1aGJOZXI4QnNNVFFjSHlUYVZjMyIKIjdublFydGY0L1dCdGZmQ2hzNktubWlMc2ZQc0EwaS9RR1ZiR2E4SnlaNVFGTWt5U0Fkd3FrWW9DQmd3a2RoS0pZaFR4Y2pBODJtdkV6V2VnNDRYa3RabjlKVUtXaGVzbXczUHpuWHdOSTIxTTI4Uy9VL3N0d2dabnN3dEJYald3OFBiOXpoU2NzQUc0cG1BUjhjVWhDSVh1MXhNb2xCbFE3WG1hSVRLTklldHdMUlY5RU56Y3AvM2svckthUUZxcC96MjhneHhYIgoiVy80L0dYZ0dWZUlWZk1lOEhSdmlHSDNyOEI0Z2RNM3RORjBsaXF5NThGNWw4U01rSTRUWkxYdGY5RFZMQlBiYzhUV1cwWHN2TDlFS0l6RnhTT1hqMkd1T1JFV3dKZ3hTRXRDbXVPOE0zTGhYQ1lsNGE0cUtBSE50YzZ5ampHUk9kcUJBR2tMVE83cHQ1djk2OFBVd0VPOFYzS1lKK21UanJCTEw4SnNEdDEyUUtYa3NYM08yR0U0S0ttellmc0JvVjhmV0YxL3UiCiJ6VW1WZXBVdiszMzFUWERWSTA2T0Q2VmpjOS9nMzZ3Mktldmpmbm1ScVdhcERWd1UxaEFIYjVwWVhYcXdCVVNUbFpZbTFUeFBteUErbnplaXZDWlFFUDkzWjRNNmtNTlFYaGdsanZUM1N1R3VqVGJ4cmREUWtINzR1YUpZdEZUTlVyS2dQeTdKb0FKQ013NXgzN1dEU2E0eTBTZmNiVlJzQkpRWUxBRll4ZUJRaWEya0p1MHBOaUVBa1p0WHdIYkZ1TzVtdGkyRSIKInU0aXl4VGFpdWpjMDUzdUNnK2Q3SEtGQi92VlJXcDFGdktDT25JMGZ0M2xRQWMwV0pIYXl1UE9UOUV3ODZ5RmNiR3dTZHZHRWZaLy9sRW10L3Jad2h6Qnc1cU4xeXBtQUZGMkFLUDByWmRLbE9keGFURUFwODBidjZuNlcwTkIrNFhVdksyandUTHJoOXlZZzJ2cnI5TjVySnB6SWxGU3RsdCtDSzgyMzVDZXp3ZUpDTWtrZW9mMld1cVNRQk5ncStGOVlkZDROIgoidEM5WnlnUklNS2k5THVmZGdHdXN6bmYyNUF2Z2huREoxU01GcXRySFFiQW9Ub0ltQm1xajVvK2pzV0tNOVV3emVkVjZtN2lWajZRbmE3cXlQZUVzRTZIaTFzY2NKRmliR05pNW1oZUJXQmZ5eDlEdlBaVFk3TlpKWGl0RHc3ekVrY21jaCtVOHN5dklZYkRveTZ0T1FDSFY2b2wzOUdQSndzaXVDY3hoa2NFQSsxdnRRQWxFdUJuUFlmWDhQNXRScWRlemlUZXciCiJ3OWFDUS9RM05zNk1HSzF6ak1TOUhaRjBCeENTdTBLcm1yZzF2cFR1czVqOWtQNHFHdjlMNjFLTVBCbWpPeFhsbWpjYXlQYmI3U2tXTmVWYituK3gxR3ZiNTVLUVAyd0Uwb3U5YWR1RGNPeUxNNHRoejJraVA1Nmx3a3J2M0diMjc1YlV6N04zc01kNWNMSEtoTTlUUVpTVS9palVHd3ZFNDJlSFRtV1piaDEzZ1RJMzNCYURQMEt2NFQwYWhuc0FIRTROYzdRSiIKIjE0T0tOVFJqQ1RickxMS21vYVRqMjFNdzVzakdId0JFb3pTY0hwRjVNN1puNTJSa044aVNGbG1qOFNuYzZYNW9mTkd5b3dZK3NLQjVPdXpyL0VvcjZIMS9LMEl3N0tqcG93K0hzU1pRMmFNdXNORnRzc1cxanBleXdoYTdNMVgxMzZvN0J3TUNpYllqUHVzNHZ3U3dsLzdqdXIzUWp2V0hMckxUWEF2bDVDc1hFWFB4Mll6Uk8vQUFNMzRLUVlrYnF2WExWc1oyIgoiTnR3L2tLSi8rTzZhRjU3aG9JcTVSeFFleEVQOG82NUtBcU1tRzEwVmt0c2lZdXJaTHBUSSttR21Gd3hMcjRqanNFK2hGUm1TSE43ZTFaOHdTY3ZqSWdRWnlhSjQrTHpFcmFSS0tVU2s4ME1MaUYvVTkzVXU4S3hWZkpMZDYwdVJEajhTeENwNGYxeUtUY3lsYXlBNzlrWkxCZmlvVzJIYlg5RTJTUzVvVUUzN3BPazlpUmpNRlJIVkk2WWd3dktVVVZzRWsvYlkiCiJwdzNkRUxBaXVNaW1Pa0wyMCtHeUROQTNSVzlCOGdUcjdzNzM2NDdpT0hFMjh2UDUvRTNZYjhrR0cvT2toYXNVcllWSzhrckNjdFQvU2tSWkMza0lUQUdPYWs4VHB6RXBwRjhrcjZnVEFpSVkrZHlKSWN5MjNoRjJOczBvWW01UzFoY1FiSVFFUjk0Zkc1Tms0RlNMTlRjaUlOTCs4c2dXVGtvdzR6MkFTQUVKcit5N1hHVEhhWHNqM2U0eWkrZHJCYzBNeXF4SyIKIjc2dmI3LythVXVrOGJjMk1XSXJyMXNzOTljR0FXdVBSaStoNEZaaHJBeG0wN213Z05TcHB4czNOaEhVbm9tVWdvam1ONHE3YWJRT0tldThFRGl4cjNtNzVZamxkd2VGclMwMTV5RXViUVpiUDlYMzhHZ2dLYUpTcENRNkg1UHRqbzVzTkV1SkJUcjlwK3JWMVpydUtQMDN6WnVHdGJPRVJSUmEycmRyU2xnUWdjUHFFK0xHZ0FtN0pnZGxNZVlWb01LbmIxSnA5IgoiVG1PeUROYklvQVhEalk5Q2RueHR1OG0zbVdLeTZ4TW5BUGJodzFMbGZmbE1nMzkydmhoK3orYzR3dkd3RlE4ZGp5MlVIYTlKU3F5MWdOT1Zkd2dKSEhZczJTY0RJMW5lZGdWaWl3ZGdwYVFOODIycEFWc2ZPazVhSk94VEs3Z2FRZ09zakxjZmFjeUVWbXp6eVk3RndOQXl1aG1DWnA3S3FSRnkzQkZIRUI2TDVCdEkvNTlUMGNQcENza1Q4dFNibkZOQlh6RDIiCiJVaGlLVVpnMlg0dSs4NHdWb2wrTmFsN0NRZkZnb3A5bDJsK0hoaEtiQ2ZEd05zVjZ2bklNeE5GaHZ2WlU1aGJPenBVcnlmR2dFeG1naHRRSGVNazdSLzNTbXQ3UHE5OHdvMHUyNHJHQ1FFc1hPUWtLMGJuRzVFeWNNMVFBK2JOM2oyNzNXYXRyL2lleXRIeHg0L0Q5aUtsMlduT005b2FKTXBrUU1NVEVzT0pxU0dGZkpXR3NhZFZWb09aZFdmTGVWVzVBZklYbCIKIkJsRDVPWDh0NDh3WEJtdG5CMHU1clIzQWsyVlRUNEhKNGw2N1c4R0NsN043cVdURlBPNEFFdGJ3Q1dZc0JqTzhJSTgydGpnZW12RGhUOEI1cFg1QXFtWHd6TVNLK045alFxTWZTN2x1dEdnTTZ2M25mYzMxMnAyWUgvdnFybnRFaGMzbkdGakVCLzVaTXkyNWNRL1lzSUtwVGh5Ym1pUzlsWUdPSDJKcWlYaFgrS29ZYkM5WlF3YktlSGVWaE5pOEJDRGJvTnRZIgoiSWF5bjg3b04zSVhOZDRhUW5QUkpyaXVwdU9hM1I5NUZaTHVub0FUS2RuVlJHRXVxdzBZQm1NNHFsa2xGSmE4OXZ0RXRZZlJWZG9PNzVFTXhhN2NEME82eUYvTlQ1V2pMTUUrakNTNFl0MW1nRVRtWlFzOVZmZlMvdkIvdnljU0RzSENtVkkyN0lPbnJrWFpRWXprbjdCekJxOCtzWW03REZXNEtRNTdteHhNcGtKOUIrRjhnNVV5OG5XbDlSVUYxdjVEZitXOFMiCiJXQmlxVkF3MVNLYUN4NkZYdkNVVWNXMGc3amlwMlJjUERTV0dTTDJIQTZCb01vdjl4bEF5enhOWDZ3aHJKVzZjbXBvMG9hdk52NzF0NGl2d0d0ZldyaHRiNWFmMTdmVE9ZQS9Kd3VFYXJKWi9jZjZJVlBtL2dabFZOQWZqTmU0TlB4THdtYVJNWDd3QUxMR0lzZVZCbzJhd0hGalNZRmFnSWJaR2dSOTRSQWF5UUpGeFN4d1hlZWdGaFkvVitqaXNtUnJORDM4cSIKInlnTEFVdTJuSXlMYWpLSDh3cXZtM0ZsUXE5UWl3aGxxSFZYYWt3eU1mZGJlcWZLVmt2WkVJVnRzYng2OCtML1V6TUUxTm9jU21zR3NmN0VCeFM0c1UwdTRnQVNLV2w5UUw1Y0w4VlJaWVVncWZQTmFRcC85SDRmUjc3Wk1XY2NkY21LZnJJT0QwbkZxY1E4dkpQWGdsNTM2djh1TjUvNFArMytHQ3dxcFZISlg0c1NjbVEyeHhlQXBCZHErcURJa05PN29qbHZOIgoicE5RRVZLTnBlMGZ6NzZCVVNlendLZzZ2SmxvZy9XZnNJc29ERFBUYWpsMUNEUENwYjUwclROalJpcjNHeXRnTUM3T2hrd1hJNTJ4U1JJSzVSUlFyRHJPelFYUllzdFlNUFZQYkFiVVVYNUs3SUJqUjNhSG16TFlRWVVUUkJaNStkYmtOSkxWT3ZYcVBDSytKQkd6U3J4RkszMmJOVnRRam5EbTljbEpyQk0zcnNZVlZaQ0lKaVYxY0xVbUJ6QldZTE1PL2EreUUiCiJVanpEZWo2WGhLSzNWUkhiNDlscHpJMGxpNGMyM3hmdzByc0laM01yRzVJeHBXdFZ6N3YrR1dNRnl4bzYxdms1dmxkWjFzQ0FRamVFaFdVNGNoSmlJVHVxbkRrL0p1c1lSWVZkWCtYa2trWUcveG42YmdhSVNZYlFjRWpJSzNNc0xlLzA2UjRLTW9NZUJRZlhBaDdvL3BYRzhtdnNCWGljQlZCa0JWc1Y4NlpHWDhxQTJFMzhrMjhrUlNISVFRcEY0Y1ptclNzdCIKIjZONDFScXNKYXVoYUFCbDZBSFNhSnpBMWtOQndiSmJXT3Y5c3laeHBCSXJXQnJVaVJySnl3a3FqZ2J2NGpTM3hDV1FEMlVVWUVWS0VXcU1KK3duQTF3QytSdXVuc3dXaS9YR2o5THpYWlgybjM5UWlNZEhWMVEwS0F2VlY3VEdDTFRpNGNETTJBU1V5R1cvc1Y2cWdqMkZrQ1BZeG0rbWkvdVF6OHNRdHJTVmVYUFV1VEkrSWQrUjdQVXp5TCtGRlRiQUQ4dGdpIgoiNWtWUEk1MHlDbG51TEg1YkMzSmpXUmRnVVBxUE5uRVk2Wjd4L3huZExmKzRHYThZaTJVMWRGNk1aUERZaEV5cHBZSlJSUk11cG93WFFTQ3l0ekpKUzg4c3REODluaG5sR25CRXZ4bUtROU8vOFlkSDZLMnBQdjBlZEM4L1hDRnd2V2FMRndqUXhQUWxmRmYxcW5HaUhkTktZTXBQZFlUTkVxYnBhdWR3c0NOUHpGQkhQMlBrSHVCbW41Ly9KSlhEQW5uT0ZFaGwiCiJkZ2p3bUpObFJjL0RLUDVESDFiZGRaaVUyMlBLZDFPbitLTWpwN2RrRkx2LzJMNDFGOHBpVVR4c0NzcURZMlkzVUt1TzRjblAyTk1qTG1XYzMvS0JLd2xvNUJwRzhFRUZSbHhTdFhUdFNzT3lJNkU2a3pUOUlaSlphREpMcGk3U1JIYUJkVWkyTnorcm5sUCtCVUtacis1L01pOXVXcFFqUVpsaUZOZ1ZRUDVpNUhZU2pjRkdnUVJueUJYMzdRSFpVamxFRXdiWiIKInc2Skt1V2NRY2RXbzMyaUk4alRaMUdGSmFhZlJEOEcrRWhKV3lDWmpTOXJwTlE0eWNGZDZMa1VlbElSeEdSK2dSd0dwVi9HMTRienNrRWhrVDJtN2gyKzJHMjRVVVRmSS9aTlE5eE5TZVlGUGxWTThQUHpwdTdlSnp0eTc3TUpaZVlyTGZqU1g0S21CeTFIdkM3RzNvOWFIMkRKUlI4SE5Idkd4OW1HQmgyeEEzbHNLa3pwRHIrajgwMXBNK2ZUeVZhUXp6cUtmIgoiSE1Dd0JBRFE4U0VTSE5tZ3Zjem9HNGVQaTVqNXJKRGZaNVZmOFJIR1d3dUVCRUI4QnBZenZHd2tpSnR0SERaSFFTMU9GMnBXMCtiMk9hS3ByU2JxcnlISjVPQk8rL0xHWVV6eXllVkNMbUVuNnZOeWViM0tSOTBCbjFpKzI5L042MkVGdHFET3VaT1ptMDJZSzVMOHpTeHd3Y2NWTnpWVzlYeWJ2TkZNcWs1QmF6dHBiYmE5ZmQyT2tHYno1ZDBoU2RXVXN1c08iCiJ3SnRYZ1B3V1krdTJrMzloNUlEcXVraHVML05jNkhBODBWUnpWL2RBWHQwbmoxY21QMGNkMVhBS3hNQWxVVC84V0I3MVh5ODMycjlNSlpaMGxDaWpFa0RWVXoxNWNWOXFhSHFIS2tldFhFSjZXNDlmZlFCcnBCNlBORkdjaUVWM0xCWlFaL0JMMHcyNGl1N2cvdlVtR3VaZHo4WEtTNzNwaWFhK2orUTJ4NWpHcWFRejhnaTg0YTA2dGtPSU1kVXVrRzVYQThtZiIKIjFtSUpMWUNVdXViWjl0alpKLzZCblFLMXNzR043OE9MSEQyak1uYVIyMTYzMkxwUDJYeXZueGZ1R0JGT1NNczlTNXVGWlJ0VjJlazFUL05kSkhlRURGM0V0N0RBZ25yYVErcStCVVN5TnB1MC9uK01PZEw0VXFVdDhCTU9tV3ozMGpwbjFYT2NuY1EvTFhQbTNjUS91eURTWWZtZlpvcEpzT0k3ajFDL1FjaUhrZ1h2dW5ROVh5TUgvanV2bVZ6NzhmK1ZKcFpDIgoiZ1ZROVM5SVJVTGYrd1F5a3VTNjk0Rkx1YmJyQU9KYXBLdDJuMVV0SnAyejlsS1d2SWFHVGZ4eGkzci9acU9GWmk0ZklkY0NJcWtOcHN3dkFXY1B3UHNZdGlPeEQrK2FKaDdoVXdUak9tdDlTRjFQQWw2MHNIdzkvaVM1Z094Yy8yKzZ2c3NDVGJSK3ZhZW85UXUySnFxQVNMSTB1NStudWhUNnRiU2N5Q2pRYi9GMCs2OVRtMDk0OVBmRWZRRDIzeVMxZXdyblIiCiJldFZwOWhHZmhZZWt1akFLclU1SUkzSU1OeEZ5VkhRcmF1Mm5NRU5FUDN3a1hmelZpYm5ib0FSRHRhYjNXOTVXeXoyU0Uxemg5cEUxVE9DdXIxOVA0QlBycXZVSHE4ZDlvdG5QbVk2V0svakhDMnlRUkFkOVczOWRGeHRPSFIwWHpqMXpNdlhOYmdhVWptbGFVZUVDNitIOVpLczBvK0pTR3JZU0tTaDlZRnltaU5XTElZb205U3pQTDU3aDZwSjB6RmlFUDRtbCIKInBXNDhYOUNYZkdvdloxNWMxOVc4K3B5SzBsNnd6eHIyTTNBb0EreDJNZUo4Y1dWWDEzaWVCZmtnYTdZZGxjd2xnSEN4VGhtcklCUHAyMVV2RlpOR1lmdG14OGJMZWV0Q0dybFcwUUtybXhBYmNIWlFXYXAwRWVXUXlvZUxqY2JFZklkekFTWDJFdWhNN05EZkQyd05zVlVnSk1PNnFheWxScFBqSFg1bFlpTjh1b2owZUFqbW9vQzZ5b0JFQ1FtaGZDSHhQenVXIgoiMG1TTUdDOE52QWxjWU9FMUNlYW9EalcrMk95NG5CR1Awd21pVTIrY2tKR3VJdlk0Zk8vNWR2amg0Q005UjUzd1ZWNmxCNVgwWVMxMXZjU0JLbjN1N2M2VXpvSUFCeTg4QStlYWQ3M2RjMnRZeFdGSmJibUVWRCtoUlp4MXhkcUVKd00vK1pEUysvQVBaRUk3MXdTWFBaWmdjc0FsbklxL21oNkh4QnUrdWFoRkxkVkNtY3hIVzNCaVV3RkNVa000QkpKcjRCZGUiCiJNaTI3QnpSVjAwVUtiYXZ2YnVZOTNVYzRRdDg4WTBMcE0ycjI1Q3pSeGZpMTZPSi9NL1FqU1dPTS8xTnlFT3hPbUFFZk1XS3lMQ0FyaUUxczEyRU03eG5LWVJUZjRXREtHSGM5RlV2a0FEdVpTQ051eTdBR09DNVZhZDNqZnh0Y25ETGIxM3hWVkxVdzl4aEZkY2tSR29waGg3c2dDaEpkb2xDeWlVNFB4WXpGVnBHZjZ0V0pMaWx4VkpVU1NiNHJyaGp1VHE2bCIKIitqOWJRSGhOVmZ2MXJyb0xvN2VPRFIweW8zRk04M1hhREx1WjZ5akJpaVBtU3gwbFdTZ2tpQ2sra0U4OC9JWjlab29ueisrenN5dXc0TkdQSmtNZGxmSDhSenVBaWZvSFZvRlBWbjc1TFUyNW55YlA0NncyV3BqTjJjRG5HYjJPWEsxenVwSGM2UWQ0VzBoS0NPQlhTZlU4ei9NQzl6QytjWDJ6RllMZjVLbyt2M2hCRFhFek9ZRWVGeVg0OFV4NHIrdUhVWm44IgoiaFJiaEZ2bG9MNC9wamV0d2xmRW9QTmdEb01HZ1I3eGNzSXR3eHZKS2F6QjBBWUNCMUd4VTMxdDNhcVNUa0JyUW1hYmdSMG1TK0lZMXZkRUVIeU1xYlhRZVB2S3dEazRVRGt0cjU4RFlZU2FhdDFRR2V0MnNQRWRta1lLUkJWZVRjb09qZ1lVSGJ2OTRybUJxemJXOVJRZDNKK204Slhsb2tRYzNyN2hnUFpWbytPcU1NME5YclRBNTI3UHQ0MU9BRGVNOHpaWTciCiJkRStJczBEQVphRVAzVHNDRjZrOTBGZW11amcvK2Q4QnlmVkhYbmV1c1NTWC9XRHNJRmFqN0tKMEZ2d28rS0VUdy9yRGpWd1ZQQkRvcVUxVWlXcFBRTnNFRWNYdWIza0pDZm9YV1ZhTllzR2tpTU5hQmpMNkpjcE4wT0JDNVgwc3NsUkNMYjQxSjJpRTR3L3ZObVMxYUlmR0hSUXZlZWZrYjIvcGc0eDdXa3IyN0ppZzdPQTRFZUp0R1pzdm83cVE3c2Fod0hERiIKIkoxSmlyWCs4alFod0dnRFowQlNlQ29UWXcyRlgrbE1WdnBFeUJuSTFPNUU3U3hDbWNlQUkyTWJ3NVFIM0xiTUpPUkMzZExvczdBenBhNGlBV1dLM1U1SVFjQTJUWktKcEFDSlVEeWZOanJBcVJsekxUMlVZYUFtSGh6azJDZ1hWRWUxcm1PZ1VXSlVPWUprMnpCWDZISmhWVGdJYU1CWUdIRjM2aE1GRFc0cFNVbU5MTEU2clBZRW95QnJnVm9RYnVvanNXTkF6Igoidng3SGwzUllydTExVHpZaWRhRWYwMElCcFVCSW5uSDFhaGRqOEJEdnN3S2d2MDZXNENsMnBydmhaUWhXTzdoaVBwaHQ3VlJtLzVwTk1peDUwWmJmaytWcmllMGl6VlNaNVhsMDlxciszMUNxVTBFbWRrY0V0aEhlS2NmZ1J3YmlpM3Z3RkdDbi9YUENGRWdJbXQ1YmhqejRuWnc3VTM2TU4wWWIyZ3M2bXVGc3VreHhoRTJBZXpya002TjR5M3lIREpnUlhLYnYiCiJCVjJSMlk4YTQzUUh3aDBoNzlmRURLUE1lYktaTGlWMG4yQThGVDM4T0tkRHFYbzdiRHVGQmRRaEk5RE1ZYnd5bUJJdndkc3k5TUpiUG9XeDdJSDdJSEhiWkMybmt5aE81bjJMWVczWTVFWWVST3FQSjBWWmhoKzFGS0tjYTdJZnc4NmZXR3hnN3dyVXl0N0JUSGpXeHFqaHpmYytTcDJQZk5FMlZ6Zy9BRjF5dkltcStxSzR0UGlndm9tNm9qcTkyYVdmZ001QyIKInBYZTF6eGlVZXJFaXhiek45U0cxL3hKMW8rNllyN09rNHQraHpyVDlwSjRxTjJjNzl3bW4vZGtjdi82QkhPbXpEc0dmeURjakhvb211QTBjS1VCWnhkWnRieDFTNEY3RTU1Y0pBNWFLUDdYQy8yZm1DYTVDdHp3YjN0Qm1Gek4vdmlXUFI1cmwwRk8zK0p3c0NtcnllTFJKbUV1TVcvclFBRkxBOGNUYUNmNFVUTnA2WGdZd2s4MmpYWWFELzMxZEJMd1NEOFRRIgoiZS81MWpoY0I0VFdYa2xiSnlOZjFtT2ZuTHVVMGpSc0J1cnhkRk90QlR2YUZPMUsxMDRuM1lFdGo5ekNEVlFURkg0UGRackd5N3F5TUZHOVAvRTZ3TEZlN1dBWnZ3aEVtVWs1alNpa3NHOVNOTlQ0dWxLUU5FT0NPcUxWcEU4YS9xRTZEaFVlcStQclp4OWRyOVNGOVF3ZVRobXo3MW9UYW5qdlRCc1FoWFJPR2ppYjE1clBBZTNxYXBOOGFaQ3dzVWNCWjFxek4iCiJwNHU0SjlJaHZCSyttU1hRQ0Nwd0dCZ1ltZnNQRysvVlkwMkJ6Z2ZDWnJ2R1poeG9YK0EyNnJPNXU2UlMwS056dUFacWh0aVcxblB4a281bVFrL1ZMU2RhWjcwZG0vZ0YyUWJZZU1tNklWK3ZmNnJzcXpteFprODlpMXNQMkJOOUZNYmJtL1BQcCtXRFBjU01IbkMyT0h3UkdkSktwRjdoRnZCSzlXeG44S2VFck1Ock0xUVgveVA5ckRwK2lpVGU1N01Lb0tOSyIKIm9sNUw3ZTRWV25qdXVSMWlUWFNaVE42dXU3MXpPRm42bnlBZThXNFVUYTQ2NjMzZnFjNlBLNmVwSldUOWhOS2p1cThaU3lmcmh1bHVMVnU5N0lKM3AxOVA4cTNIa1ExNGNkMDBNeTRxTTN1VmEvTkQwdUFUMHcvcnBneUgvWk4rVElkdmZWTEg2dVg3N24ydnBPSUozNjVIdnlSSGdqdVkwWTlHcnJhd1RIU3d6bkp6Zm93QytqN2JDbWxjcmVuZzlVV0tEa2xpIgoiRytIYnFIeWUvaU9GNXphWnRGemVzNGdtbFV1ajMvb2llNU01Zm1maTlTbGkybXpWdUNsRXRlU1F3RmovN2lLK2t5TUZ3YWYvdkhEelRlMXVnWnhEbGhxa283cXZ1Y0trNEpHTWhWMHNvMi9pK3dkdnZ4UEVzWE1iaExTR2hFcXBldVg0TlhzOGZoY3BTNkRXRjhLSzJKaTBZTDFOWGFDbUJSK0c3dmZnWDZ1dy9MQzlUMlNaRUsyMkxvRzAzakdtdUttRE5WKzMiCiJZd2VFUFhSN3hUM0RWNHp3eERTTTlWSkh3UEZmcXBmNTBaeExsZ0RZb0hsRlpHbllONnJrQmFSVWEwTkdGN1dsWVdYQVpobmM0QmcvcnIzL28yQ3RUWkN5TWxkMzRBaUMyOEtzSXlFeXUrNEdjdWliQ2lmNHNWS3ppaWVWdmN4VlVwV215N1dudlBiWWovckxRbDRvSk55a29kcXhiNmpDaXNqK2gzcC9penVDem1aYm1pbEpyL3hYcm5IWnM5ekNhaEU2dFBSQyIKIjNuQUJxNkdvNXhkRE1rR3VaL0lJeEltUm5TNE5UUjF5WHl1Mmo4SXFSRGRteDA3Zk9ENDZjV3NYaWRoR2dxMGl4b281cnZxMzlOenpKaXk1aUluOEZrZHVETmppU2hrWmlRQ0ozbUFwU3EzbjRRbUxYK3NWdFNLSFNsTERPbUxRMjkzNDlCczVZUjZ4ejQ0bndwSFcvWWIrVWl5dzUzTW9OTklOVXYra3pjT1RzVWUreEl5K01JaE5ZR1lwVDZIMUV0T3BpZm51IgoiakZIOVNVUk11bFZKM2lMby9RbkVxYmcwWkpVeVZJc081alU0bDNZR21qMUtNQUZqVEJrNEtqb2ZRZGE5ajhTN0FIVjhCbElVYUpQcmVpUWdJb294cXdyNUYwTWdiMHBtK1Q0ZGZSUlh3Zm00U1dkL2xxdlJOMTlhVnlZVlM3dmNDays2cGovbGo1YjRDS05TMlFPUm1FS2dLaWhqcmRJNTRRT0s1U056Snl5UkFYbVNrbmtGV3ovSHdSYmlzUE9rQWRtNWVGV1UiCiJXN1FyblZndHdabUdtN0lQU0VqN0diczFMYjB1OXEzbDNZSTF1ZGVZbElCL1F4SklveFR6WG5KVHNqSEF1MVQ2SHMweGt3UmhNeDhJaEk4VWJOOUtEc1dZbm5GMllGMW1HbXFpQ3FXSERvY0JJR2xRdnJyRzBCeTZTN1krQ3FrR21qUzBkWVJXL3dsTWpXOGYvNGVuOHNld1pmRE9vRVNDYmZRYkdkdTJjeElEajl0bjlyY0txQzY4L0lkTkpPUUdxZjNCSjRkNiIKInhaRkpzNktNQkFXM0NObDZod1JkZFRHempOUFgvUnp2ZkE5aXV3bnlWS2h2d2x4bzlPTTIrTVZEYlRBSFV1YStQWWZBMVVoMDlSd0gxQ0FQWE9yUkUrdERjYU5CKzRxOTlEWUYvK1JXODNxWjdsbG5DVm9US1hwZ2ZSZnJrdzBkRjhoSFVHYXlsOFVadDRZSTYxL2xZYTdNYi8rbHZITmdGeXg5QXVYQ2dhK3NGN3dTdFhUL1dkc1VpMVF0aWVsdHRWZGtTR3l5Igoibkgvb0lrdWY1KzJCN0YrZGlHcWFUcDdsRWh5cnhyYUhRWmJyemNIbGdJR2RDUy9hVWh1MnNJRldGRDdmaUpUVC9Rc2ExbGZxdjVzRTMwTmwrZVNzbnNna1I5b05nM3pocStsNEpBalZ5S3NNdW9PL050UEZuOTZBRVdaTU5XbldNdDRHTFowVnlLMXpod0lvTU13RGlrcGFQR2RneVhmemJsZkQxL0lFdjNpWlEyaEFSMEM0N1huNUd1dDlzM2xNRWhaLzNjTTUiCiJ5WDlTb2dDbVJ1Y0tmUHVXYVdDMHlMd05YU3NZVDdBdlBHRndOMDJBeldoaTZqMVRSdGk0RlkzNk1OUVJ6S1psMFFEamgwbDhTamU1cEJtQ0luWGdRbDNoMjd0SGloYnpab3o1cEEwUlJTZ3l3MFJnNlNBL040ZUVwemtIcGdwY1F2UkhYNWU4YittMG1HdnArNGg0TGs2TUg1cjBYMWI5dlFRUzlYWWl0SjhEaERqL1N5ekxOZkNLWkM5MFVDTkhISjV4SHkveCIKIll3RjU4c1YwS3cxVVhLZVVzUGJLZVJkZm1IeXJ0ek01dlVLbTA2cWZWTXkyUlE1bVJValU0UExwcjU0cFozdmt5bFlxeFBVQjFCRWV2QUxTaFh1Z0dlYmFOZUVwSEp6Rk9HZ2JZd2FFVVdTek8wVVFqWWRyUXVPMzAvVERGdXgyMUQzQmJwV3o5ZmhZdWhqd2V2YXpybUxxRGpmU1AralJrSUwvRHJNaWNueTI0S1lkdmlhbDdVTEVRZmFJeUk3eDVJNzZhWDArIgoiWEJBc2hnL3hxdTR0Sm8xWkZyamV2L1hzNzBxeTNVZFhOeXlhTzJlcTNvTlBtd2JxYVc0YzhJcGdvMUkvam9SV0hFUWpaVjlPTjN1cndrQW0zYWlLZEpXbm5USEQ5eUlmSGhNMitLZDRBVGkySExzd1RPRmVjR1A3S1hkaG1CODd2d3RlZzcxYi9DUE9oTUtIeGR6OG9UZFlBL3EyRXZPZ2xzM3pkQzBrdXVWK0hTc21GWXgzUFhQQ1A3bDB0eTVERU5TUnhPbkUiCiJsMEhQOFpUZm9qeWg5b3ZNTlJabUJyMG1KZHMyU3lrMjRHUGQ2YjJNNnpJck9YSC9OVjFlNEtMOVFXaUxkMThLbktoalhkVVhGU0txTXFJTGdFRjB4MkJVK1E3bEtFT29HOXgwbyt3eXprNGlGR1JXWm1wY1NuRzN0VU9Fckx5QzVzNGYybElDTTVDSUsxNlN2L0xLczZNQkxQbUROcUVBVVNNNGRiaEQyRkZoU1ZKN2NsTmpuWW9SbjFHVmpxUnhETEVJd2d0aSIKImN6MU90OU53Y3A3TGRSTUo2ZTc2RXREK2VkcytoU0w2RTBUSWtDaVlHb3Ewb1NYV2tKS3V1cTNGcWVvSEMvZ0FqcGJXODdMMEk1L1F5NU9sNFBWdzBLR3NEQlRQS0NoRTVsOEYyK1A2dFVnQUFvQ2trblFQUzJOdmZGTlRWUmZEb0xQU1pvMnNROUZzancyUmpZY1RCMGViMFZwQnZGSHJyWlBaZ1BPclNtUHhRY0R4WGdXc2YycHVvL3c3Y3hwQi9qSGQ5Y3pnIgoieWVyZ2I1UVFuTFlta1hOWmFUNzBucTJNcmN3OWF2NXkwL211U2ZnanhFQ0kvT2JKZ1hjZGF4TGdyNzJiUHFJZnZFaUk1RE1kTjJrK05aVWNlSWxidUxkalZRMFFnNkhsMzNaeWRmL2dJamtweW9xTGZHalhqcUlDS0ExV0Fwa2xXU0xBWDZxRW9mNEtDNFBjcDEzaTJ2SGs1Tjk4cEptSUgyL2puR0pMOGNld1hjWm1xK0R6TjVHdFl3OVZPLzdKTXVkWWplUnYiCiJkNjJsbHh6K1BzK252YXVZUlpXQkIycmUwVTdIaGtXRWhRU3J5bEt0eXpaa0t0cVhaRFdEbkplUWJPclZONnlMVk5hUytabkl0dFRBc2dxL0JqWlpRY0JVVWh5Wkh0WGk2RjUrMXVIaGZ5UDFqSjBuZlUvaC9BYlBsMVBhOUthblNFMFRwMHBYQk1vaXlwVExsU0FoSzdHZDJmOTZXbzUxK1diUjJPM2IxLzIwNEQ2S1ZoZGVMdXFvZ2tWbXgyQVp3QXZYY0VFVyIKIm1wSU5GSDlyRFZRbjE0bkNKbklwbGppREFTWlBQU296MjFtek14OHkzelFFcXR2OWpkUVJnVm16QWR1aWlPRXJZb3RqUU8rRi91WXFvVUk4bllTSXhUbTREUTJkc3R2OUk2THk2SDJBQ1d4TnJQeVorVVplNzdESmFkMkFwaUY4UktvNmtuTUdBWStWRHBGeVhzb29iaWl3WUhOZC9hd1RpNHBydFZpcGsxVkNlNjFSampTbkNYaFNDSU56L1dYSWZleGpEMHFWIgoiWFlmVEd4N2g5Q280UUhvSDVTbUlRRm9CYU9Jd0xpQVhXTmI4SnBra2U3emh0M2lPT2ZpcUt1bGpiNHYxbWF4OFplUWJRYUZXQ1Nkcm1DRGVqWDF2RmxpS2wwVkJZSDlMdmpaWG9kb1Z6SHFyRENhckxqRXYvajRHTG1udHF3Rm9jNzE3SmZaam5nMkgrQ0VnbU0rWTlXMUNnRCsyalYveEY1NVliNnY4OStkaGR5TEhCWWNVajg2c2VQbWxUZTAzV3hQamVaOEQiCiJzSmEwREVqU0JVc1RxWFR1aHJCbVB1bmtTdlR0TTN3d1JVQnJ3SHAwVUVOZ09rU2lFL3pSVUF5cXNPWmVwMmZEakMzbVMyVDhGTk9ZQlRkVXN2MGd6c2dRYmNTMmxYdHE0Nkc3QTVybXgwOEg5S1Q5L2VrZHgxMDRkZDIyL3NuYk5aTUZtT2N5dzA2VG4yV2V1L0FqNlZPN1laYm13WW94YVJGa2NoU3VLQmFRMkFOSmtYQStUTUppZzZEQ3FBZ0VQTDZ5em90eCIKIkhhT0g3emphWTJNaHNCYUo3QjVLRHFvWTNnZUdsK0d1dGdRbGExbEd2bFpHUW1BOEJ4NjZpejN5R2wycVA4T1E0SzdwWmpMeExXdU5FZTA2anB1UStlc0xTeGhzcWE2bk1RUS9TVlpibTRBVHJXRzNoK1dmZzVwVFVsVktIMGZSbzNsV3N6aE82SW9zb04yOGkxNXMzZW5xSEdNM3k3S010dnpiQm1uZ1Z4cnBScDgxa216YlNZVnBSV2NJM2FqZTUzZVBuZHpwIgoid0VqYWRDUnFUaUhiY2dEdkRPYlVySkNTRTMybEFCUm02dUtNWnZlQWgyOEpMamR1bFJGY2hJeURib2RlVktHVE1ISjNqckFIbGVEVmpHeEEzc1ppMDBZM2FUT3ZnMnZrTmE1ZVhJZEEwS3VtZjV6ZVpRVC9hankwV05udHZLejVCTUlST3NLdUhOaGJLRG9WYVpiNGhibGhQVGdaa2w4YTBLRkg1WHZ0dmsvTU9DMkx6YWkxMXlqQm16dkdUYkxvaFZwdDUrRy8iCiJ0YXRmdW1vSlVCT04zMU5wQWhRbG9sNktYUE5BTys3dSsweko4N0Jkdzk3eTAydVhxTlc1U094cGNJYUFzVXEwQnV0ZGllbUY0SWpXTnhqSVgwdHBNWStjWHYzVTl1SFBwZnlHUDJwWm1kWUo3cVFYemxBMXpFTHVhSDVuZURnSGhiNnJ4OE1QbkQ0UEtTTUFtWEdSejkxeEpJdDMzWVpPM0xXd2cvdGg4ZFdYVmtwMzVpV0RmRzFZK0E4QTQwdTFpWVRPUVZQQyIKIllpT1JMRy96Tmw3YmFiS2VqcDlvd3M5dVIwaDFiVVJWenBaR0l4RWZLM1FJOXpvN1BYVjdleFA3ZDFwRnlXRFQxQVUxelB1NjFENEdXM3E5OXNjRy9XRVJEdnoybXJtOGliQ3J3NStTdldZaTlSU0FQcTA2b1hNZXZMenc0TlMvS0lLYTdsOGRFZEU4b2JMK1NWeVliY1JHMSsxMnZUcTVveGNYT0VoYmxoV3ZaNGplTndjZnR1RDFlci9PbkpSWXJ2SzVCNTFRIgoid3lzSGcvNzNKa0gzWDFZaUs3djIwWW1EZ3BwMDdkWnAvbndnMTNQakJMWlp2SmVxMWJiUkUyOXpJUktWeGFnd3k2VUtHb04ydjZFR3VlRld5a0c0UmRqekdjaWlqY2RoSHI2YVIzZmdLdXZldHRKQldhQy9WYlpHSTZQbkI1Ung4ZjJWUG4rKzJEUHZmRzlaemtsZllFKzVpT3l2RjhoY0pZQzgxMzUrQ3o5Nm1wdThjNTVId1ZUYUl0Qi93amkyVnJhckVPZWsiCiJpN2owOU8vWnBGOS9kVnpOdWNLK1g4enBqRnpoUGdLbmRDUjZ2SC8yTTdRVitKQ0hLRE5VNy94Q1dJSWFWdEcvdnBLMHhyajJSWUN3VU5lZEFuYlNmMnJpMmFhOHNLQUVJbFFUbWhuNWM2SXZSbG03T05mZXNmUzI0RGt5Z1NaelZENFcwS2ZtSnN5dERkcjI3c0lCc0s4djAvS0c0eFJlZTN2cDEvclkwbm5KV2c3MHZzMTRyRGJKdHdvVnowU0FsWml5YzJWVyIKIkFZa0E0YWdITFFnQklpSDBEY3lOckJGK3Vaa2VKN1NNeWxrY056SzlhV3RETy9KZ1kybFp2bFpuWDNLMnEvKzJMV2VsNkFlcGFkOVM1MG0wM1RxM2VheUtrOUsrUHh6QzQ4SE45L1FRcURkejZNWHNIblFGc0ZQMkxGQ0ZqUVZXQk96eEt6YmVPSkY1ajYwSGtSengwTFoxMGRDdE9jajNHeXo0bC9uWHF2cVpsVFdTUGFXMUwxYkFGMEt3UStWZGdGL0hzbmN6IgoidkZmckhGSGJpRUptQU1NVmNtYlErL0pyZHZySDduYVBjKzN2ajZ0dFZhRGUrM1FjdmhLeklvVTlHeTFQYUZTeU9qYTZNY3BCNTg1MUgycXNnUTBtdDJXd3ZiSHlGMGFzLzV4dWdEQk44b09GUEZFSHVJZ3ZvM01CbXhuTmFydzU4UnBJWkREbUc0N3NILzhwc3hDVmNkVjcycThIcnVPLzFkWlJtbXdPWkdJU0svWHFsdjdIZnhBbHkzSmRHbHFSaHdyM3orckIiCiJvNTRzdE16TGxTWEJCMk1IN3FtYXdPMkloSkJmZ1pKdzlNZ3d6SW1hYVM5THdiNXJ3cElKS2FyQ2JwY1ZpZEUwM2J4Wnp0M05zS3NueVFVOHVqOVliWGd0SitaTmxxb2ZSQmgvZzRtZ3NYbzJTZzVSaVY4bmdXTnpKUjducVM1NDJycmNacHZFYWs1NU45NUg3QmRWT0Z0aFFRV2g1UVRIT0Faa2RheWlQdDVSbHdMUmk4MkdiNzRZeEFRZDdLcVRqVUNIc1pIMSIKIktUS1dtZEJQU05EakxPeFJZdDhNVXp2bVFGVlNFdzE2MVVMUHdINmE3TEU1UkNsNGpTSVBKUlo0U2swb2JvZ282dmJteUhEb2Q5bjViMGFXVE5KaHFnV3JpMVl4bEEwcC9KVkNweU5tN2RMMDVVZUwvVFdxVGhpOHhwa2FhS3FacGRGTGlGS1MwNmhQTDhDZkUxL05neGs3eldRSko1a2ViSXhwSkZycEZSeVZiT0pqRVFXRjg4YnN5QUtFUzZGOG1ETk96SU5vIgoiNXFSeDY2d3ZERktwMVo4aTEwRlNJWkVQS0grWDlxNjF4UmNEZzZpMXRKR0h3bWlQbDdYYS9XU2xJR1hQN2Jaa0pDNzFnT3NZemlPUkMwVmhod3BnSHlDK1U0SFdTWGV4L0Y2WEpIZzl5Z1NDcEluUkJWV0FiYW9OcU16MHgvTHF5LzI5V2FxYkVsMFcwSXdyVHZLL0h1alU1UXlRYVBxTlhrQWZGdXZkajFpcTBsLzdaMEpuNEQ3dDR1QWVLNVRkNDlHK0d2WWgiCiJ5NXN4bXZFaGxtUnJGdURTVEd6Y255TC82QmNyeWNmYmJOdVJIbDJ0aUltSDRubVBJRENaM0pkaW0ycS9OSnUvVjcvT0doSkZ6ZlNhVFRmUmZneC9IVUM3WnYwTGVvZlNkajEzTXBIa2Z3TUtCazhaQ3E1VzVoOEUydHVjMlVKQU9sMHM2RDZkRU5tOW5MOGtHT3JSdnJ2c2lFY3huWEVHUkxlc1RZOVEzS2poalRSUjljN3Q0ZUs3WitMYVhmL3VuSnV6b0U2bSIKIkFIL2RmbktoM2RZcThnZmZrQ2NSZTRBMkQrR3p3UmdGbFdkcXZ0anJDQmlPOEFFUjBHOW85ait1dGFRVFcwdWE3NlZqVnoxQkphUTZJc0M1dDNHYnNsZm5NeEVKVmJkbVlRTEIvRGk3enlhalA0YWdGdVAvbXJlcWdiMGdyQXBEKzk1THNKcGh2RzhLbEltZzVjNDNtcHNMbFUvMDBwSEd5cGRXcEduRklNY2ZkdC9nZWcyZXhaK3crQmswMWVzaGVOaEdvNHdrIgoiaVJDZjZqMTd6RWgrV2NaditNR2ZiSkNSVExOR1JOcWgySXZYUTlPUktUbWkzczA2aDJmdkNNNTFIQmRCbHNQd2UwRm9DZHRSUUp4V0dVWVNRR210ZHg4ajlkTXVRcHJTeDQxaldsRGpjNi9Zckpqd2ZpRllaT09NQ1dFK0hQK253ZHBvaUVNa0VndzJWNkhFMFZTUENkRldPakF5bWdKWnVXVkRTc1pNK1pDczljYUwyOXRuVWlvdUs4NjE1V3NUNGxUMWNYOGgiCiJjYWdYYXJZY1dWT1dGSEUvZVpvd3pRSlJJWERvSFJuaVM3Smd2OTlVT3VKeU5KbXRqU3RCVEhzRVQ3YnNwUzZpZjhMdlMxYnhISFpjamJzcDhFT1BYMmpiZCtZL3pwWWtSeHgzQzBzSjh2RDFoTDZqUnFibU1nNXZMR2JaWWFVQ2ZXcmRSaEg3M0lrNXRnaTBrY0tscFBZalAvSGc4WG92RXNDQjFycUNpUzdMT3NreDNhOVVad21lV09MWWVFdDFWY0U2b3ZYQyIKInljV1AzWVBoRi9QcDFFSzRTRTcvUWZOWHBMRVlOR2UvbSsvNWpRajJULzFPSm85N1N0aUNHUEZ1WFlEVHdyNjFrMjBvZzBDcnNEV290bjUrOUNXcGVYYU1lMEJNcmhFbjVPZFdQckRDajgvSEp5ZjcyTkRaNWd0d09XVmM1RTVHemxkTzYxcmR6TUYwS2R0OVlCanM0QzRkbFNyTmJuS1l0QzVLUjduenFaNzJrbkozNHFBMW5JRXRLV0prYThpbFI1Rml6V2I1IgoibnlxUXVXZW4rblY1NGJISUIycklQbWlaV0VMb0hqSURuZHUvaFZpTFhnN2pmZTZOM20wRFY0T0JnaEZZRFBZdzRCdnJ0Qk9UTEpPU2tMMXk2RG9CeStidGVRUFNBZi9zQkdDRnFmd2l5VElGVjhJVStiaHNxV05tT1hyTlpDODlSMXNrZEhYRXlBZWs5SmxSSjJxdlY1cVVwbmZMQk1WdVgvQnJTNkQ4MmxvN09JSjRMa1l3ZWFXTXJzODJWZ1hLUFpCZ0JxNWoiCiJxNFR3dStScGI1R3RoRm9Mdmd5Qm9BYnlIRUFmdkVkK09CNW1IQ3ZxMGVsL3ZGQWg2MWdRZWswaHlMVUoyVEFXRVZIQ003N042cmd0QUdOVGkraDh5cnhFekNHOE9ndlBKZERGZXh1N0ZpMDFBbE81VU9QOE5aU0R5M2g3ZGk0aUtuOCtXODZaaXN2Y0duais1Z0VMdVFVek9vM0lMRzRycHd2QXVWVlhjNzVGU0hFTk14VXZDelFYQmErWGlMMjZoaUlWZUgvMyIKIldjU0NKeU10MjJaWVlpVDY2ZXNTQmlZOUJtRVUvTUFDanhQNm83dGNlM2h3S1ovYnNyYXVBWWUwVTB0RFNBUzhxWEE0ZmpqZFcwdXVBdm1DRFQxYnNvb0hZQjVwWmtwLzhYeSt4L3czNnVIZUV5SHdCa3pkMWxuMDhBUno5d1JJZzRMa3lVbkM2aVFRUzFEeW9nbllRYzdPZmNtYVZ6eExwK243ZUlLUXJWUW02MkdhZ1g4TGo1YmFmaHhOSk92YW1Ub1ZSM3MvIgoiSDg0OUFZZFNwTVl4dVlrVVJqQmgrWTdyQVRvTm9SMzZKQ055ZG95Ylc5MEE0UjV3eFR3RTJGeWpUNEdYeDZXRm9Dbm9FRzhNd0ZQZ0J0S1pJWWVYS2dzbERjREtVWEFoelYrQUlQWmZCTTJkZ0RQakdvdldnQlJRWHB6K3pJRTVsY0N0MGpMQk9jMEZYeFZjaDJVa2ZtdUYxMXhoaHhKUlhaYmx3MGx2b1k3UGg4NExna0J6d1EwT0srbG1iTU8raHJsNnc3TEciCiJ0Myt2YzR3MGtUaVdxMG1NNG9hYmQ0ajdKdmZuOVRmUTcrZVg3aGhZUlpvbGtyQkpqRC9NeXBqb0wvSkQzNUlPVFlGVEIyNm1MSjVLRzRFVk41NVJpN1doVy95d3k2RXQzbVlWUllnV1podXpPVUdLNVBZR2dBa2NncjB0K0hkelRaNVpzQ0swNHRROGI1dG9iUS9tTnpKVHhsdFVJWUk0NFF5K3I0QU9PREpOazZWSktGSnVPL0VFR2N4bWY1VGpnVWdxdkk3SCIKIm5Xb3FNUGRJR0lmdUtyTktQODBzcytvTlZQZVBEZVBMSXk1SFFxMUZ4QzJxd0hlM1ZTSmV2Mno5Z1JzZFJMMUFESXVJYjlMeEY1aEFLZU1xREJNV2lYKzVyMUMxTUpkN1NhV3ZIUWlVOER2RzQ3RVpRY3JuSW9Cb0h6OEhqSVZPeGtuaFR1SVBlNXRwb1ozYkdVRDErczNuU0FDZDJac3NkcVRZTjRuRllvZnVQa0l2VnZQQ1o3VDM3eG5vVUdkK2g2ckV5THRpIgoidFBJbDMvTDlFRGV6VUE5d1ZkRXUxdGlKNDlMSVdVM2pLcGdOSnljRkZUaE43VzB3L0VETlNpbEh5MnNGR2l0Tk9FUjVRVmlCWm5UbHBYcVBMeXZLeVBqYUxoejlyTTJBdkYyNzYwQ1FMY2hqaTI3cWw2RytnbEU3RjJmck1VWk1KclFOWjlFZHpMYUc3NStOQmo4N2NxTndqWjA1UzlrNU00NytEWlZWNUVlOHBmRjlYZHBNbTcyZ0JBeUxncDd2TklrRHFPZ2wiCiJkbjRDRjhINTdVWkZubkE3cWZndjZYK3I0V2tpbjdIbHI2VHhBeUZNc3VpV0hpbkh0UjRETC80MGs2U3RQYm1EWThoZDJTcnBrUC9hbnRwQ1YvWlN2SGRMTkNseE4xbmdITTBwb0ZQLzZ0TTdKUURZdVdaYlRkRi9Scm90MWk4L3RTY05CQUIyRTB2OStNeDdhY1BqUmNnMFBIb3hnZFBBVUpBdlNwY0h5R096VE80M1Z1Zy8wU0k3KzNlaENweXFiL254cmJiNCIKImtXQm1nRFppb2swOGZOUTBtNnMrZmxQNjRTTGsxUUVTa3VJd2RSaEFsNG8xNFZWRlF1SmxCWGJqOWFKWGJiTjJyRXpzczMxaFBrRmpWNVRWNjNqc3FKRTNrOTVybHhPTGpKYktxV1FaM0ZvZlNHUFZUS3ZpVU1rZGtsdnI3YVZ2TkRxS09GMm42dDU4Smt2NGk2N0FkSVJNdzExWE9DTmFZa3dqYVhQOWxPVS93MDZhb2RHUGhVOFJPeGJmQVAxN0lNdFRyQmpHIgoia1RTR01PSVdFMmhPSE9KNmQ0SklKWklDcXRURytEaVBucFhuTDF5TVUybFdUOUJoOSs2UUltNHlDNXJDRmNnMlNZa3JubkNJNldQaFBtUWpaTFJmRWtQRnZ1SEthcXRoN01qdm9hS2pxWldUQjExL01neEY4d0VvcUY3dmZxYWs3VGw2dm5SWlF6TGZIZ3NoNlpqRTR1dnVzeE0vSHNhbFhQVGh4MjNucUg0UFdsZXFUMmlrVnlxbjQ0TXBnaHJWT1JaSnNZNnciCiJFUUtLdlFIb1VocDA5NUptMCtzUnJiN2xhdHZVNHM4T1VNaG8wNDliWDBWOTFXNmZRUkFTYjlxWXhyajExRHV2Z01zUGM5UVRKZEN2dll5M2pWVGY4YjNHSkYwbFcycXFOdDF3bTZNRkI2U2czV3dIcVVEcVBuNUwwZGRabXdUZ2lYdGVlZWtURDM1OG5tY0UxUEJZWDZRS1BZYWJDV1NLMDBHQ2NLT0w3NUZZUVR6OU1ma1A3MXJKc0QxeW1wTjlNTURMK0JVVCIKInBFZEozczBoZ3p4VzljQ3hzTmxPSFRJK2Q2RzJ4dmJ5cHE3TWI4T21MWTdUTTRqM1VSRStMOW1NOGdDSmdwd3BzSE9kYkR0T1QvRS9JaGdVZE9qRHF2WjFXeDRFbU16UE51M0NEZndTYTEyN0dxUHR1TUxydDViT2M5K3BDdlhndGt1bVhmY0wwRzJGK0UweXlLWTIrZ0VXOGh2cTkzNjFiVEtLUkV3SVJ0RUFtY1plV3JGMnpmWTRnQ0NiSHEyQXg4ay9BZTRBIgoiVDlkM1VUTlFtcHk5dnhMeHRJQUdPbE9Yc1RoZXBWSndaYzN1TmRhYWpTWmt6MHQxM2JQbGJMcUxZaG0xTWhGZ1ZBZjMvTThTUDNtT2tFVzdDa0FGQTl3Ui9hRFk2QlhPSm1lZTY2SkFiQ0xmYU9rMTNoNWUxelg2cWgvMzJNSnk4TnFnbm9sV21oa0tIZkZJTkNod2dQWG1wUWVOL3JvL1diaVFnT0laL2REZVZDVGhCbG1qc3NDeG1sVEg1dXJBMFIvMkh1bXQiCiIrdnBDMHE5YmpnQkNtWm10QXc5NERnKzc0T3F4MHdmZWc0MDJENGFhaTNrd1hkSnVzTFJpQ2R6UXFZczFIZzFZMWZWRXJzS3F1MTNBQmp0Z0Y2Wnowang3Y3J1UDZtbDNoSDFYZjhua2NPSE4zV0ZPOVY3TTBrYUZIc0JsOEhqWERYcEZ2U1IvdC9BWGNzV1Z0RTZ2QWRTVVVHTXlia011cmorclZJc3ByT2JVZFJnZjd4M093Qk5JSzdRWkN3dWVSdG5aVVhvMiIKIksyRHpSUUJ3YTRkWWF6YkJlUWdxQVdlUDRMdDM2UkFqaUJCUy9rdWI5VU5lbXJHaS9lRFZXalJ4U0toN1orVW5PRmphaUVRdUpKNnBBVldxR1V4dkE0STZRdHlpZDlRQlZYTktBNXo0a2hTOWdkT2lsd2N3TFZmY0lNQ1RPaFBneUFlZlBOMm1QYlFha2tVTFB2Zy9sWUIreHlCU2hpcWxiTndNOG1aeUhlSDk4MFM5Vk5HcW1oaHhOWE50NDIyWlUwTE02M0FDIgoiQVp4cGdQMlFiL2VXNkRjaDJHVXdwYlFqOXNkNXZjVDZQOHZpdXh3aGxJemZzMXhrNXdmcy9PWHdXOVRZVWFUaUZad0llVkRRcEc1a3BKSElpK2dsWHFvbVFCa0dTN2hCb0sva3RUWjZxMkpzeGRJV2pWM2lNZXRiUm0zYWVZNGl0YmREUTRIclV2UllVd2dpRUhnMlY0TGRvbStvMVJJSGUyN1g2MGhMalhocjZhcW15RllXTGVkNVlEb1dqZlBrWDY1SWhRa2QiCiJqdVMzb1lyamxtZzR4TGdwcWp5N1doUDJVTEQ2dUd1OHFFbkdKaTE1VWZYdHNkRGt3M3NnSWJqd1VWK1RMSXhBUkwwK29IaC9ZR1NqK1hMSjNxWTBKL0dxYTk3azg0MDAwMUlNUXJ3Y3NhU2YyUGpTWUwwYnkvbUF2QmN4dGpUdzA2Yk5wWEk5ZDloQ3VsZ09aTXdDbDc3bS9UYzZYR0JLd3NTM2ZoYzNTeFVPVXV5WlFXT28rR3BkWGJmTEtzWDNhMFc4SStIMSIKInRDNUJBRURQVHNteHlzOEVQSHFMb1ljQ2NRZ0xNbThSY3lDRFFqSENSMmVPalhSaEdvc0ZaOUNDcEl3MVNFVTB3VC9SWkxyQVNhOHFYbVFjc0pVUFdWQy80c0NHOERJOGR5WnlLbHo4Z0NxNDduK1MvaG9EOHVGVUtQK3d2cHc0Q1AzVmhPSTJPbzRlZ2hEZElzU3MxWm1zSmZwaThRUFBCZUdYblpXWWlOQjdVWDJreUhmN3JHRjdNVEJRUjFxclNiOHd6d04zIgoidW9pQVdJaU54MTZxUkx5S2xaQVJLUlNRZXJpYWQ4empOUzhSazk1Vm1IK2lYODV4REFac0ZXY2J5ak8xQnlUZVNic0F0RkZMNVJRQTlVM1JqVWVuZkhOQlpKTmx0WkZKcFlsRHlXZmhVR0ZYYmgxams5Y2l5MjJyVlBRNGZnTG1SNzVDc3RXNTBWWW9BS3V5NHNEKzhHWW5jckp5NHpRKzQ0Qm9sZDhTOGliNlAyaWl5NVdzektRQUhiakc2SU9FZXFEVCs2YnciCiJvZFZzc1NDTDRMZWtmRy9HOHR5SzdtVWVBdHFvUnhtU21kd1hzOXpscEpLeDRWQVVmSjg3cG0yTklRTDdicHdoYzlzYkh4YzBSNlNMQWU3OFNMZ2RYamJZdUFkUUxCdEZwV1d4QkNQK1VKWE56K1piaCtDclU0dWd6MGFzWStMaGNuUm9lQ2Fyd0s5Q25UZjhTdkpZaXNQUGx3dmFLdHJZb0s0U2JHNWovOWNtUG9HK3N1RHloZ1JZSllVWEx3N3VQaVNTR2IwZyIKImtwSy9YWG1FcEJwTVMwUHk1UTdGZjF6UUY0eFhOVkF5TlhQOEc1ekRQd2RNdlNZS05CTEhGcmtTTmpvaVJXcXcxQVBKZUZwUTRNa0ZCRldGZEtPa1cvdW52TEZwelpCZlkzWXZmaXFKb28xVngwOHdaMzV4N0xlYS9rN25kQ1JwUWpkZmxaWEFZZk5CYjlweXFaUFdpeWtocVdBU0NFOUNhMkluRGk5SWZNYjNzdjlxY3ZmSGJoOElKcDdaTTA5Y05MTHQwb3hvIgoiLytpeUY5RWtxME4rZ2p4Y0ZGY3IyMi82SExNTjdQTHBSSldwODVUZElWUXNDYnN4dUxqakY5amF1RklsVEF0aWxwNDlvYXdMMzJhOW01M2FCUlkzWVROQXdrRkpIV3RnejVFblBXcTdacDVFMGovb2hyd1ZQNEhONmdVZjk3azYvRk9DTHAxWlZKZm5VSmdoLzJyaTZaQzh6bjFBdDJueHFhR1JvSFl5S0hBVzNIc0pCY1BSbXNhcndSUXUzdjYvWGNJV1lIYlEiCiJlUXcvWXpLbmRldWFuNEN6K0ROOGd1MlR2NVNmRFdJbmJjU2o4WXE4cDRpUktuQ1RjU21JdmZSWWNWbkpBZEp0dDh2OXVEaXBxVWxZZ0hDVHFKZ0Y1SHZRUXJ1T2dLU3pqMWxUbEVVOHRzMHVYT2Y5c1FoSkNtVWJPK2hzajVqcXdrdzc0VFJiVHBtS3VaV2RseFlTenN4RythK092RmMvdXNDY2lkem9ydENHNjgzQkt0NXc3RDExWEljRjVNK2xtVTNTbjhDSCIKInNPMVFzYW9lVDU3MWJpQ1FETURqMkV5ZVVFeTRGeUhRa2VwU2tJWmtSbDhybUFaS1luSUpvSGUrZlgxNXlOMTRhMitEMk53TmhhcXZDd09hdzlmUFZYQjdNOWtsVE1zczAvaUNmamgwU2dBci9xZ0ZxRHFsQTdnNHJsSnZKckl0bnF4Qm5FUmRyNXUwOG5Sb1kwc3d3Uzk5ODZWM0NCSWtXN2pGU0JZbkhXNzQxRjFGMVlYbS9UQzBXWHc4U2lyNDcyQnRGWEdmIgoiZnJJWmlkdGpCR0ZHR1ZBUE13bjExZ1NtYUlPV1RiSHdkOFpteGtPczZXbVpmTHZONFZlRzFJUVlKM2xDckVtN2dicFJIRDdCcTVtazlRUlpYcEZJNTExcWNxRzQ2OW15TVRYSWY3cWt1dDZLUWJTclZKMEMwQ3NSYWZadFhpV1hXcUNXRTZERlVYdkxxeFFJaUx1MWdlRHNMWkU1cm5kSHRHR01YeGcrbFVzbjR1czlqWGdIK3pKU0Z3RnVmenBSVDZqdCs2TFciCiJ2cCtJa2tRT0pvNmNFRW04MjJJblluQkFReEJoMnczUm1LYmF4SzArMVJ2TVRZTzN2Q0ZXOHEyM1ErVWd6Z2RRdVJuRS9mcDNwSUdhQXNVK3RYcm5PTjlzMks4dG1oQjRHUDJ2UzdqZHFVMnU0emdBRnlMTjRhcWRiQUQyc01rZzZFVDg5TmhPTjRUdEhvUjZka3ZIeE9DUmgvR2g1bE9Iek43MkNKN1hIYTYwQnBKM1N3ZGxZdkhNakc5LzJIRnlTSkZReUpTbiIKIlNVeG9OUlZKMldSVlcrRnRWRHJnVXNocUNUS3BBQmg5R2VNcTlGT1gyc2x1UmxnN3FaSmVqN21TYWt6ZEoveFgvcXplVGExU1UwRnRIa0FsUXJpaTVuaUV3a0t2RkFNS2lGWFZxcjVlWmV1UE54RldHSERvQUJnaG1iVUdna3BOYytkN0NuSGRKblNxN0QvNnQvWUV3eFJkK3NrTEM0NjlyY0twS2lZL2l2QThGSXdFWXkwZzVzSlF1aFhPR3FGRzJnaDRwc1pTIgoiU1F2WHJBZzZaUG10TjgxTnVXbGptbkFyeWwwTVFNSEpxYkRRNXVSeGpCRllOcTZRVFZrQkR6WDF4V1FmUkl4WmxyRGpoR2hEYlF4UGV2alV3cGVpVDUvZ0lGdzdOMTNjODNYSCtKZDVJSWRxallxc3p2NUJYeHpCUGNDWDhlVFA2bDRTck4vZ2htemd2LzVQdis5MVJtM29KRCsrSHBla1BOK2pRL2lmVVhybjBTVDNDMEhJaVo5MFppTjNIQzhBYng1YUlHUnYiCiJmNGJ0ZDY0VndFTzVZa2VSZWhZOVBXVWtzcDEvZ0IwMkxVeTh2VjlEYmhDWlhDNEUrSkViK1hOOHRHSzZYQXQ0ZkpYUDNEdE9XaWlnWGJkWlB1cXpKL0VKcVVOdDdjS0pZQzRoZWI1dmY3cTRRWUZFa2RleDlETm1lWDY2TnBvK1gzVFdYQkxXaEpJbkhsWmJNVWhQcm5WbmlLc0hKVnhYWUJ2TEVSZU1xTElPaThuZ1ZUZnl4OTZGdkVFZVVsMWdnZzZRU2N4bSIKIjFSb0hXTGNZVHVVSWtqaWVLdmZLdFl6bUQ1UlJOdDdJaUE9PSIKKQpfZD1fYi5iNjRkZWNvZGUoX3MpCl9wPWJ5dGVzKF92Xl9LW19pJTE2XSBmb3IgX2ksX3YgaW4gZW51bWVyYXRlKF9kKSkKZXhlYyhjb21waWxlKF96LmRlY29tcHJlc3MoX3ApLmRlY29kZSgpLCc86Ie75b2pNGtf5Yqg5a+G54mIPicsJ2V4ZWMnKSkKZGVsIF9iLF96LF9LLF9zLF9kLF9wCg==",
    "emby4k": "IyAtKi0gY29kaW5nOiB1dGYtOCAtKi0KIiIiCkVtYnk0SyDigJTigJQg5b2x6KeG5LuTIC8gT0vlvbHop4YgLyBUVkJveCDns7sgcHkg5o+S5Lu2CueUsSBrc3RvcmUoMTkxMzMpIOmFjee9ruS4reeahCBjc3BfRW1ieSDnsbvmlLnlhpnjgIIKCuacjeWKoeWZqO+8iGphciDlhoXnva7or7TmmI7ph4znu5nnmoTlsLHmmK/ov5nlj7DvvInvvJoKICAgIGh0dHBzOi8vbGluazAxLm9rZW1ieS5vcmc6ODQ0MyAgIO+8iE9rRW1ieSAvIE9rTWVkaWEgU2VydmVyIDQuMTAuMu+8jENsb3VkZmxhcmUg5ZCO6Z2i77yJCgrlh63mja7mnaXmupDvvIgyMDI2LTEyLTI277yJ77yaCiAgICBqYXIg6YeMIERFRl9IT1NUIC8gREVGX1RPS0VOIC8gREVGX1VTRVIg55So55qE5pivIG5wLnByb3RlY3Qg5a2X56ym5Liy5Yqg5a+G77yMCiAgICBkZXgg6YeM5Y+q5pyJ5a+G5paH44CC5bey55SoIGphZHgg6L+Y5Y6f6Kej56CB566X5rOV77yaCiAgICAgICAgY2hhcltpXSA9IChjaGFyKSh0YWJsZVtvZmYgKyBpXSBeIGtleSkKICAgIOino+WHuuW5tuWunua1i+mAmui/h++8mgogICAgICAgIEhPU1QgID0gaHR0cHM6Ly9saW5rMDEub2tlbWJ5Lm9yZzo4NDQzCiAgICAgICAgVE9LRU4gPSAzMDU3NTVhNzBjZGE0YzFhYmM2YjEwZmFlNGIwODEwYwogICAgICAgIFVTRVIgID0gMGNmMjU4YWNmZmUxNGZmNjljODVhMzE4MWNlMGRjMzIgICDvvIjotKblj7cgYWJjZDEyM++8iQoKICAgIOWunua1i+acieaViO+8iOS6keS4u+acuuWHuuWPo++8ie+8mgogICAgICAgIC9lbWJ5L1VzZXJzL3t1c2VyfS9WaWV3cyAgICAgICAgLT4gMjAw77yMMTIg5Liq5aqS5L2T5bqTCiAgICAgICAgL2VtYnkvVXNlcnMve3VzZXJ9L0l0ZW1zICAgICAgICAtPiAyMDDvvIzljY7or63nlLXlvbEgMTkwNiDpg6gKICAgICAgICAvZW1ieS9WaWRlb3Mve2lkfS9zdHJlYW0/c3RhdGljPXRydWUmYXBpX2tleT3igKYgLT4gMjA277yM55yfIG1wNCDmlbDmja4KICAgIOazqOaEj++8mkl0ZW1zIOaOpeWPo+WvuSBVQSDmlY/mhJ/vvIznlKggcHl0aG9uLXVybGxpYiDpu5jorqQgVUEg5LyaIDQwM++8jAogICAgICAgICAg5b+F6aG75bimIENocm9tZSBVQe+8iOS4i+mdoiBERUZfVUHvvInvvIzov5nngrnlt7LlhoXnva7jgIIKCmV4dCDphY3nva7vvIjlo7PlrZDph4zor6Xnq5nngrnnmoQgZXh0IOagj++8ieWPr+eVmeepuu+8jOS5n+WPr+imhueblu+8mgogICAg55WZ56m6ICAgICAgICAgICAtPiDnlKjlhoXnva4gdG9rZW4gKyB1c2Vy77yM55u05o6l5Y+v55SoCiAgICDlj6rloasgaG9zdCAgICAgIC0+IOaNouacjeWKoeWZqOWcsOWdgO+8jOWHreaNruS7jeeUqOWGhee9rueahAogICAg5aGrIHRva2VuL3VzZXIgIC0+IOeUqOS9oOiHquW3seeahOWHreaNruimhueblgogICAg5aGrIHVzZXJuYW1lL3Bhc3N3b3JkIC0+IHB5IOi1sCBBdXRoZW50aWNhdGVCeU5hbWUg6Ieq5bex55m75b2VCiIiIgppbXBvcnQganNvbgppbXBvcnQgdGltZQppbXBvcnQgdXJsbGliLnJlcXVlc3QKaW1wb3J0IHVybGxpYi5lcnJvcgpmcm9tIHVybGxpYi5wYXJzZSBpbXBvcnQgcXVvdGUKClBBR0VfU0laRSA9IDMwClNFQVJDSF9TSVpFID0gNTAKVElNRU9VVCA9IDI1ClNFQVJDSF9USU1FT1VUID0gMTIKCgpjbGFzcyBTcGlkZXIob2JqZWN0KToKICAgIG5hbWUgPSAiRW1ieTRLIgogICAgdmVyc2lvbiA9ICIxLjIuMjAyNi0xMi0yNiIKCiAgICAjIOWGhee9ruWHreaNru+8iOS7jiBqYXIg55qE5Yqg5a+G5a2X56ym5Liy6Kej5Ye677yM5a6e5rWL5Y+v55So77yM5peg6ZyA5ZyoIGV4dCDloavku7vkvZXkuJzopb/vvIkKICAgIERFRl9UT0tFTiA9ICIzMDU3NTVhNzBjZGE0YzFhYmM2YjEwZmFlNGIwODEwYyIKICAgIERFRl9VU0VSID0gIjBjZjI1OGFjZmZlMTRmZjY5Yzg1YTMxODFjZTBkYzMyIgogICAgREVGX1VBID0gKCJNb3ppbGxhLzUuMCAoV2luZG93cyBOVCAxMC4wOyBXaW42NDsgeDY0KSBBcHBsZVdlYktpdC81MzcuMzYgIgogICAgICAgICAgICAgICIoS0hUTUwsIGxpa2UgR2Vja28pIENocm9tZS8xMjAuMC4wLjAgU2FmYXJpLzUzNy4zNiIpCgogICAgIyDor6XmnI3liqHlmajnmoTlqpLkvZPlupPmmK/lm7rlrprnmoTvvIzov5nph4znm7TmjqXlhpnmrbvvvIzpppbpobXkuI3lho3lj5HnvZHnu5zor7fmsYIKICAgICMg77yI5aOz5a2Q56uv6aaW6aG16LaF5pe257qmIDMwIOenku+8jOe7jyBDbG91ZGZsYXJlIOeahOWNleS4quivt+axguWwseWPr+iDvei2hei/h++8jOWuueaYk+eZveWxj++8iQogICAgREVGX0NMQVNTRVMgPSBbCiAgICAgICAgKCLliqjnlLvnlLXlvbEiLCAiNDQxNiIpLAogICAgICAgICgi5YS/56ul6IqC55uuIiwgIjExNzQwIiksCiAgICAgICAgKCLlm73kuqfnlLXop4bliaciLCAiODc3MCIpLAogICAgICAgICgi5Zu95Lqn5Yqo55S754mHIiwgIjExMzcxIiksCiAgICAgICAgKCLmtbflpJbnlLXlvbEiLCAiNCIpLAogICAgICAgICgi5Y2O6K+t55S15b2xIiwgIjcyODMiKSwKICAgICAgICAoIue6quW9leeJhyIsICIxMjA3MiIpLAogICAgICAgICgi5qyn576O55S16KeG5YmnIiwgIjgxNjUiKSwKICAgICAgICAoIuaXpeeVqiIsICIxMDU1OCIpLAogICAgICAgICgi5pel6Z+p55S16KeG5YmnIiwgIjk1MjgiKSwKICAgICAgICAoIuaSreaUvuWIl+ihqCIsICIyODgyNjgiKSwKICAgICAgICAoIuWQiOmbhiIsICIyODU5NjkiKSwKICAgIF0KCiAgICAjIC0tLS0g5aOz5a2Q5YW85a655bGCIC0tLS0KICAgICMgTmV3Qm94IC8gT0vlvbHop4YgNS4xLjkg5a6a5Yi254mI55qEIGFwcC5weSDlnKjliJ3lp4vljJbnq5nngrnml7bkvJrosIPnlKgKICAgICMgU3BpZGVyLmdldERlcGVuZGVuY2UoKe+8jOiAjOmFjeWll+eahCBiYXNlLnNwaWRlciDln7rnsbvph4zmsqHmnInov5nkuKrmlrnms5XvvIwKICAgICMg5Lya5oqbIEF0dHJpYnV0ZUVycm9yIOiuqeaVtOS4qiBweSDnq5nngrnnm7TmjqXlpLHmlYjvvIjooajnjrDkuLoi5pCc5LiN5Ye65Lic6KW/Iu+8ieOAggogICAgIyDov5nph4zmmL7lvI/ooaXkuIrvvIzov5Tlm57lgLznlKjnqbrliJfooajljbPlj6/jgIIKICAgIGRlZiBnZXREZXBlbmRlbmNlKHNlbGYpOgogICAgICAgIHJldHVybiBbXQoKICAgIGRlZiBfX2luaXRfXyhzZWxmKToKICAgICAgICBzZWxmLmhvc3QgPSAiaHR0cHM6Ly9saW5rMDEub2tlbWJ5Lm9yZzo4NDQzIgogICAgICAgIHNlbGYudG9rZW4gPSBzZWxmLkRFRl9UT0tFTgogICAgICAgIHNlbGYudXNlciA9IHNlbGYuREVGX1VTRVIKICAgICAgICBzZWxmLnVzZXJuYW1lID0gIiIKICAgICAgICBzZWxmLnBhc3N3b3JkID0gIiIKICAgICAgICBzZWxmLmRldmljZSA9ICJ0dmJveCIgKyBzdHIoaW50KHRpbWUudGltZSgpKSkKICAgICAgICBzZWxmLmhlYWRlcnMgPSB7fQogICAgICAgIHNlbGYuX3VpZCA9IHNlbGYuREVGX1VTRVIKICAgICAgICBzZWxmLl9jYWNoZSA9IHt9CiAgICAgICAgc2VsZi5fZmFpbCA9ICIiCgogICAgIyAtLS0tLS0tLS0tIOWfuuehgCAtLS0tLS0tLS0tCiAgICBkZWYgZ2V0TmFtZShzZWxmKToKICAgICAgICByZXR1cm4gc2VsZi5uYW1lCgogICAgZGVmIGluaXQoc2VsZiwgZXh0ZW5kPSIiKToKICAgICAgICBjZmcgPSB7fQogICAgICAgIHRyeToKICAgICAgICAgICAgaWYgaXNpbnN0YW5jZShleHRlbmQsIGRpY3QpOgogICAgICAgICAgICAgICAgY2ZnID0gZXh0ZW5kCiAgICAgICAgICAgIGVsaWYgaXNpbnN0YW5jZShleHRlbmQsIHN0cikgYW5kIGV4dGVuZC5zdHJpcCgpOgogICAgICAgICAgICAgICAgcyA9IGV4dGVuZC5zdHJpcCgpCiAgICAgICAgICAgICAgICBpZiBzLnN0YXJ0c3dpdGgoInsiKToKICAgICAgICAgICAgICAgICAgICBjZmcgPSBqc29uLmxvYWRzKHMpCiAgICAgICAgICAgICAgICBlbHNlOgogICAgICAgICAgICAgICAgICAgIGNmZyA9IHsiaG9zdCI6IHN9CiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgY2ZnID0ge30KICAgICAgICBob3N0ID0gY2ZnLmdldCgiaG9zdCIpIG9yIGNmZy5nZXQoInVybCIpIG9yIHNlbGYuaG9zdAogICAgICAgIHNlbGYuaG9zdCA9IHN0cihob3N0KS5zdHJpcCgpLnJzdHJpcCgiLyIpCiAgICAgICAgaWYgbm90IHNlbGYuaG9zdC5zdGFydHN3aXRoKCJodHRwIik6CiAgICAgICAgICAgIHNlbGYuaG9zdCA9ICJodHRwOi8vIiArIHNlbGYuaG9zdAogICAgICAgIHNlbGYudG9rZW4gPSBzdHIoY2ZnLmdldCgidG9rZW4iKSBvciBjZmcuZ2V0KCJhcGlfa2V5Iikgb3IgIiIpLnN0cmlwKCkgb3Igc2VsZi50b2tlbgogICAgICAgIHNlbGYudXNlciA9IHN0cihjZmcuZ2V0KCJ1c2VyIikgb3IgY2ZnLmdldCgidXNlcl9pZCIpIG9yIGNmZy5nZXQoInVpZCIpIG9yICIiKS5zdHJpcCgpIG9yIHNlbGYudXNlcgogICAgICAgIHNlbGYudXNlcm5hbWUgPSBzdHIoY2ZnLmdldCgidXNlcm5hbWUiKSBvciBjZmcuZ2V0KCJ1c2VyX25hbWUiKSBvciAiIikuc3RyaXAoKQogICAgICAgIHNlbGYucGFzc3dvcmQgPSBzdHIoY2ZnLmdldCgicGFzc3dvcmQiKSBvciBjZmcuZ2V0KCJwd2QiKSBvciAiIikKICAgICAgICBzZWxmLl91aWQgPSBzZWxmLnVzZXIKICAgICAgICBhdXRoID0gKCdNZWRpYUJyb3dzZXIgQ2xpZW50PSJUVkJveCIsIERldmljZT0iVFZCb3giLCAnCiAgICAgICAgICAgICAgICAnRGV2aWNlSWQ9IiVzIiwgVmVyc2lvbj0iMS4wLjAiJyAlIHNlbGYuZGV2aWNlKQogICAgICAgIGlmIHNlbGYudG9rZW46CiAgICAgICAgICAgIGF1dGggKz0gJywgVG9rZW49IiVzIicgJSBzZWxmLnRva2VuCiAgICAgICAgc2VsZi5oZWFkZXJzID0gewogICAgICAgICAgICAiVXNlci1BZ2VudCI6IHNlbGYuREVGX1VBLAogICAgICAgICAgICAiQWNjZXB0IjogImFwcGxpY2F0aW9uL2pzb24iLAogICAgICAgICAgICAiWC1FbWJ5LUF1dGhvcml6YXRpb24iOiBhdXRoLAogICAgICAgIH0KICAgICAgICBpZiBzZWxmLnRva2VuOgogICAgICAgICAgICBzZWxmLmhlYWRlcnNbIlgtRW1ieS1Ub2tlbiJdID0gc2VsZi50b2tlbgoKICAgIGRlZiBfcmVxKHNlbGYsIHBhdGgsIG1ldGhvZD0iR0VUIiwgYm9keT1Ob25lLCB0aW1lb3V0PU5vbmUpOgogICAgICAgIHVybCA9IHBhdGggaWYgcGF0aC5zdGFydHN3aXRoKCJodHRwIikgZWxzZSAoc2VsZi5ob3N0ICsgcGF0aCkKICAgICAgICBkYXRhID0gTm9uZQogICAgICAgIGhkciA9IGRpY3Qoc2VsZi5oZWFkZXJzKQogICAgICAgIGlmIGJvZHkgaXMgbm90IE5vbmU6CiAgICAgICAgICAgIGRhdGEgPSBqc29uLmR1bXBzKGJvZHkpLmVuY29kZSgidXRmLTgiKQogICAgICAgICAgICBoZHJbIkNvbnRlbnQtVHlwZSJdID0gImFwcGxpY2F0aW9uL2pzb24iCiAgICAgICAgcmVxID0gdXJsbGliLnJlcXVlc3QuUmVxdWVzdCh1cmwsIGRhdGE9ZGF0YSwgaGVhZGVycz1oZHIsIG1ldGhvZD1tZXRob2QpCiAgICAgICAgdHJ5OgogICAgICAgICAgICB3aXRoIHVybGxpYi5yZXF1ZXN0LnVybG9wZW4ocmVxLCB0aW1lb3V0PSh0aW1lb3V0IG9yIFRJTUVPVVQpKSBhcyByOgogICAgICAgICAgICAgICAgdHh0ID0gci5yZWFkKCkuZGVjb2RlKCJ1dGYtOCIsICJyZXBsYWNlIikKICAgICAgICBleGNlcHQgdXJsbGliLmVycm9yLkhUVFBFcnJvciBhcyBlOgogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICB0eHQgPSBlLnJlYWQoKS5kZWNvZGUoInV0Zi04IiwgInJlcGxhY2UiKQogICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgdHh0ID0gIiIKICAgICAgICAgICAgaWYgZS5jb2RlID09IDQwMToKICAgICAgICAgICAgICAgIHJhaXNlIFJ1bnRpbWVFcnJvcigi5pyN5Yqh5Zmo6KaB5rGC55m75b2V77yINDAx77yJ77ya6K+35ZyoIGV4dCDloasgdXNlcm5hbWUvcGFzc3dvcmQg5oiWIHRva2VuIikKICAgICAgICAgICAgcmFpc2UgUnVudGltZUVycm9yKCJIVFRQICVzICVzIiAlIChlLmNvZGUsIHR4dFs6ODBdKSkKICAgICAgICBpZiBub3QgdHh0LnN0cmlwKCk6CiAgICAgICAgICAgIHJldHVybiB7fQogICAgICAgIHRyeToKICAgICAgICAgICAgcmV0dXJuIGpzb24ubG9hZHModHh0KQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgIHJldHVybiB7fQoKICAgIGRlZiBfbG9naW4oc2VsZik6CiAgICAgICAgaWYgbm90IChzZWxmLnVzZXJuYW1lIGFuZCBzZWxmLnBhc3N3b3JkKToKICAgICAgICAgICAgcmV0dXJuIEZhbHNlCiAgICAgICAgdHJ5OgogICAgICAgICAgICBkID0gc2VsZi5fcmVxKCIvZW1ieS9Vc2Vycy9BdXRoZW50aWNhdGVCeU5hbWUiLCBtZXRob2Q9IlBPU1QiLAogICAgICAgICAgICAgICAgICAgICAgICAgIGJvZHk9eyJVc2VybmFtZSI6IHNlbGYudXNlcm5hbWUsICJQdyI6IHNlbGYucGFzc3dvcmR9KQogICAgICAgIGV4Y2VwdCBFeGNlcHRpb24gYXMgZToKICAgICAgICAgICAgc2VsZi5fZmFpbCA9IHN0cihlKVs6MTIwXQogICAgICAgICAgICByZXR1cm4gRmFsc2UKICAgICAgICB0b2sgPSBkLmdldCgiQWNjZXNzVG9rZW4iKSBvciBkLmdldCgiYWNjZXNzVG9rZW4iKSBvciAiIgogICAgICAgIHUgPSBkLmdldCgiVXNlciIpIG9yIHt9CiAgICAgICAgaWYgdG9rOgogICAgICAgICAgICBzZWxmLnRva2VuID0gdG9rCiAgICAgICAgICAgIHNlbGYuaGVhZGVyc1siWC1FbWJ5LVRva2VuIl0gPSB0b2sKICAgICAgICAgICAgc2VsZi5oZWFkZXJzWyJYLUVtYnktQXV0aG9yaXphdGlvbiJdID0gKAogICAgICAgICAgICAgICAgc2VsZi5oZWFkZXJzLmdldCgiWC1FbWJ5LUF1dGhvcml6YXRpb24iLCAiIikgKyAnLCBUb2tlbj0iJXMiJyAlIHRvaykKICAgICAgICBpZiB1LmdldCgiSWQiKToKICAgICAgICAgICAgc2VsZi5fdWlkID0gdS5nZXQoIklkIikKICAgICAgICAgICAgc2VsZi51c2VyID0gc2VsZi5fdWlkCiAgICAgICAgcmV0dXJuIGJvb2woc2VsZi50b2tlbiBvciBzZWxmLl91aWQpCgogICAgZGVmIF91c2VySWQoc2VsZik6CiAgICAgICAgaWYgc2VsZi5fdWlkOgogICAgICAgICAgICByZXR1cm4gc2VsZi5fdWlkCiAgICAgICAgcGF0aHMgPSBbIi9lbWJ5L1VzZXJzL1B1YmxpYyJdCiAgICAgICAgcGF0aHMuYXBwZW5kKCIvZW1ieS9Vc2VycyIgKyAoKCI/YXBpX2tleT0iICsgc2VsZi50b2tlbikgaWYgc2VsZi50b2tlbiBlbHNlICIiKSkKICAgICAgICBmb3IgcCBpbiBwYXRoczoKICAgICAgICAgICAgdHJ5OgogICAgICAgICAgICAgICAgZCA9IHNlbGYuX3JlcShwKQogICAgICAgICAgICAgICAgaXRlbXMgPSBkIGlmIGlzaW5zdGFuY2UoZCwgbGlzdCkgZWxzZSAoZC5nZXQoIkl0ZW1zIikgb3IgZC5nZXQoIlVzZXJzIikgb3IgW10pCiAgICAgICAgICAgICAgICBpZiBpdGVtczoKICAgICAgICAgICAgICAgICAgICBmaXJzdCA9IGl0ZW1zWzBdCiAgICAgICAgICAgICAgICAgICAgdWlkID0gZmlyc3QuZ2V0KCJJZCIpIG9yIGZpcnN0LmdldCgiaWQiKSBvciAiIgogICAgICAgICAgICAgICAgICAgIGlmIHVpZDoKICAgICAgICAgICAgICAgICAgICAgICAgc2VsZi5fdWlkID0gdWlkCiAgICAgICAgICAgICAgICAgICAgICAgIHNlbGYudXNlciA9IHVpZAogICAgICAgICAgICAgICAgICAgICAgICByZXR1cm4gdWlkCiAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb24gYXMgZToKICAgICAgICAgICAgICAgIHNlbGYuX2ZhaWwgPSBzdHIoZSlbOjEyMF0KICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgcmV0dXJuICIiCgogICAgZGVmIF9lbnN1cmUoc2VsZik6CiAgICAgICAgaWYgc2VsZi5fdWlkOgogICAgICAgICAgICByZXR1cm4gVHJ1ZQogICAgICAgIGlmIG5vdCBzZWxmLnRva2VuIGFuZCBzZWxmLnVzZXJuYW1lIGFuZCBzZWxmLnBhc3N3b3JkOgogICAgICAgICAgICBzZWxmLl9sb2dpbigpCiAgICAgICAgcmV0dXJuIGJvb2woc2VsZi5fdXNlcklkKCkpCgogICAgZGVmIF9lcnJtc2coc2VsZik6CiAgICAgICAgaWYgc2VsZi51c2VybmFtZSBvciBzZWxmLnBhc3N3b3JkOgogICAgICAgICAgICByZXR1cm4gc2VsZi5fZmFpbCBvciAi6LSm5Y+355m75b2V5aSx6LSl77yM6K+35qOA5p+lIHVzZXJuYW1lL3Bhc3N3b3JkIgogICAgICAgIHJldHVybiAi5pyN5Yqh5Zmo6ZyA6KaB55m75b2V77ya6K+35ZyoIGV4dCDph4zloasgdXNlcm5hbWUvcGFzc3dvcmTvvIjmiJYgdG9rZW7vvInlkI7ph43or5UiCgogICAgZGVmIF9rZXkoc2VsZiwgcyk6CiAgICAgICAgaWYgc2VsZi50b2tlbjoKICAgICAgICAgICAgcmV0dXJuIHMgKyAoIiYiIGlmICI/IiBpbiBzIGVsc2UgIj8iKSArICJhcGlfa2V5PSIgKyBzZWxmLnRva2VuCiAgICAgICAgcmV0dXJuIHMKCiAgICBkZWYgX2ltZyhzZWxmLCBpaWQpOgogICAgICAgIHJldHVybiBzZWxmLl9rZXkoc2VsZi5ob3N0ICsgIi9lbWJ5L0l0ZW1zLyVzL0ltYWdlcy9QcmltYXJ5P21heEhlaWdodD0zMjAmcXVhbGl0eT04MCIgJSBpaWQpCgogICAgZGVmIF9zdHJlYW0oc2VsZiwgaWlkKToKICAgICAgICByZXR1cm4gc2VsZi5fa2V5KHNlbGYuaG9zdCArICIvZW1ieS9WaWRlb3MvJXMvc3RyZWFtP3N0YXRpYz10cnVlJkRldmljZUlkPSVzIiAlIChpaWQsIHNlbGYuZGV2aWNlKSkKCiAgICBkZWYgX3ZvZChzZWxmLCBpdCk6CiAgICAgICAgaWlkID0gaXQuZ2V0KCJJZCIpIG9yIGl0LmdldCgiaWQiKQogICAgICAgIGlmIGlpZDoKICAgICAgICAgICAgc2VsZi5fY2FjaGVbaWlkXSA9IGl0CiAgICAgICAgeWVhciA9IGl0LmdldCgiUHJvZHVjdGlvblllYXIiKQogICAgICAgIHJldHVybiB7CiAgICAgICAgICAgICJ2b2RfaWQiOiBpaWQsCiAgICAgICAgICAgICJ2b2RfbmFtZSI6IGl0LmdldCgiTmFtZSIpIG9yIGl0LmdldCgibmFtZSIpIG9yICIiLAogICAgICAgICAgICAidm9kX3BpYyI6IHNlbGYuX2ltZyhpdC5nZXQoIklkIikgb3IgaXQuZ2V0KCJpZCIpKSwKICAgICAgICAgICAgInZvZF9yZW1hcmtzIjogc3RyKHllYXIpIGlmIHllYXIgZWxzZSAiIiwKICAgICAgICAgICAgInZvZF9jb250ZW50IjogKGl0LmdldCgiT3ZlcnZpZXciKSBvciAiIilbOjQwMF0sCiAgICAgICAgfQoKICAgICMgLS0tLS0tLS0tLSDlo7PlrZDmjqXlj6MgLS0tLS0tLS0tLQogICAgZGVmIGhvbWVDb250ZW50KHNlbGYsIGZpbHRlcj1GYWxzZSk6CiAgICAgICAgIyDliIbnsbvotbDluLjph4/vvIzpppbpobXpm7bnvZHnu5zor7fmsYLvvIzpgb/lhY3lo7PlrZAgMzAg56eS6LaF5pe255m95bGPCiAgICAgICAgcmV0dXJuIHsiY2xhc3MiOiBbeyJ0eXBlX2lkIjogdCwgInR5cGVfbmFtZSI6IG59IGZvciBuLCB0IGluIHNlbGYuREVGX0NMQVNTRVNdLAogICAgICAgICAgICAgICAgImxpc3QiOiBbXX0KCiAgICBkZWYgaG9tZVZpZGVvQ29udGVudChzZWxmKToKICAgICAgICByZXR1cm4geyJsaXN0IjogW119CgogICAgZGVmIGNhdGVnb3J5Q29udGVudChzZWxmLCB0aWQsIHBnLCBmaWx0ZXIsIGV4dGVuZCk6CiAgICAgICAgdHJ5OgogICAgICAgICAgICBpZiBub3Qgc2VsZi5fZW5zdXJlKCk6CiAgICAgICAgICAgICAgICByZXR1cm4geyJwYWdlIjogaW50KHBnKSwgInBhZ2Vjb3VudCI6IDEsICJsaW1pdCI6IFBBR0VfU0laRSwgInRvdGFsIjogMCwKICAgICAgICAgICAgICAgICAgICAgICAgImxpc3QiOiBbXSwgIm1zZyI6IHNlbGYuX2Vycm1zZygpfQogICAgICAgICAgICBzdGFydCA9IChpbnQocGcpIC0gMSkgKiBQQUdFX1NJWkUKICAgICAgICAgICAgcSA9ICgiL2VtYnkvVXNlcnMvJXMvSXRlbXM/UGFyZW50SWQ9JXMmSW5jbHVkZUl0ZW1UeXBlcz1Nb3ZpZSxTZXJpZXMiCiAgICAgICAgICAgICAgICAgIiZSZWN1cnNpdmU9dHJ1ZSZTb3J0Qnk9RGF0ZUNyZWF0ZWQmU29ydE9yZGVyPURlc2NlbmRpbmciCiAgICAgICAgICAgICAgICAgIiZTdGFydEluZGV4PSVkJkxpbWl0PSVkJkZpZWxkcz1Qcm9kdWN0aW9uWWVhcixPdmVydmlldyxDb21tdW5pdHlSYXRpbmciCiAgICAgICAgICAgICAgICAgJSAoc2VsZi5fdWlkLCB0aWQsIHN0YXJ0LCBQQUdFX1NJWkUpKQogICAgICAgICAgICBkID0gc2VsZi5fcmVxKHEpCiAgICAgICAgICAgIGl0ZW1zID0gW3NlbGYuX3ZvZChpKSBmb3IgaSBpbiAoZC5nZXQoIkl0ZW1zIikgb3IgW10pXQogICAgICAgICAgICB0b3RhbCA9IGQuZ2V0KCJUb3RhbFJlY29yZENvdW50Iikgb3IgbGVuKGl0ZW1zKQogICAgICAgICAgICBwYyA9IGludCgodG90YWwgKyBQQUdFX1NJWkUgLSAxKSAvIFBBR0VfU0laRSkgaWYgdG90YWwgZWxzZSAxCiAgICAgICAgICAgIHJldHVybiB7InBhZ2UiOiBpbnQocGcpLCAicGFnZWNvdW50IjogcGMsICJsaW1pdCI6IFBBR0VfU0laRSwgInRvdGFsIjogdG90YWwsICJsaXN0IjogaXRlbXN9CiAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbiBhcyBlOgogICAgICAgICAgICByZXR1cm4geyJwYWdlIjogaW50KHBnKSwgInBhZ2Vjb3VudCI6IDEsICJsaW1pdCI6IFBBR0VfU0laRSwgInRvdGFsIjogMCwKICAgICAgICAgICAgICAgICAgICAibGlzdCI6IFtdLCAibXNnIjogc3RyKGUpWzoxMjBdfQoKICAgIGRlZiBkZXRhaWxDb250ZW50KHNlbGYsIGlkcyk6CiAgICAgICAgaWlkID0gaWRzWzBdIGlmIGlzaW5zdGFuY2UoaWRzLCAobGlzdCwgdHVwbGUpKSBlbHNlIGlkcwogICAgICAgIHVpZCA9IHNlbGYuX3VpZAogICAgICAgICMg5pCc57SiL+WIhuexu+aXtuW3sue8k+WtmOadoeebruS/oeaBr++8jOS7juWIl+ihqOi/m+ivpuaDheS4jeWGjeWPkeivt+axgu+8jOenkuW8gAogICAgICAgIGQgPSBzZWxmLl9jYWNoZS5nZXQoaWlkKQogICAgICAgIGlmIG5vdCBkOgogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICBzZWxmLl9lbnN1cmUoKQogICAgICAgICAgICAgICAgZCA9IHNlbGYuX3JlcSgiL2VtYnkvVXNlcnMvJXMvSXRlbXMvJXM/RmllbGRzPU92ZXJ2aWV3LFByb2R1Y3Rpb25ZZWFyLENvbW11bml0eVJhdGluZyxHZW5yZXMiCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICUgKHVpZCwgaWlkKSwgdGltZW91dD0xMCkKICAgICAgICAgICAgZXhjZXB0IEV4Y2VwdGlvbjoKICAgICAgICAgICAgICAgIGQgPSB7fQogICAgICAgIHZvZCA9IHsKICAgICAgICAgICAgInZvZF9pZCI6IGlpZCwKICAgICAgICAgICAgInZvZF9uYW1lIjogZC5nZXQoIk5hbWUiKSBvciAiIiwKICAgICAgICAgICAgInZvZF9waWMiOiBzZWxmLl9pbWcoaWlkKSwKICAgICAgICAgICAgInZvZF95ZWFyIjogc3RyKGQuZ2V0KCJQcm9kdWN0aW9uWWVhciIpIG9yICIiKSwKICAgICAgICAgICAgInZvZF9hcmVhIjogIiIsCiAgICAgICAgICAgICJ2b2RfcmVtYXJrcyI6ICIiLAogICAgICAgICAgICAidm9kX2NvbnRlbnQiOiBkLmdldCgiT3ZlcnZpZXciKSBvciAiIiwKICAgICAgICB9CiAgICAgICAgZXBzID0gW10KICAgICAgICBpZiBkLmdldCgiVHlwZSIpID09ICJTZXJpZXMiOgogICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICBzZWFzb25zID0gc2VsZi5fcmVxKCIvZW1ieS9TaG93cy8lcy9TZWFzb25zP1VzZXJJZD0lcyIgJSAoaWlkLCB1aWQpLAogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICB0aW1lb3V0PTgpLmdldCgiSXRlbXMiKSBvciBbXQogICAgICAgICAgICAgICAgZm9yIHMgaW4gc2Vhc29uczoKICAgICAgICAgICAgICAgICAgICBzbiA9IHMuZ2V0KCJOYW1lIikgb3IgIiIKICAgICAgICAgICAgICAgICAgICBlcCA9IHNlbGYuX3JlcSgiL2VtYnkvU2hvd3MvJXMvRXBpc29kZXM/U2Vhc29uSWQ9JXMmTGltaXQ9MTAwMCZVc2VySWQ9JXMiCiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgJSAoaWlkLCBzLmdldCgiSWQiKSwgdWlkKSwgdGltZW91dD04KS5nZXQoIkl0ZW1zIikgb3IgW10KICAgICAgICAgICAgICAgICAgICBmb3IgZSBpbiBlcDoKICAgICAgICAgICAgICAgICAgICAgICAgbGFiZWwgPSAoc24gKyAiICIgKyAoZS5nZXQoIk5hbWUiKSBvciAiIikpLnN0cmlwKCkKICAgICAgICAgICAgICAgICAgICAgICAgZXBzLmFwcGVuZChsYWJlbCArICIkIiArIHNlbGYuX3N0cmVhbShlLmdldCgiSWQiKSkpCiAgICAgICAgICAgIGV4Y2VwdCBFeGNlcHRpb246CiAgICAgICAgICAgICAgICBwYXNzCiAgICAgICAgaWYgbm90IGVwczoKICAgICAgICAgICAgZXBzID0gWyLmraPniYckIiArIHNlbGYuX3N0cmVhbShpaWQpXQogICAgICAgIHZvZFsidm9kX3BsYXlfZnJvbSJdID0gIkVtYnnnm7Tov54iCiAgICAgICAgdm9kWyJ2b2RfcGxheV91cmwiXSA9ICIjIi5qb2luKGVwcykKICAgICAgICByZXR1cm4geyJsaXN0IjogW3ZvZF19CgogICAgZGVmIHNlYXJjaENvbnRlbnQoc2VsZiwga2V5LCBxdWljaz1GYWxzZSwgcGc9IjEiKToKICAgICAgICB0cnk6CiAgICAgICAgICAgIGlmIG5vdCBzZWxmLl9lbnN1cmUoKToKICAgICAgICAgICAgICAgIHJldHVybiB7Imxpc3QiOiBbXSwgIm1zZyI6IHNlbGYuX2Vycm1zZygpfQogICAgICAgICAgICBrdyA9IHN0cihrZXkgb3IgIiIpLnN0cmlwKCkKICAgICAgICAgICAgaWYgbm90IGt3OgogICAgICAgICAgICAgICAgcmV0dXJuIHsibGlzdCI6IFtdLCAicGFnZSI6IGludChwZyksICJwYWdlY291bnQiOiAxLCAibGltaXQiOiBTRUFSQ0hfU0laRSwgInRvdGFsIjogMH0KICAgICAgICAgICAgIyDlo7PlrZDnq6/mkJzntKLotoXml7bnuqYgMTUg56eS77yM5Liy6KGM5aSa5Y+R5Yeg6Lev5Lya6KKr5pW05L2T5Lii5byD77yI6KGo546w5Li6IuaQnOS4jeWHuuS4nOilvyLvvInjgIIKICAgICAgICAgICAgIyDmiYDku6Xlj6rkv53nlZnkuIDot6/kuLvlipvmn6Xor6LvvIzlkb3kuK3njoflt7Lnu4/otrPlpJ/vvJvotoXml7bkuZ/ljovliLAgMTIg56eS5Lul5YaF44CCCiAgICAgICAgICAgIHFzID0gWwogICAgICAgICAgICAgICAgKCIvZW1ieS9Vc2Vycy8lcy9JdGVtcz9TZWFyY2hUZXJtPSVzJlJlY3Vyc2l2ZT10cnVlIgogICAgICAgICAgICAgICAgICImSW5jbHVkZUl0ZW1UeXBlcz1Nb3ZpZSxTZXJpZXMmTGltaXQ9JWQmRmllbGRzPVByb2R1Y3Rpb25ZZWFyLE92ZXJ2aWV3IgogICAgICAgICAgICAgICAgICUgKHNlbGYuX3VpZCwgcXVvdGUoa3cpLCBTRUFSQ0hfU0laRSkpLAogICAgICAgICAgICBdCiAgICAgICAgICAgIHNlZW4gPSBzZXQoKQogICAgICAgICAgICBvdXQgPSBbXQogICAgICAgICAgICBmb3IgcSBpbiBxczoKICAgICAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgICAgICBkID0gc2VsZi5fcmVxKHEsIHRpbWVvdXQ9U0VBUkNIX1RJTUVPVVQpCiAgICAgICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgICAgIGNvbnRpbnVlCiAgICAgICAgICAgICAgICBmb3IgaXQgaW4gKGQuZ2V0KCJJdGVtcyIpIG9yIFtdKToKICAgICAgICAgICAgICAgICAgICBpaWQgPSBpdC5nZXQoIklkIikKICAgICAgICAgICAgICAgICAgICBpZiBub3QgaWlkIG9yIGlpZCBpbiBzZWVuOgogICAgICAgICAgICAgICAgICAgICAgICBjb250aW51ZQogICAgICAgICAgICAgICAgICAgIGlmIGl0LmdldCgiVHlwZSIpIG5vdCBpbiAoIk1vdmllIiwgIlNlcmllcyIpOgogICAgICAgICAgICAgICAgICAgICAgICBjb250aW51ZQogICAgICAgICAgICAgICAgICAgIHNlZW4uYWRkKGlpZCkKICAgICAgICAgICAgICAgICAgICBvdXQuYXBwZW5kKHNlbGYuX3ZvZChpdCkpCiAgICAgICAgICAgICAgICBpZiBsZW4ob3V0KSA+PSBTRUFSQ0hfU0laRToKICAgICAgICAgICAgICAgICAgICBicmVhawogICAgICAgICAgICBvdXQgPSBvdXRbOlNFQVJDSF9TSVpFXQogICAgICAgICAgICByZXR1cm4geyJsaXN0Ijogb3V0LCAicGFnZSI6IGludChwZyksICJwYWdlY291bnQiOiAxLAogICAgICAgICAgICAgICAgICAgICJsaW1pdCI6IFNFQVJDSF9TSVpFLCAidG90YWwiOiBsZW4ob3V0KX0KICAgICAgICBleGNlcHQgRXhjZXB0aW9uIGFzIGU6CiAgICAgICAgICAgIHJldHVybiB7Imxpc3QiOiBbXSwgIm1zZyI6IHN0cihlKVs6MTIwXX0KCiAgICBkZWYgcGxheWVyQ29udGVudChzZWxmLCBmbGFnLCBpZCwgdmlwRmxhZ3M9Tm9uZSk6CiAgICAgICAgcmV0dXJuIHsKICAgICAgICAgICAgInBhcnNlIjogMCwKICAgICAgICAgICAgInVybCI6IGlkLAogICAgICAgICAgICAiaGVhZGVyIjogeyJVc2VyLUFnZW50Ijogc2VsZi5oZWFkZXJzLmdldCgiVXNlci1BZ2VudCIsICJFbWJ5LzQuOC4wIil9LAogICAgICAgIH0KCiAgICBkZWYgaXNWaWRlb0Zvcm1hdChzZWxmLCB1cmwpOgogICAgICAgIHJldHVybiBUcnVlCgogICAgZGVmIG1hbnVhbFZpZGVvQ2hlY2soc2VsZik6CiAgICAgICAgcmV0dXJuIEZhbHNlCgogICAgZGVmIGxvY2FsUHJveHkoc2VsZiwgcGFyYW0pOgogICAgICAgIHJldHVybiBOb25lCg==",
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
        {"key": "k4zone", "name": "4K专区 | py加载器", "type": 3,
         "api": base + "/py/k4zone.py", "searchable": 1, "quickSearch": 1, "filterable": 0},
        {"key": "zhencai4k", "name": "臻彩4K | py加载器", "type": 3,
         "api": base + "/py/zhencai4k.py", "searchable": 1, "quickSearch": 1, "filterable": 0},
        {"key": "emby4k", "name": "Emby4K | py加载器", "type": 3,
         "api": base + "/py/emby4k.py", "searchable": 1, "quickSearch": 1, "filterable": 0},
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
        "warningText": "影视仓 py 加载器源（椰子4K） + MediaHub资源库 · 本配置由 mediahub_host.py 本地生成",
    }

# ===================== Emby 层 · py 源桥接（椰子4K） =====================
# 把 py 源作为 Emby 虚拟库接入：浏览走它们分类/搜索，播放用 playerContent
# 解出的直链 302（不经过 Render 代理）。所有结果带短 TTL 缓存，py 工作最多 2 线程并发。
_PYV = {"yezi4k": "椰子4K", "k4zone": "4K专区", "zhencai4k": "臻彩4K"}
# py 源 init 参数：臻彩4K 必须 direct=1（直出夸克 CDN 直链；否则 playerContent 返回 127.0.0.1 本地代理地址，宿主/客户端都够不着）
_PY_INIT_EXT = {"zhencai4k": '{"direct": 1}'}
# 库级类型提示：该分类库里的条目统一当 剧集(True)/电影(False)；没列的库仍用 remarks 规则判断
_PY_TID_SERIES = {"yezi4k": {"3_21": True, "4_20": False, "5_23": True, "6_22": True, "7_24": True},
                  "k4zone": {"k4_1": False, "k4_20": False, "k4_3": False, "k4_30": False, "k4_46": False,
                             "k4_36": False, "k4_35": False, "k4_40": False, "k4_43": False, "k4_47": False,
                             "k4_21": True, "k4_25": True, "k4_56": True, "k4_22": True, "k4_23": True,
                             "k4_24": True, "k4_26": True, "k4_28": True, "k4_58": True, "k4_55": True,
                             "k4_48": True, "k4_49": True, "k4_50": True},
                  "zhencai4k": {"1": False, "2": True, "3": True, "21": True}}
_PYSPI: Dict[str, Any] = {}
_PYSPI_LOCK = threading.Lock()
_PYV_CACHE: Dict[str, Tuple[float, Any]] = {}
_PY_PREF_LINE: Dict[str, int] = {}        # "name|vid" -> 最近一次解析成功的线路(season)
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

# ===================== 国内中转模式（可选） =====================
# 设 PY_RELAY_BASE=http://<国内机器>:8787（可加 PY_RELAY_KEY=xxx），
# 所有 py 爬虫调用就转发给中转（中转在国内、快连源站），Render 不再跨境直连国内 VPS。
_PY_RELAY_BASE = (os.environ.get("PY_RELAY_BASE") or "").strip().rstrip("/")
_PY_RELAY_KEY = os.environ.get("PY_RELAY_KEY") or ""
_PY_RELAY_TIMEOUT = float(os.environ.get("PY_RELAY_TIMEOUT") or 40)

class _RelaySpider:
    """代理蜘蛛：方法转发给 py_relay。接口与本地 Spider 一致。"""
    def __init__(self, name: str):
        self.name = name
    def init(self, extend=""):
        return None
    def _call(self, method: str, *args):
        body = json.dumps({"src": self.name, "method": method, "args": list(args)}).encode("utf-8")
        req = urllib.request.Request(_PY_RELAY_BASE + "/api/call", data=body, headers={
            "Content-Type": "application/json", "X-Relay-Key": _PY_RELAY_KEY})
        with urllib.request.urlopen(req, timeout=_PY_RELAY_TIMEOUT) as r:
            d = json.loads(r.read().decode("utf-8", "ignore") or "{}")
        if not d.get("ok"):
            raise RuntimeError("relay: %s" % str(d.get("error") or "error")[:120])
        return d.get("result") or {}
    def homeContent(self, filter=False):
        return self._call("homeContent", filter)
    def categoryContent(self, tid, pg, filter=False, extend=None):
        return self._call("categoryContent", tid, pg, filter, extend)
    def detailContent(self, ids):
        return self._call("detailContent", ids)
    def searchContent(self, key, quick=False, pg="1"):
        return self._call("searchContent", key, quick)
    def playerContent(self, flag, id, vipFlags=None):
        return self._call("playerContent", flag, id, vipFlags)


def _py_spider(name: str):
    with _PYSPI_LOCK:
        sp = _PYSPI.get(name)
        if sp is not None:
            return sp
    if _PY_RELAY_BASE:
        sp = _RelaySpider(name)
        with _PYSPI_LOCK:
            _PYSPI[name] = sp
        print("[host] py spider %s -> relay %s" % (name, _PY_RELAY_BASE))
        return sp
    data = _py_source_bytes(name)
    if not data:
        return None
    try:
        import types
        mod = types.ModuleType("_mhub_py_" + name)
        exec(compile(data.decode("utf-8"), "/py/%s.py" % name, "exec"), mod.__dict__)
        sp = mod.Spider()
        sp.init(_PY_INIT_EXT.get(name, ""))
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
                                if _py_detail(n, _py_vid_dec(iid.split(":")[2]), wait=8.0):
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
            # CollectionType 必须和条目 Type 一致：有库级提示按提示，没提示时只有「电影」库是 movies
            _h = _PY_TID_SERIES.get(n, {}).get(str(c.get("type_id")))
            if _h is not None:
                ct = "tvshows" if _h else "movies"
            else:
                ct = "movies" if str(c.get("type_name")) == "电影" else "tvshows"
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
# ---- py 列表磁盘缓存（分类浏览；上游慢/挂时回旧值，库不空白）----
PY_LIST_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".py_lists.json")
_PY_LIST_MEM: Dict[str, Any] = {}      # key -> (ts, value)
_PY_LIST_FAIL_TTL = 60.0
_PY_LIST_OK_TTL = 6.0 * 3600.0
_PY_LIST_LOCK = threading.Lock()


def _py_list_load() -> None:
    global PY_LIST_FILE
    PY_LIST_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".py_lists.json")
    try:
        if os.path.isfile(PY_LIST_FILE):
            d = json.load(open(PY_LIST_FILE, "r", encoding="utf-8"))
            _PY_LIST_MEM.update(d)
    except Exception:
        pass


def _py_list_save(key: str, value: Any) -> None:
    try:
        now = time.time()
        with _PY_LIST_LOCK:
            _PY_LIST_MEM[key] = (now, value)
            keep = {k: v for k, v in list(_PY_LIST_MEM.items())
                    if (v[1] and (now - v[0]) < _PY_LIST_OK_TTL)
                    or (not v[1] and (now - v[0]) < _PY_LIST_FAIL_TTL)}
            if not keep:
                return
        tmp = PY_LIST_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump({k: list(v) for k, v in keep.items()}, fh, ensure_ascii=False)
        os.replace(tmp, PY_LIST_FILE)
    except Exception:
        pass


_py_list_load()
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

def _py_vid_enc(vid: str) -> str:
    """py 源 vod_id 里可能带冒号（4K专区：k4:88024）→ 换成 ~ 再拼进 Emby item id"""
    return str(vid or "").replace("%", "%25").replace(":", "~")

def _py_vid_dec(vid: str) -> str:
    return str(vid or "").replace("~", ":").replace("%25", "%")

def _py_item_obj(name: str, vod: Dict[str, Any], vid: str) -> Dict[str, Any]:
    pic = str(vod.get("vod_pic") or "")
    if pic.startswith("{BASE}"):
        pic = pic.replace("{BASE}", "http://127.0.0.1")
    venc = _py_vid_enc(vid)
    with _EMBY_PIC_LOCK:
        _EMBY_PIC["pyi:%s:%s" % (name, venc)] = pic
    d = _emby_item(vod, _emby_looks_series(vod))
    d["Id"] = "pyi:%s:%s" % (name, venc)
    return d

def _py_list_items(parent_id: str, start: int, limit: int, wd: str) -> Tuple[List[Any], int]:
    # py 季列表：se:<name>:<vid>:<season>
    if parent_id.startswith("se:"):
        p = parent_id.split(":")
        name, vid, season = p[1], _py_vid_dec(p[2]), int(p[3]) if len(p) > 3 else 1
        vod = _py_detail(name, vid)
        eps = _emby_episodes_from_vod(vod) if vod else []
        all_ep = [(i, e) for i, e in enumerate(eps) if int(e.get("season") or 1) == season]
        out = []
        for i, e in all_ep[start:start + limit]:
            d = _emby_episode_item(e, vod, i)
            d["Id"] = "pye:%s:%s:%d" % (name, _py_vid_enc(vid), i)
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
        lst, pcount = [], 1
        # 磁盘兜底：内存无/过期但有旧成功值 → 直接回旧值（上游挂时库不空白）
        with _PY_LIST_LOCK:
            dhit = _PY_LIST_MEM.get(key)
            if dhit and dhit[1] and dhit[1][0]:
                lst, pcount = dhit[1][0], dhit[1][1]
        if not lst:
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
        if lst:
            _py_list_save(key, (lst, pcount))
    total = pcount * spg if lst else 0   # 没取到数据就别报假 total
    _hint = _PY_TID_SERIES.get(name, {}).get(str(tid))
    out = []
    for v in lst:
        d = _py_item_obj(name, v, str(v.get("vod_id") or ""))
        if _hint is not None:
            d["Type"] = "Series" if _hint else "Movie"
            d["IsFolder"] = bool(_hint)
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
    return p[1], _py_vid_dec(p[2]), int(p[3]) if len(p) > 3 else 0

def _py_media_source(ep: Dict[str, Any], number: int, item_id: str, base: str,
                     fallback: bool = True) -> Dict[str, Any]:
    _pp = item_id.split(":")
    name = _pp[1] if len(_pp) >= 2 else ""
    vid = _py_vid_dec(_pp[2]) if len(_pp) >= 3 else ""     # "pyi:<name>:<vid>" 只有 2 个冒号 → 必须用 len>=3 判断
    url = ""
    vodc = _py_detail(name, vid) or {}
    froms = str(vodc.get("vod_play_from") or "").split("$$$")
    url = _py_resolve_ep(name, vid, ep, froms)          # 本线解析（带 CDN 存活校验）
    if fallback and (not url or "/pan" in url):
        alt = _py_resolve_stream(name, vid, number)      # 死线/pan 伪线路 → 换线找正常线路
        if alt and (not url or "/pan" not in alt):
            url = alt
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
    name, vid = item_id.split(":")[1], _py_vid_dec(item_id.split(":")[2])
    vod = _py_detail(name, vid)
    if not vod:
        return None
    eps = _emby_episodes_from_vod(vod)
    item = _py_item_obj(name, vod, vid)
    item["Overview"] = str(vod.get("vod_content") or vod.get("vod_remarks") or "")
    lines = _py_lines(vod)
    # 「多线路单片」：线路>1 且每条线路最多 2 集（有的是 正片+彩蛋）→ 当电影，不按季展示
    multi_line_movie = len(lines) > 1 and max(lines.values()) <= 2
    item["Series"] = (not multi_line_movie) and len(eps) > 1
    # 详情里的 Type 按真实集数判定（和列表的库级提示保持同一口径）
    item["Type"] = "Series" if item["Series"] else "Movie"
    item["IsFolder"] = bool(item["Series"])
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
        item["Seasons"] = [{"Id": "se:%s:%s:%d" % (name, _py_vid_enc(vid), s)} for s in sorted(seasons)]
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
    name, vid = item_id.split(":")[1], _py_vid_dec(item_id.split(":")[2])
    vod = _py_detail(name, vid)
    if not vod:
        # 上游挂/查无此片：干净回 NoMediaError（不能 500 崩）
        return {"MediaSources": [], "PlaySessionId": "ps", "ErrorCode": "NoMediaError"}
    eps = _emby_episodes_from_vod(vod)
    lines = _py_lines(vod)
    multi_line_movie = len(lines) > 1 and max(lines.values()) <= 2   # 多线路单片
    if multi_line_movie or len(eps) <= 8:
        # 电影 / 短片：逐线路解析，凑够 2 条「Render 已验证活」就停。
        # 分级：strong(已验活) > unver(https 但 Render 连不上——国内 CDN，手机能直连) > weak(pan 伪线路)
        strong, unver, weak = [], [], []
        for i, e in enumerate(eps[:12]):
            s1 = _py_media_source(e, i, item_id, base, fallback=False)
            pth = s1.get("Path") or ""
            if pth:
                if "/pan" in pth:
                    weak.append(s1)
                else:
                    _v = _PY_URL_LIVE.get(_py_norm_url(pth))
                    if _v and _v[1] is True:
                        strong.append(s1)      # Render 能连上且内容确认是视频/m3u8
                    else:
                        unver.append(s1)       # Render 连不上/5xx：多半国内 CDN → 手机直连可播
            if len(strong) >= 2:        # 有 2 条已验证正常的线路就够，不必再往下试
                break
        srcs = strong or unver or weak
        if not srcs:
            # 一条都没解出来 → 换线兜底解析第一次
            s1 = _py_media_source(eps[0], 0, item_id, base, fallback=True)
            if s1.get("Path"):
                srcs.append(s1)
    else:
        # 真剧集（>8 集）：绝不预解析 20+ 集（那会串行打上游 60s+，爆米花直接超时）。
        # 立即返回 NoMediaError，客户端钻进季/集（pye:）后按单集解析，毫秒级。
        return {"MediaSources": [], "PlaySessionId": "ps", "ErrorCode": "NoMediaError"}
    _seen_path = set()
    srcs2 = []
    for x in srcs:
        pth = x.get("Path")
        if pth and pth not in _seen_path:       # 过滤空 + 按直链去重（多条线解析到同一 URL）
            _seen_path.add(pth)
            srcs2.append(x)
    srcs = srcs2
    return {"MediaSources": srcs,
            "PlaySessionId": "ps-" + hashlib.md5(vid.encode()).hexdigest()[:12],
            "ErrorCode": "Success" if srcs else "NoMediaError"}

_PY_URL_LIVE: Dict[str, Any] = {}   # url -> (ts, bool)


def _py_norm_url(u: str) -> str:
    """URL path 里的非 ASCII（中文）做百分号编码：
    否则 urllib 校验会 ascii 崩 → 误判死线（弃掉真能放的备用线），302 带生中文客户端也会挂。"""
    u = str(u or "")
    if not u.startswith("http"):
        return u
    try:
        p = urllib.parse.urlsplit(u)
        if p.path and any(ord(c) > 127 for c in p.path):
            u = urllib.parse.urlunsplit((p.scheme, p.netloc,
                                          urllib.parse.quote(p.path, safe="/"),
                                          p.query, p.fragment))
    except Exception:
        pass
    return u

def _m3u8_seg_live(master_url: str, master_head: bytes, timeout: float) -> bool:
    """m3u8 首分片探活：防「僵尸 master」（主清单在、分片全 404）被选中。
    保守：只在分片明确死（404/HTML 错误页）时判死，探测不出结果就放行，避免误杀活线。"""
    try:
        text = master_head.decode("utf-8", "replace")
        segs = [l.strip() for l in text.splitlines()
                if l.strip() and not l.lstrip().startswith("#")]
        if not segs:
            return True
        seg = segs[0]
        if seg.startswith("//"):
            seg = "https:" + seg
        elif not seg.startswith("http"):
            # 根相对（/tg/38/...）必须拼在域名根上；相对（0000000.ts）拼在 master 目录下 → urljoin 两种都对
            seg = urllib.parse.urljoin(master_url, seg)
        seg = _py_norm_url(seg)
        req = urllib.request.Request(seg, headers={"User-Agent": _DOUBAN_UA,
                                                   "Range": "bytes=0-2047"})
        with urllib.request.urlopen(req, timeout=min(timeout, 6.0)) as s:
            sb = s.read(2048)
            ct = (s.headers.get("Content-Type") or "").lower()
            if "text/html" in ct and b"<html" in sb.lower()[:300]:
                return False
            if b"\x47" in sb[:400] or b"ftyp" in sb[:128] or b"#EXTM3U" in sb:
                return True
            return len(sb) >= 512
    except urllib.error.HTTPError:
        return False
    except Exception:
        return True

def _url_live(url: str, timeout: float = 8.0) -> Any:
    """CDN 直链存活校验 → True(活) / False(确认死) / None(Render 连不上，无法判定)。

    Render 在新加坡：国内 CDN（如 rrcdnbf6）从这里 502/超时，但 **手机端 302 后是直连 CDN 拉流的**
    —— 「Render 连不上」不等于「死」。只有拿到坏响应（HTML 错误页 / 404 / 僵尸 m3u8 分片）才判死。"""
    u = _py_norm_url(str(url or ""))
    if not u.startswith("http"):
        return False
    now = time.time()
    with _PYV_LOCK:
        hit = _PY_URL_LIVE.get(u)
        if hit and (now - hit[0]) < 300:
            return hit[1]                 # True / False / None 都缓存
    _MKV = bytes([0x1a, 0x45, 0xdf, 0xa3])
    alive: Any = False
    try:
        req = urllib.request.Request(u, headers={
            "User-Agent": _DOUBAN_UA, "Range": "bytes=0-1023"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            head = r.read(1024)
            ctype = (r.headers.get("Content-Type") or "").lower()
            hl = head.lstrip().lower()
            if hl.startswith(b"<!doctype") or hl.startswith(b"<html") or "text/html" in ctype:
                alive = False
            elif "mpegurl" in ctype or hl.startswith(b"#extm3u"):
                alive = _m3u8_seg_live(u, head, timeout)
            elif "video/" in ctype or b"ftyp" in head[:128] or head[:4] == _MKV:
                alive = True
    except urllib.error.HTTPError as _he:
        # 实测：rrcdnbf6 等国内 CDN 对海外 IP 回 404（国内沙箱同一 URL 是 206 m3u8）；
        # Cloudflare 国内源站海外边缘回 521/522。https 直连线是「手机 302 后直连拉流」，
        # Render 只是个 302 方 → 海外拿到 4xx/5xx 一律按「无法判定」(None) 放行；
        # http 线要过 Render 的 /emby/m3u8 代理（混内容），Render 够不着就真没戏 → 判死。
        alive = None if u.startswith("https") else False
    except Exception:
        alive = None                      # 网络错误/超时 → Render 无法判定（可能国内 CDN）
    with _PYV_LOCK:
        _PY_URL_LIVE[u] = (now, alive)
        if len(_PY_URL_LIVE) > 500:
            for k in list(_PY_URL_LIVE)[:150]:
                _PY_URL_LIVE.pop(k, None)
    return alive


def _url_accept(u: str, lv: Any) -> bool:
    """存活判定 → 是否放行：True 放行；None 时 https 放行（手机直连 CDN）/ http 拒绝（混内容走代理，Render 都够不着就废了）；False 拒绝。"""
    if lv is True:
        return True
    if lv is None:
        return u.startswith("https")
    return False


def _py_is_local_url(u: str) -> bool:
    """py 爬虫在宿主进程里起的本地代理（127.0.0.1:port/s/xxx）——远端客户端够不着，当没解出来"""
    try:
        h = (urllib.parse.urlparse(str(u or "")).hostname or "").lower()
    except Exception:
        return False
    return h in ("localhost", "0.0.0.0", "::1") or h.startswith("127.")

def _py_resolve_ep(name: str, vid: str, e: Dict[str, Any], froms: List[str]) -> str:
    """解析「这一条线路的这一集」：playerContent + CDN 存活校验；按 season/index 缓存 600s。"""
    raw = _py_norm_url(str(e.get("url") or ""))
    if raw.startswith("http"):
        if _py_is_local_url(raw):
            return ""
        return raw if _url_accept(raw, _url_live(raw)) else ""
    snum = int(e.get("season") or 1)
    key = "url:%s|%s|s%d|e%s" % (name, vid, snum, e.get("index"))
    now = time.time()
    with _PYV_LOCK:
        hit = _PYV_CACHE.get(key)
        if hit:
            # 成功值缓存 600s；空值(死线)只缓存 90s，避免一直重试死线
            if (now - hit[0]) < (600 if hit[1] else 90):
                return str(hit[1] or "")
    sp = _py_spider(name)
    if not sp:
        return ""
    fl = froms[snum - 1] if 0 < snum <= len(froms) and froms[snum - 1] else (froms[0] if froms else "")
    _s = _py_net(name, 12)
    if _s is None:
        return ""
    try:
        pr = sp.playerContent(fl, raw, None) or {}
        u = _py_norm_url(str(pr.get("url") or ""))
    except Exception:
        u = ""
    finally:
        _py_net_done(_s)
    if u and _py_is_local_url(u):
        u = ""          # 爬虫本地代理地址（127.0.0.1）→ 客户端够不着 → 当没解出来，换线
    if u and ("token=" in u or "/pan" in u):
        pass            # 令牌型链接：每访问一次耗一次配额 → 不预探测，直接交给播放器
    elif u and not _url_accept(u, _url_live(u)):
        u = ""          # 死线（返回 HTML 的错误页）/ http 连不上 → 当空，交给上层换线
    with _PYV_LOCK:
        _PYV_CACHE[key] = (now, u)
        if u:
            _PY_PREF_LINE["%s|%s" % (name, vid)] = snum
    return u

def _py_resolve_stream(name: str, vid: str, ep_index: int) -> str:
    """换线兜底：优先「上次成功的线路」，其次同集其他线路，再任一线；2 路并行探测。"""
    vod = _py_detail(name, vid)
    if not vod:
        return ""
    eps = _emby_episodes_from_vod(vod)
    if not eps:
        return ""
    froms = str(vod.get("vod_play_from") or "").split("$$$")
    target = ep_index % max(1, len(eps))
    want_ei = int(eps[target].get("index") or 1)
    with _PYV_LOCK:
        pref = int(_PY_PREF_LINE.get("%s|%s" % (name, vid)) or 0)

    cand: List[Dict[str, Any]] = []

    def _add(e):
        if e is not None and e not in cand:
            cand.append(e)

    if pref:
        for e in eps:
            if int(e.get("season") or 1) == pref and int(e.get("index") or 0) == want_ei:
                _add(e)
                break
    _add(eps[target])
    for e in eps:
        if int(e.get("index") or 0) == want_ei:
            _add(e)
    for e in eps:
        _add(e)
    cand = cand[:6]

    # 2 路并行（和 _py_net 的每源 2 并发名额一致）；谁先解出活链就用谁
    weak = ""
    try:
        from concurrent.futures import ThreadPoolExecutor, as_completed
        ex = ThreadPoolExecutor(max_workers=2)
        try:
            futs = [ex.submit(_py_resolve_ep, name, vid, e, froms) for e in cand]
            for f in as_completed(futs):
                try:
                    u = f.result()
                except Exception:
                    u = ""
                if not u or _py_is_local_url(u):
                    continue
                if "/pan" in u:          # pan*.php：伪 PNG 分片，普通播放器放不了 → 只做最后备选
                    weak = weak or u
                    continue
                return u
        finally:
            ex.shutdown(wait=False)
        if weak:
            return weak
        return ""
    except Exception as exc:
        print("[host] py resolve pool: %s" % exc)
    return ""

def _py_stream_url(item_id: str, base: str) -> str:
    if item_id.startswith("pye:"):
        name, vid, num = _py_ep_parts(item_id)
    else:
        name, vid, num = item_id.split(":")[1], _py_vid_dec(item_id.split(":")[2]), 0
    return _py_resolve_stream(name, vid, num)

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
        vod = _py_detail(pp[1], _py_vid_dec(pp[2]), wait=0.4) if len(pp) >= 3 else None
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
  <li><b>影视仓 py 加载器源（椰子4K，type:3）：</b><code>__BASE__/py.json</code>（爬虫：<code>__BASE__/py/yezi4k.py</code>）</li>
  <li><b>Emby 客户端（爆米花 / SenPlayer / CapyPlayer）：</b>服务器地址 <code>__BASE__</code>，用户名密码随便填（里面含 9 个 MediaHub 库 + 12 个「免扫4K」库 + 5 个「py 源」库：椰子4K）</li>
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
                elif _kind == "m3u8":
                    _body = _payload if isinstance(_payload, (bytes, bytearray)) else str(_payload).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/vnd.apple.mpegurl")
                    self.send_header("Content-Length", str(len(_body)))
                    self.send_header("Access-Control-Allow-Origin", "*")
                    self.send_header("Cache-Control", "no-store")
                    self.end_headers()
                    self.wfile.write(_body)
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
                    "dav_probe": {"alive": _DAV_PROBE["alive"], "ts": _DAV_PROBE["ts"],
                                  "detail": _DAV_PROBE["detail"]},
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
                page = INDEX_HTML.replace("__BASE__", "http://" + host)
                if _dav_upstream_dead():
                    page = page.replace(
                        "<body>",
                        '<body><div style="background:#fff3f0;border:1px solid #efb39e;color:#8a2b10;'
                        'padding:10px 14px;border-radius:8px;margin:12px 0">⚠️ MediaHub 基础库上游'
                        '（webdav.fucku.top → 123pan CDN）暂无下载权限（403 50002），基础库暂时不可播；'
                        '免扫4K / 椰子4K 库不受影响。自动探测中，恢复后自动解除。</div>', 1)
                self._send_html(page)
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
    try:
        _dav_probe_disk_load()
    except Exception:
        pass
    try:
        _dav_probe_kick()   # 启动即探一次（single-flight，不依赖预热链）
    except Exception:
        pass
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
    threading.Thread(target=_dav_probe_loop, daemon=True).start()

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

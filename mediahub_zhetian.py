#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
遮天法 v3.1+（九秘归一 · 万法归宗 · 八境圆满 · 大帝路由）
MediaHub 资源库影视源 —— https://webdav.fucku.top

====================================================================
站点分析（/分析 webdav.fucku.top）
--------------------------------------------------------------------
* 站点：MediaHub「123 云盘共享资源库」，纯 JSON API，无 HTML 列表页；
* 接口（匿名公开，全部无需登录）：
    GET /api/v1/resources?page=1&q=&visibility=all&limit=24
        -> {"items":[{"id","name","visible","created"}],"total","page","limit","has_next"}
    GET /api/v1/files?q=关键词
        -> {"items":[{"id"(资源id),"name"(文件名),"share"(资源名),"size"}],"index_ready"}
    GET /api/v1/resources/{id}?page=1      (100 条/页)
        -> {"id","name","count","total_size","page","files":[{"name","size"}],"has_next"}
    GET /api/v1/resources/{id}/dav?name=文件名
        -> {"path","url"}                 (url 即 302 到 123 云盘 CDN 的直链)
* 无分类 / 无封面 / 无简介，按入库时间倒序；分类用「关键词 / 年份」伪分类实现；
* 播放：/dav 返回的 url GET+Range 会 302 到 123 CDN（206 Partial Content）；
* 剧集 id 约定："{资源id}|{urlsafe_base64(文件名)}"，playerContent 时现取 /dav。

遮天境判定：无加密 / 无反爬 / 无混合内容 —— 防御等级 0 → 轮海·彼岸，
本文件在通用八境之上追加 MediaHubSpider 站点适配层（配置驱动，DEFAULT_CONFIG）。

v3.1 修复自检（对应指南第 4 章 15 项问题）：
  [0] JieJingBase 已补 getName / isVideoFormat / manualVideoCheck
  [1] sec-ch-ua 内部双引号全部转义（见 headers）
  [2] ZhenZiMi.proxy_url 末尾 f-string 闭合
  [3] XianTai_DiJiuTian._ensure_sub_spider 防递归（强制降级化龙）
  [4] DongTian._fetch 中 cffi_requests 按模块直接 .get()
  [5] RealmConfig.get 支持多级路径，未命中返回 default
  [6] 所有端点从 DEFAULT_CONFIG["endpoints"] 读取，无硬编码
  [7] categoryContent 使用 tid 参数
  [8] playerContent 使用 flag 参数（flag_hosts / 日志）
  [9] detailContent 遍历全部 ids
 [10] 异常分级：Timeout / HTTPError / JSONDecodeError 分开处理
 [11] LunHai 不再硬编码 /api.php/web/
 [12] 所有方法禁用裸 except: pass
 [13] 模块 vs 对象：curl_cffi.requests 是模块
 [14] 配置优先于硬编码（DEFAULT_CONFIG + 外部 YAML/JSON）
 [15] 参数必用：tid / flag / quick / pg / filter 均在方法体内有实际作用

部署：
  1) dr_py / py-drpy：上传至 spiders/，index.json 增加
     {"key":"mediahub_zhetian","name":"MediaHub资源库","type":3,"api":"mediahub_zhetian.py"}
  2) TVBox py 宿主：模块底部已导出 Spider = MediaHubSpider
  3) 自检：python3 mediahub_zhetian.py --self-test
  4) 联调：python3 mediahub_zhetian.py --live
"""

from __future__ import annotations

import base64
import copy
import hashlib
import html as html_lib
import json
import os
import random
import re
import sys
import time
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

try:
    import requests
except Exception:  # pragma: no cover - 允许无 requests 的宿主降级到 urllib
    requests = None

try:
    from bs4 import BeautifulSoup
except Exception:  # pragma: no cover - 允许无 bs4 时走正则回退
    BeautifulSoup = None

try:
    from base.spider import Spider as _HostSpider
except Exception:  # 独立运行时使用本地最小基类
    _HostSpider = None


# ====================================================================
# 一、全局配置（DEFAULT_CONFIG）—— 适配新站只改这里
# ====================================================================

DEFAULT_CONFIG: Dict[str, Any] = {
    "name": "MediaHub资源库",
    "host": "https://webdav.fucku.top",
    "site_url": "https://webdav.fucku.top",
    "api_base": "/api/v1/",
    "domain_candidates": ["https://webdav.fucku.top"],

    # ---- 端点（禁止硬编码路径，一律从这里取） ----
    "endpoints": {
        "home": "resources",
        "category": "resources",
        "search": "resources",
        "file_search": "files",
        "detail": "resources/{id}",
        "dav": "resources/{id}/dav",
        "play_parse": "",
    },

    # ---- 分页 ----
    "pagination": {
        "page_param": "page",
        "limit_param": "limit",
        "page_size": 24,
        "page_start": 1,
        "visibility": "all",
        "max_detail_pages": 20,
    },

    # ---- 字段映射（列表接口：items[] 内字段名） ----
    "fields": {
        "vod_id": "id",
        "vod_name": "name",
        "vod_pic": "",
        "vod_remarks": "created",
        "vod_year": "",
        "vod_area": "",
        "vod_actor": "",
        "vod_director": "",
        "vod_type": "",
        "vod_score": "",
        "vod_content": "description",
    },

    # ---- 响应结构 ----
    "response": {
        "code_field": "",
        "code_success": 0,
        "data_field": "",
        "list_field": "items",
        "total_field": "total",
        "page_field": "page",
        "limit_field": "limit",
        "has_next_field": "has_next",
    },

    # ---- 导航分类（站点无原生分类，用 关键词 / 年份 伪分类） ----
    "catalog": [
        {"type_id": "latest", "type_name": "最新资源"},
        {"type_id": "kw:豆瓣", "type_name": "豆瓣好评"},
        {"type_id": "kw:电影", "type_name": "电影"},
        {"type_id": "kw:电视剧", "type_name": "电视剧"},
        {"type_id": "kw:综艺", "type_name": "综艺"},
        {"type_id": "kw:短剧", "type_name": "短剧"},
        {"type_id": "kw:纪录片", "type_name": "纪录片"},
        {"type_id": "kw:动漫", "type_name": "动漫"},
        {"type_id": "kw:都市", "type_name": "都市"},
        {"type_id": "kw:古装", "type_name": "古装"},
        {"type_id": "kw:战争", "type_name": "战争"},
        {"type_id": "kw:恐怖", "type_name": "恐怖"},
        {"type_id": "kw:惊悚", "type_name": "惊悚"},
        {"type_id": "kw:悬疑", "type_name": "悬疑"},
        {"type_id": "kw:喜剧", "type_name": "喜剧"},
        {"type_id": "kw:爱情", "type_name": "爱情"},
        {"type_id": "kw:动作", "type_name": "动作"},
        {"type_id": "kw:犯罪", "type_name": "犯罪"},
        {"type_id": "kw:科幻", "type_name": "科幻"},
        {"type_id": "kw:武侠", "type_name": "武侠"},
        {"type_id": "kw:奇幻", "type_name": "奇幻"},
        {"type_id": "kw:1080p", "type_name": "1080p·手机可播"},
        {"type_id": "kw:4K", "type_name": "4K专区"},
        {"type_id": "kw:蓝光", "type_name": "蓝光原盘"},
        {"type_id": "kw:合集", "type_name": "合集"},
        {"type_id": "year:2026", "type_name": "2026年"},
        {"type_id": "year:2025", "type_name": "2025年"},
        {"type_id": "year:2024", "type_name": "2024年"},
        {"type_id": "year:2023", "type_name": "2023年"},
        {"type_id": "year:2022", "type_name": "2022年"},
    ],

    # ---- 封面占位（站点无海报，用站内 favicon） ----
    "poster": "https://webdav.fucku.top/favicon.ico",

    # ---- 详情 / 剧集 ----
    "detail": {
        "page_size": 100,
        "max_pages": 20,
        "line_name": "MediaHub",
        "main_episode_label": "正片",
        "dav_inline": True,
        "dav_inline_max": 400,
        "dav_workers": 16,
        "video_exts": [
            ".mkv", ".mp4", ".mov", ".avi", ".ts", ".m2ts", ".iso", ".wmv",
            ".flv", ".rmvb", ".webm", ".mpg", ".mpeg", ".m4v", ".vob", ".f4v", ".3gp",
        ],
        "ignore_exts": [
            ".nfo", ".jpg", ".jpeg", ".png", ".webp", ".gif", ".bmp", ".txt",
            ".srt", ".ass", ".ssa", ".sub", ".idx", ".sup", ".pdf", ".mobi",
            ".epub", ".azw3", ".torrent", ".js", ".json", ".url", ".htm",
            ".html", ".zip", ".rar", ".7z", ".exe", ".md", ".xml",
        ],
    },

    # ---- 播放 ----
    "player": {
        "referer": "https://webdav.fucku.top/",
        "timeout": 20,
        "flag_hosts": {},
    },

    # ---- 以下为八境通用能力配置（MediaHub 用不到，保持默认关闭） ----
    "encryption": {"enabled": False, "type": "aes-128-cbc", "key": "", "iv": ""},

    "parsing": {
        "list_selector": "div.video-item",
        "title_selector": "a.title",
        "pic_selector": "img",
        "link_selector": "a",
        "remark_selector": "span.remark",
        "use_bs4": True,
        "fallback_regex": True,
    },

    "proxy": {
        "enabled": False,
        "port": 9979,
        "fallback_ports": [9980, 9981, 9982, 9983],
        "xor_decrypt": False,
        "xor_key": 18,
    },

    "m3u8_clean": {
        "enabled": True,
        "ad_keywords": ["ad", "ads", "advert", "advertisement", "preroll", "midroll", "postroll", "sponsor", "banner", "promo"],
        "min_duration": 1.2,
        "skip_first_n": 0,
    },

    "retry": {"max_retries": 3, "backoff_factor": 0.8, "timeout": 15},
    "delay": {"enabled": False, "min_seconds": 0.2, "max_seconds": 0.8},

    "player_extract": {
        "13_layers": [
            {"name": "player_aaaa 变量", "pattern": r"var\s+(player_\w+)\s*=\s*(\{.*?\});"},
            {"name": "player_bbb 变量", "pattern": r"player_bbb\s*=\s*(\{.*?\})"},
            {"name": "JSON url 字段", "pattern": r'"url"\s*:\s*"([^"]+)"'},
            {"name": "JS url 字段", "pattern": r"url\s*[:=]\s*['\"]([^'\"]+)['\"]"},
            {"name": "src 属性", "pattern": r'src\s*=\s*["\']([^"\']+)["\']'},
            {"name": "data-url 属性", "pattern": r'data-url\s*=\s*["\']([^"\']+)["\']'},
            {"name": "initPlayer 调用", "pattern": r"initPlayer\(\s*'[^']*'\s*,\s*'([^']+)'"},
            {"name": "source 标签", "pattern": r'<source[^>]+src=["\']([^"\']+)["\']'},
            {"name": "video 标签", "pattern": r'<video[^>]+src=["\']([^"\']+)["\']'},
            {"name": "m3u8 直链", "pattern": r"(https?:\\?/\\?/[^\s\"'<>]+\.m3u8[^\s\"'<>]*)"},
            {"name": "mp4 直链", "pattern": r"(https?:\\?/\\?/[^\s\"'<>]+\.mp4[^\s\"'<>]*)"},
            {"name": "HTML 实体转义 URL", "pattern": r"(https?://[^\s\"'<>]+(?:\.m3u8|\.mp4)[^\s\"'<>]*)"},
            {"name": "base64 播放参数", "pattern": r"(?:url|src|play)\s*[:=]\s*['\"]([A-Za-z0-9+/=]{20,})['\"]"},
        ]
    },

    "protobuf": {"enabled": False, "endpoint": "", "decode_finger": "", "decode_id": "", "decode_sk": ""},
    "signature": {
        "enabled": False,
        "type": "md5",
        "secret_key": "",
        "params_order": "alphabetical",
        "exclude_params": ["sign", "signature"],
    },

    "headers": {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "zh-CN,zh;q=0.9",
        "Referer": "https://webdav.fucku.top/",
        # 修复 1（v3.1）：sec-ch-ua 内部所有双引号必须转义为 \"
        "sec-ch-ua": "\"Chromium\";v=\"131\", \"Not_A Brand\";v=\"24\"",
    },

    "ua_pool": [
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Linux; Android 14; Pixel 8 Pro) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36",
    ],

    "fallback_classes": [],
    "debug": False,

    # 洞天境（HTMX / SPA）站点参数：换站时改这里
    "洞天": {
        "htmx": {
            "headers": {"HX-Request": "true", "HX-Target": "main"},
            "content_api_use_htmx": True,
        },
        "endpoints": {
            "discover": "/discover/{type}",
            "search": "/api/htmx/search?kw={kw}",
            "play": "/play/{src}/{vod}",
        },
        "regex": {
            "episode_list": r"episodeList\s*=\s*(\[.*?\]);",
            "init_player": r"initPlayer\(\s*'[^']*'\s*,\s*'([^']+)'\s*,",
        },
    },
}


def _deep_merge(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    """递归合并配置：override 覆盖 base，不修改入参。"""
    result = copy.deepcopy(base) if isinstance(base, dict) else {}
    if not isinstance(override, dict):
        return result
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = _deep_merge(result[key], value)
        else:
            result[key] = copy.deepcopy(value)
    return result


# ====================================================================
# 二、基础设施：Logger / Stats / RealmConfig / BaseSpider
# ====================================================================

class Logger:
    """极简日志器：所有输出带 [源名][级别][模块] 前缀，便于多源调试。"""

    LEVELS = {"debug": 10, "info": 20, "warning": 30, "error": 40}

    def __init__(self, name: str = "遮天", level: str = "warning"):
        self.name = str(name or "遮天")
        self.level = self.LEVELS.get(str(level).lower(), 30)

    def _emit(self, level: str, tag: str, message: Any) -> None:
        if self.LEVELS.get(level, 30) < self.level:
            return
        try:
            print("[%s][%s][%s] %s" % (self.name, level.upper(), tag, message))
        except Exception:
            pass

    def debug(self, tag: str, message: Any) -> None:
        self._emit("debug", tag, message)

    def info(self, tag: str, message: Any) -> None:
        self._emit("info", tag, message)

    def warning(self, tag: str, message: Any) -> None:
        self._emit("warning", tag, message)

    def error(self, tag: str, message: Any) -> None:
        self._emit("error", tag, message)


class Stats:
    """计数器（调试用，不参与业务逻辑）。"""

    def __init__(self) -> None:
        self._data: Dict[str, int] = {}

    def inc(self, key: str, delta: int = 1) -> None:
        self._data[key] = self._data.get(key, 0) + int(delta)

    def snapshot(self) -> Dict[str, int]:
        return dict(self._data)


class RealmConfig:
    """配置单例：DEFAULT_CONFIG 为底，可 load() 外部 YAML/JSON 覆盖。"""

    _instance: Optional["RealmConfig"] = None

    def __new__(cls) -> "RealmConfig":
        if cls._instance is None:
            cls._instance = super(RealmConfig, cls).__new__(cls)
            cls._instance._config = copy.deepcopy(DEFAULT_CONFIG)
        return cls._instance

    def __init__(self) -> None:
        if getattr(self, "_config", None) is None:
            self._config = copy.deepcopy(DEFAULT_CONFIG)

    def raw(self) -> Dict[str, Any]:
        """返回内部配置字典（供需要整份 dict 的工具使用）。"""
        return self._config

    def reset(self) -> None:
        self._config = copy.deepcopy(DEFAULT_CONFIG)

    def get(self, *keys: Any, default: Any = None) -> Any:
        """多级取值：cfg.get("response", "code_field", default="code")。
        支持 dict 的 str 键和 list 的 int 下标；缺失时返回 default，不抛异常。
        """
        current: Any = self._config
        for key in keys:
            if isinstance(current, dict) and key in current:
                current = current[key]
            elif isinstance(current, list) and isinstance(key, int) and 0 <= key < len(current):
                current = current[key]
            else:
                return default
        return current

    def set(self, *keys: Any, value: Any = None) -> None:
        if not keys:
            return
        current: Any = self._config
        for key in keys[:-1]:
            if not isinstance(current, dict):
                return
            if key not in current or not isinstance(current[key], dict):
                current[key] = {}
            current = current[key]
        if isinstance(current, dict):
            current[keys[-1]] = value

    def load(self, path: str) -> bool:
        """加载外部 YAML/JSON 配置并深合并；失败返回 False（不抛异常）。"""
        try:
            if not path or not os.path.exists(path):
                return False
            with open(path, "r", encoding="utf-8") as handle:
                raw_text = handle.read()
            data: Any = None
            if path.lower().endswith(".json"):
                data = json.loads(raw_text)
            else:
                try:
                    import yaml  # type: ignore
                    data = yaml.safe_load(raw_text)
                except Exception:
                    data = json.loads(raw_text)
            if not isinstance(data, dict):
                return False
            self._config = _deep_merge(self._config, data)
            return True
        except Exception:
            return False


if _HostSpider is not None:
    BaseSpider = _HostSpider
else:
    class BaseSpider(object):  # type: ignore[no-redef]
        """独立运行时的最小宿主基类，契约与 base.spider.Spider 对齐。"""

        def init(self, extend: str = "") -> None:
            self.extend = extend


# ====================================================================
# 三、九秘 · 核心能力库（临兵斗者皆阵列前行 + 逆）
# ====================================================================

class BingZiMi:
    """兵字秘 · 诛仙四剑 —— 万法解密：AES-CBC / XOR / Base64 / URL / 多层组合。"""

    @staticmethod
    def _to_bytes(data: Any, input_format: str = "hex") -> bytes:
        if isinstance(data, (bytes, bytearray)):
            return bytes(data)
        text = str(data or "").strip()
        if input_format == "base64":
            padded = text + "=" * (-len(text) % 4)
            return base64.urlsafe_b64decode(padded)
        if input_format == "raw":
            return text.encode("utf-8")
        cleaned = re.sub(r"\s+", "", text)
        return bytes.fromhex(cleaned)

    @staticmethod
    def aes_cbc_decrypt(encrypted_data: Any, key: Any, iv: Any = None,
                        iv_prefix: bool = True, input_format: str = "hex") -> Optional[str]:
        """AES-CBC 解密：key 不足 16 字节时自动 MD5 补齐；iv_prefix 时取密文前 16 字节作 IV。"""
        try:
            from Crypto.Cipher import AES  # type: ignore
            from Crypto.Util.Padding import unpad  # type: ignore
        except Exception:
            return None
        try:
            raw = BingZiMi._to_bytes(encrypted_data, input_format)
            key_bytes = str(key or "").encode("utf-8")
            if len(key_bytes) not in (16, 24, 32):
                key_bytes = hashlib.md5(key_bytes).digest()
            iv_bytes: bytes
            if iv is not None and str(iv) != "":
                iv_bytes = str(iv).encode("utf-8")[:16].ljust(16, b"\0")
            elif iv_prefix and len(raw) > 16:
                iv_bytes = raw[:16]
                raw = raw[16:]
            else:
                iv_bytes = key_bytes[:16] if len(key_bytes) >= 16 else hashlib.md5(key_bytes).digest()
            cipher = AES.new(key_bytes, AES.MODE_CBC, iv_bytes)
            plain = cipher.decrypt(raw)
            try:
                plain = unpad(plain, AES.block_size)
            except Exception:
                pass
            return plain.decode("utf-8", "ignore")
        except Exception:
            return None

    @staticmethod
    def base64_decode(data: Any) -> Optional[str]:
        try:
            text = str(data or "").strip().replace("-", "+").replace("_", "/")
            padded = text + "=" * (-len(text) % 4)
            raw = base64.b64decode(padded, validate=False)
            try:
                return raw.decode("utf-8")
            except Exception:
                return raw.decode("latin-1", "ignore")
        except Exception:
            return None

    @staticmethod
    def xor_decrypt(data: Any, key: int = 18, prefix_bytes: int = 4096) -> bytes:
        """前 N 字节异或（图片 / 视频流常见），key 为单字节整数。"""
        try:
            raw = bytes(data) if isinstance(data, (bytes, bytearray)) else str(data).encode("utf-8")
            size = len(raw) if not prefix_bytes or int(prefix_bytes) <= 0 else min(len(raw), int(prefix_bytes))
            out = bytearray(raw)
            mask = int(key) & 0xFF
            for index in range(size):
                out[index] ^= mask
            return bytes(out)
        except Exception:
            return b""

    @staticmethod
    def url_decode(data: Any) -> str:
        try:
            return urllib.parse.unquote(str(data or ""))
        except Exception:
            return str(data or "")

    @staticmethod
    def multi_layer_decrypt(data: Any, methods: Optional[List[str]] = None) -> Any:
        """链式多层解密，默认 base64 → url → hex。"""
        order = methods if methods else ["base64", "url", "hex"]
        value: Any = data
        for method in order:
            name = str(method or "").lower()
            if name == "base64":
                decoded = BingZiMi.base64_decode(value)
                if decoded is not None:
                    value = decoded
            elif name == "url":
                value = BingZiMi.url_decode(value)
            elif name == "hex":
                try:
                    value = bytes.fromhex(re.sub(r"\s+", "", str(value))).decode("utf-8", "ignore")
                except Exception:
                    pass
            elif name == "xor":
                value = BingZiMi.xor_decrypt(value)
        return value


class DouZiMi:
    """斗字秘 · 吞天魔罐 —— 战斗解析：BS4 + 正则双引擎、标题清洗、图片修复。"""

    @staticmethod
    def clean_text(raw: Any) -> str:
        try:
            text = re.sub(r"<[^>]+>", "", str(raw or ""))
            text = html_lib.unescape(text)
            return re.sub(r"\s+", " ", text).strip()
        except Exception:
            return ""

    @staticmethod
    def fix_pic(url: Any, host: str = "", proxy_func: Any = None) -> str:
        try:
            value = str(url or "").strip()
            if not value:
                return ""
            if value.startswith("//"):
                value = "https:" + value
            elif value.startswith("/") and host:
                value = str(host).rstrip("/") + value
            elif not re.match(r"^https?://", value) and host:
                value = str(host).rstrip("/") + "/" + value.lstrip("/")
            if proxy_func is not None and value:
                try:
                    value = proxy_func(value) or value
                except Exception:
                    pass
            return value
        except Exception:
            return ""

    @staticmethod
    def extract_by_regex(html: Any, patterns: Optional[List[Any]] = None) -> List[str]:
        results: List[str] = []
        for item in patterns or []:
            try:
                if isinstance(item, dict):
                    pattern = str(item.get("pattern", ""))
                    group = int(item.get("group", 1) or 1)
                else:
                    pattern = str(item or "")
                    group = 1
                if not pattern:
                    continue
                for match in re.findall(pattern, str(html or ""), re.S):
                    if isinstance(match, tuple):
                        value = match[group - 1] if 0 < group <= len(match) else match[0]
                    else:
                        value = match
                    if value:
                        results.append(str(value))
            except Exception:
                continue
        return results

    @staticmethod
    def parse_video_list(html: Any, config: Optional[Dict[str, Any]] = None) -> List[Dict[str, str]]:
        """BS4 第一层 → 正则回退；返回 [{vod_id, vod_name, vod_pic, vod_remarks, link}]。"""
        cfg = config if isinstance(config, dict) else DEFAULT_CONFIG
        parsing = cfg.get("parsing", {}) if isinstance(cfg.get("parsing"), dict) else {}
        items: List[Dict[str, str]] = []
        list_selector = str(parsing.get("list_selector", "div.video-item") or "div.video-item")
        if BeautifulSoup is not None and parsing.get("use_bs4", True):
            try:
                soup = BeautifulSoup(str(html or ""), "html.parser")
                for block in soup.select(list_selector):
                    title_tag = block.select_one(str(parsing.get("title_selector", "a.title")))
                    link_tag = block.select_one(str(parsing.get("link_selector", "a")))
                    img_tag = block.select_one(str(parsing.get("pic_selector", "img")))
                    remark_tag = block.select_one(str(parsing.get("remark_selector", "span.remark")))
                    link = str(link_tag.get("href", "")) if link_tag is not None else ""
                    items.append({
                        "vod_id": link.rstrip("/").split("/")[-1] if link else "",
                        "vod_name": DouZiMi.clean_text(title_tag.get_text() if title_tag else ""),
                        "vod_pic": str(img_tag.get("src", "")) if img_tag is not None else "",
                        "vod_remarks": DouZiMi.clean_text(remark_tag.get_text() if remark_tag else ""),
                        "link": link,
                    })
                if items:
                    return items
            except Exception:
                items = []
        if parsing.get("fallback_regex", True):
            try:
                pattern = r'<a[^>]+href="([^"]+)"[^>]*>.*?<img[^>]+src="([^"]+)"[^>]*>.*?(?:title|alt)="([^"]*)"'
                for link, pic, title in re.findall(pattern, str(html or ""), re.S)[:60]:
                    items.append({
                        "vod_id": str(link).rstrip("/").split("/")[-1],
                        "vod_name": DouZiMi.clean_text(title),
                        "vod_pic": str(pic),
                        "vod_remarks": "",
                        "link": str(link),
                    })
            except Exception:
                pass
        return items


class ZheZiMi:
    """者字秘 · 无始钟 —— 不死之身：safe_call / safe_get / 指数退避重试。"""

    @staticmethod
    def safe_call(func: Any, *args: Any, **kwargs: Any) -> Any:
        try:
            return func(*args, **kwargs)
        except Exception:
            return None

    @staticmethod
    def safe_get(data: Any, key: Any, default: Any = "") -> Any:
        """点号路径安全取值：safe_get(d, "data.list.0.title")。"""
        try:
            current = data
            for part in str(key).split("."):
                if isinstance(current, dict):
                    if part not in current:
                        return default
                    current = current[part]
                elif isinstance(current, list):
                    index = int(part)
                    if index < 0 or index >= len(current):
                        return default
                    current = current[index]
                else:
                    return default
            return current if current is not None else default
        except Exception:
            return default

    @staticmethod
    def retry_with_backoff(func: Any, max_retries: int = 3, backoff_factor: float = 1.0) -> Any:
        attempts = max(1, int(max_retries or 1))
        last: Any = None
        for attempt in range(attempts):
            last = ZheZiMi.safe_call(func)
            if last:
                return last
            if attempt < attempts - 1:
                try:
                    time.sleep(float(backoff_factor) * (2 ** attempt))
                except Exception:
                    pass
        return last


class JieZiMi:
    """皆字秘 · 仙珍图 —— 净世咒：m3u8 广告分片识别与清洗。"""

    @staticmethod
    def absolutize_m3u8(text: Any, base_url: str) -> str:
        try:
            lines = str(text or "").splitlines()
            out: List[str] = []
            for line in lines:
                stripped = line.strip()
                if (not stripped) or stripped.startswith("#"):
                    out.append(line)
                else:
                    out.append(urllib.parse.urljoin(base_url, stripped))
            return "\n".join(out)
        except Exception:
            return str(text or "")

    @staticmethod
    def clean_m3u8(text: Any, base_url: str = "", config: Optional[Dict[str, Any]] = None) -> str:
        """三重过滤：关键词 + 短时长 + 前 N 段；并重写 #EXT-X-MEDIA-SEQUENCE。"""
        try:
            cfg = config if isinstance(config, dict) else DEFAULT_CONFIG
            clean_cfg = cfg.get("m3u8_clean", {}) if isinstance(cfg.get("m3u8_clean"), dict) else {}
            if not clean_cfg.get("enabled", True):
                return JieZiMi.absolutize_m3u8(text, base_url) if base_url else str(text or "")
            lines = [line.rstrip("\r") for line in str(text or "").splitlines()]
            keywords = [str(k).lower() for k in (clean_cfg.get("ad_keywords") or [])]
            min_duration = float(clean_cfg.get("min_duration", 1.2) or 0)
            skip_first_n = int(clean_cfg.get("skip_first_n", 0) or 0)
            media_sequence: Optional[str] = None
            segments: List[Dict[str, Any]] = []
            pending_tags: List[str] = []
            duration = 0.0
            for line in lines:
                stripped = line.strip()
                if not stripped:
                    continue
                if stripped.startswith("#EXT-X-MEDIA-SEQUENCE"):
                    media_sequence = stripped
                    continue
                if stripped.startswith("#"):
                    if stripped.startswith("#EXTINF"):
                        try:
                            duration = float(stripped.split(":", 1)[1].split(",")[0])
                        except Exception:
                            duration = 0.0
                    pending_tags.append(stripped)
                    continue
                segments.append({"tags": pending_tags, "uri": stripped, "duration": duration})
                pending_tags = []
                duration = 0.0
            if not segments:
                return JieZiMi.absolutize_m3u8(text, base_url) if base_url else str(text or "")
            kept: List[Dict[str, Any]] = []
            for index, segment in enumerate(segments):
                uri_low = str(segment["uri"]).lower()
                if skip_first_n and index < skip_first_n:
                    continue
                if min_duration and segment["duration"] and float(segment["duration"]) < min_duration:
                    continue
                if any(keyword and keyword in uri_low for keyword in keywords):
                    continue
                kept.append(segment)
            if not kept:
                kept = segments
            removed = len(segments) - len(kept)
            out: List[str] = ["#EXTM3U"]
            if media_sequence:
                matched = re.search(r"(\d+)", media_sequence)
                sequence = (int(matched.group(1)) if matched else 0) + removed
                out.append("#EXT-X-MEDIA-SEQUENCE:%d" % sequence)
            for segment in kept:
                out.extend(segment["tags"])
                uri = str(segment["uri"])
                if base_url:
                    uri = urllib.parse.urljoin(base_url, uri)
                out.append(uri)
            return "\n".join(out)
        except Exception:
            return str(text or "")


class ZhenZiMi:
    """阵字秘 · 诛仙阵图 —— 偷天阵：本地 HTTP 代理（端口竞用 + 线程安全）。"""

    _port: Optional[int] = None
    _server: Any = None

    @staticmethod
    def start_proxy(config: Optional[Dict[str, Any]] = None) -> Optional[int]:
        if ZhenZiMi._server is not None and ZhenZiMi._port:
            return ZhenZiMi._port
        cfg = config if isinstance(config, dict) else DEFAULT_CONFIG
        proxy_cfg = cfg.get("proxy", {}) if isinstance(cfg.get("proxy"), dict) else {}
        ports = [int(proxy_cfg.get("port", 9979) or 9979)]
        ports.extend(int(p) for p in (proxy_cfg.get("fallback_ports") or []))
        try:
            from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        except Exception:
            return None

        class _ProxyHandler(BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args: Any) -> None:
                return

            def do_GET(self) -> None:
                try:
                    target = urllib.parse.unquote(self.path.lstrip("/"))
                    if not re.match(r"^https?://", target):
                        self.send_error(400, "bad url")
                        return
                    headers = {
                        "User-Agent": str(cfg.get("headers", {}).get("User-Agent", "Mozilla/5.0")),
                        "Referer": str(cfg.get("host", "")).rstrip("/") + "/",
                    }
                    request = urllib.request.Request(target, headers=headers)
                    if self.headers.get("Range"):
                        request.add_header("Range", str(self.headers.get("Range")))
                    with urllib.request.urlopen(request, timeout=20) as response:
                        body = response.read()
                        self.send_response(response.status)
                        self.send_header("Content-Type", response.headers.get("Content-Type", "application/octet-stream"))
                        self.send_header("Content-Length", str(len(body)))
                        self.send_header("Accept-Ranges", "bytes")
                        self.end_headers()
                        self.wfile.write(body)
                except Exception as exc:
                    try:
                        self.send_error(502, str(exc)[:90])
                    except Exception:
                        pass

        for port in ports:
            try:
                server = ThreadingHTTPServer(("127.0.0.1", port), _ProxyHandler)
                server.daemon_threads = True
                import threading
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                ZhenZiMi._server = server
                ZhenZiMi._port = port
                return port
            except Exception:
                continue
        return None

    @staticmethod
    def proxy_url(url: Any) -> str:
        # 修复 2（v3.1）：f-string 末尾引号/花括号闭合
        if not ZhenZiMi._port:
            return str(url or "")
        return "http://127.0.0.1:%d/%s" % (ZhenZiMi._port, urllib.parse.quote(str(url or ""), safe=""))


class LieZiMi:
    """列字秘 · 虚空镜 —— 虚空穿梭：Referer 伪装、防盗链穿透。"""

    @staticmethod
    def build_headers_with_referer(target_url: Any, source_url: str = "",
                                   extra: Optional[Dict[str, str]] = None) -> Dict[str, str]:
        headers = dict(DEFAULT_CONFIG.get("headers", {}))
        parsed = urllib.parse.urlparse(str(target_url or ""))
        if source_url:
            headers["Referer"] = str(source_url)
        elif parsed.scheme and parsed.netloc:
            headers["Referer"] = "%s://%s/" % (parsed.scheme, parsed.netloc)
        if isinstance(extra, dict):
            for key, value in extra.items():
                headers[str(key)] = str(value)
        return headers

    @staticmethod
    def break_referer_lock(url: Any, config: Optional[Dict[str, Any]] = None) -> Dict[str, str]:
        cfg = config if isinstance(config, dict) else DEFAULT_CONFIG
        host = str(cfg.get("host", "") or "").rstrip("/")
        return LieZiMi.build_headers_with_referer(url, host + "/" if host else "")


class QianZiMi:
    """前字秘 · 不死天刀 —— 13 层播放地址提取策略。"""

    @staticmethod
    def _normalize_candidate(value: Any) -> str:
        text = str(value or "").replace("\\/", "/").replace("&amp;", "&").strip()
        matched = re.search(r"https?://[^\s\"'<>\\]+", text)
        if matched:
            return matched.group(0)
        return text

    @staticmethod
    def extract_player_url(html: Any, config: Optional[Dict[str, Any]] = None) -> str:
        try:
            cfg = config if isinstance(config, dict) else DEFAULT_CONFIG
            layers = cfg.get("player_extract", {}).get("13_layers", []) if isinstance(cfg.get("player_extract"), dict) else []
            text = str(html or "")
            for layer in layers or []:
                if not isinstance(layer, dict):
                    continue
                pattern = str(layer.get("pattern", ""))
                if not pattern:
                    continue
                try:
                    for match in re.findall(pattern, text, re.S):
                        raw_value = match[-1] if isinstance(match, tuple) else match
                        candidate = QianZiMi._normalize_candidate(raw_value)
                        lowered = candidate.lower()
                        if candidate.startswith("http") and (
                            ".m3u8" in lowered or ".mp4" in lowered or ".mkv" in lowered or ".flv" in lowered or ".ts" in lowered
                        ):
                            return candidate
                except Exception:
                    continue
            return ""
        except Exception:
            return ""


class XingZiMi:
    """行字秘 · 行字诀 —— 随机延迟、访问节奏控制。"""

    @staticmethod
    def random_delay(config: Optional[Dict[str, Any]] = None) -> float:
        cfg = config if isinstance(config, dict) else DEFAULT_CONFIG
        delay_cfg = cfg.get("delay", {}) if isinstance(cfg.get("delay"), dict) else {}
        if not delay_cfg.get("enabled"):
            return 0.0
        try:
            low = float(delay_cfg.get("min_seconds", 0.5))
            high = float(delay_cfg.get("max_seconds", 2.0))
            seconds = random.uniform(min(low, high), max(low, high))
            time.sleep(seconds)
            return seconds
        except Exception:
            return 0.0

    @staticmethod
    def paced_request(func: Any, *args: Any, **kwargs: Any) -> Any:
        XingZiMi.random_delay()
        return ZheZiMi.safe_call(func, *args, **kwargs)


class NiZiMi:
    """逆字秘 —— 逆向工程：Protobuf 编解码 / SHA-256 签名重建。"""

    @staticmethod
    def _varint_encode(value: int) -> bytes:
        try:
            number = int(value) & 0xFFFFFFFFFFFFFFFF
        except Exception:
            number = 0
        out = bytearray()
        while True:
            byte = number & 0x7F
            number >>= 7
            if number:
                out.append(byte | 0x80)
            else:
                out.append(byte)
                break
        return bytes(out)

    @staticmethod
    def _varint_decode(data: bytes, offset: int) -> Tuple[int, int]:
        result = 0
        shift = 0
        while offset < len(data):
            byte = data[offset]
            offset += 1
            result |= (byte & 0x7F) << shift
            if not (byte & 0x80):
                break
            shift += 7
        return result, offset

    @staticmethod
    def protobuf_encode(data: Dict[str, Any], message_type: str = "Request") -> bytes:
        """通用 Protobuf 编码：str/bytes → wire type 2，int → wire type 0。"""
        try:
            if not isinstance(data, dict):
                return b""
            out = bytearray()
            for index, (_, value) in enumerate(data.items()):
                field_number = index + 1
                if isinstance(value, bool):
                    value = int(value)
                if isinstance(value, int):
                    out += NiZiMi._varint_encode((field_number << 3) | 0)
                    out += NiZiMi._varint_encode(int(value))
                elif isinstance(value, (bytes, bytearray)):
                    raw = bytes(value)
                    out += NiZiMi._varint_encode((field_number << 3) | 2)
                    out += NiZiMi._varint_encode(len(raw))
                    out += raw
                else:
                    raw = str(value).encode("utf-8")
                    out += NiZiMi._varint_encode((field_number << 3) | 2)
                    out += NiZiMi._varint_encode(len(raw))
                    out += raw
            return bytes(out)
        except Exception:
            return b""

    @staticmethod
    def protobuf_decode(data: Any, message_type: str = "Response") -> Dict[str, Any]:
        """通用 Protobuf 解码：0 varint / 2 length-delimited / 1 64bit / 5 32bit。"""
        try:
            raw = bytes(data) if isinstance(data, (bytes, bytearray)) else str(data).encode("latin-1")
            result: Dict[str, Any] = {}
            offset = 0
            while offset < len(raw):
                key, offset = NiZiMi._varint_decode(raw, offset)
                field_number = key >> 3
                wire_type = key & 0x7
                value: Any
                if wire_type == 0:
                    value, offset = NiZiMi._varint_decode(raw, offset)
                elif wire_type == 2:
                    length, offset = NiZiMi._varint_decode(raw, offset)
                    chunk = raw[offset:offset + length]
                    offset += length
                    try:
                        value = chunk.decode("utf-8")
                    except Exception:
                        value = chunk
                elif wire_type == 1:
                    value = raw[offset:offset + 8]
                    offset += 8
                elif wire_type == 5:
                    value = raw[offset:offset + 4]
                    offset += 4
                else:
                    break
                result[str(field_number)] = value
            return result
        except Exception:
            return {}

    @staticmethod
    def _sign_source(params: Any, secret_key: Any) -> str:
        items: List[Tuple[str, Any]] = []
        if isinstance(params, dict):
            items = sorted(((str(k), params[k]) for k in params), key=lambda pair: pair[0])
        segments = ["%s=%s" % (key, value) for key, value in items if value is not None]
        raw = "&".join(segments)
        if secret_key not in (None, ""):
            raw = raw + "&key=" + str(secret_key) if raw else "key=" + str(secret_key)
        return raw

    @staticmethod
    def generate_signature(params: Any, secret_key: Any, method: str = "sha256") -> str:
        try:
            text = NiZiMi._sign_source(params, secret_key)
            algo = str(method or "sha256").lower()
            if algo == "md5":
                return hashlib.md5(text.encode("utf-8")).hexdigest()
            if algo == "sha1":
                return hashlib.sha1(text.encode("utf-8")).hexdigest()
            return hashlib.sha256(text.encode("utf-8")).hexdigest()
        except Exception:
            return ""

    @staticmethod
    def generate_md5_sign(params: Any, secret_key: Any) -> str:
        return NiZiMi.generate_signature(params, secret_key, "md5").upper()

    @staticmethod
    def build_decode_request(url: str, flag: str, finger: str, app_id: str, sk: str,
                             now: Optional[int] = None, nonce_hex: Optional[str] = None) -> Dict[str, Any]:
        """WASM 风格请求构建：参数 + 签名 + protobuf body。"""
        try:
            stamp = int(now if now is not None else time.time())
            nonce = nonce_hex or hashlib.md5(("%s%s%s" % (flag, app_id, stamp)).encode("utf-8")).hexdigest()[:16]
            params: Dict[str, Any] = {
                "app_id": app_id,
                "flag": flag,
                "finger": finger,
                "t": stamp,
                "nonce": nonce,
            }
            params["sign"] = NiZiMi.generate_signature(params, sk, "sha256")
            return {
                "url": url,
                "method": "POST",
                "params": params,
                "headers": {"User-Agent": str(DEFAULT_CONFIG.get("headers", {}).get("User-Agent", "Mozilla/5.0"))},
                "body": NiZiMi.protobuf_encode(params),
            }
        except Exception:
            return {"url": url, "method": "GET", "params": {}, "headers": {}, "body": b""}


# 异常分级用到的异常元组（requests 缺席时为空元组，永不匹配）
if requests is not None:
    _REQ_TIMEOUT: tuple = (requests.exceptions.Timeout,)
    _REQ_HTTP: tuple = (requests.exceptions.HTTPError,)
    _REQ_CONN: tuple = (requests.exceptions.ConnectionError,)
    _REQ_BASE: tuple = (requests.exceptions.RequestException,)
else:
    _REQ_TIMEOUT = ()
    _REQ_HTTP = ()
    _REQ_CONN = ()
    _REQ_BASE = ()


# ====================================================================
# 四、八境 · 功法体系
# ====================================================================

class JieJingBase(BaseSpider):
    """戒境基类 —— 所有境界的公共能力（请求、配置、日志、六接口默认实现）。"""

    realm_name: str = "彼岸"
    defense_level: int = 0

    def __init__(self, siteUrl: Optional[str] = None, extend: str = "") -> None:
        self.config = RealmConfig()
        host = siteUrl or self.config.get("host", default="https://webdav.fucku.top")
        self.siteUrl = self._normalize_host(host)
        self.realm_name = str(getattr(type(self), "realm_name", "遮天") or "遮天")
        debug_level = "debug" if self.config.get("debug", default=False) else "warning"
        self.log = Logger(self.config.get("name", default="遮天爬虫"), debug_level)
        self.stats = Stats()
        self.session: Any = None
        self.sub_spider: Any = None
        self._routing_depth: int = 0
        self.extend = extend
        try:
            self.init(extend)
        except Exception as exc:
            self.log.error(self.realm_name, "init 初始化异常: %s" % exc)

    # ---------- 铁律 9 / 10：JieJingBase 必须补 getName 与 isVideoFormat ----------
    def init(self, extend: str = "") -> None:
        self.extend = extend

    def getName(self) -> str:
        return str(self.config.get("name", default="遮天爬虫"))

    def isVideoFormat(self, url: Any) -> bool:
        video_exts = ['.m3u8', '.mp4', '.flv', '.mkv', '.avi', '.ts', '.mpg']
        return any(ext in str(url or "").lower() for ext in video_exts)

    def manualVideoCheck(self) -> bool:
        return False

    # ---------- 基础工具 ----------
    @staticmethod
    def _normalize_host(value: Any) -> str:
        text = str(value or "").strip()
        if not text:
            return ""
        if not re.match(r"^https?://", text):
            text = "https://" + text
        return text.rstrip("/")

    @staticmethod
    def _to_int(value: Any, default: int = 1) -> int:
        try:
            if isinstance(value, bool):
                return default
            return int(str(value).strip())
        except Exception:
            return default

    def _abs(self, path: Any) -> str:
        text = str(path or "")
        if re.match(r"^https?://", text):
            return text
        return urllib.parse.urljoin(self.siteUrl + "/", text)

    def _api_url(self, path: Any) -> str:
        """把 endpoints 中的相对路径拼到 {siteUrl}{api_base} 下。"""
        text = str(path or "")
        if re.match(r"^https?://", text):
            return text
        if text.startswith("/"):
            return self.siteUrl + text
        base = str(self.config.get("api_base", default="/api/v1/") or "/api/v1/")
        base = "/" + base.strip("/") + "/"
        return self.siteUrl + base + text.lstrip("/")

    def _random_ua(self) -> str:
        pool = self.config.get("ua_pool", default=[])
        if isinstance(pool, list) and pool:
            return str(random.choice(pool))
        headers = self.config.get("headers", default={})
        if isinstance(headers, dict):
            return str(headers.get("User-Agent", "Mozilla/5.0"))
        return "Mozilla/5.0"

    def _headers(self, extra: Optional[Dict[str, str]] = None) -> Dict[str, str]:
        headers = dict(self.config.get("headers", default={}) or {})
        if "User-Agent" not in headers:
            headers["User-Agent"] = self._random_ua()
        if isinstance(extra, dict):
            for key, value in extra.items():
                headers[str(key)] = str(value)
        return headers

    def _get_session(self) -> Any:
        if self.session is None and requests is not None:
            try:
                self.session = requests.Session()
            except Exception as exc:
                self.log.warning(self.realm_name, "创建 session 失败: %s" % exc)
                self.session = None
        return self.session

    # ---------- 统一请求（铁律 7：异常分级 + 指数退避重试） ----------
    def _request(self, url: str, params: Optional[Dict[str, Any]] = None,
                 headers: Optional[Dict[str, str]] = None, timeout: Optional[int] = None,
                 method: str = "GET", data: Any = None) -> Optional[str]:
        retry_cfg = self.config.get("retry", default={}) or {}
        timeout_value = int(timeout or retry_cfg.get("timeout", 15) or 15)
        max_retries = max(1, int(retry_cfg.get("max_retries", 3) or 1))
        backoff = float(retry_cfg.get("backoff_factor", 0.8) or 0.8)
        for attempt in range(max_retries):
            try:
                session = self._get_session()
                if session is None:
                    target = url
                    if params:
                        target = target + ("&" if "?" in target else "?") + urllib.parse.urlencode(params)
                    request = urllib.request.Request(target, headers=self._headers(headers))
                    with urllib.request.urlopen(request, timeout=timeout_value) as response:
                        charset = response.headers.get_content_charset() or "utf-8"
                        return response.read().decode(charset, "ignore")
                if method == "POST":
                    response = session.post(url, data=data, headers=self._headers(headers), timeout=timeout_value)
                else:
                    response = session.get(url, params=params, headers=self._headers(headers), timeout=timeout_value)
                self.stats.inc("requests")
                if response.status_code >= 400:
                    self.log.warning(self.realm_name, "HTTP %s: %s" % (response.status_code, url))
                    self.stats.inc("http_errors")
                else:
                    response.encoding = response.encoding or "utf-8"
                    return response.text
            except _REQ_TIMEOUT as exc:
                self.stats.inc("timeouts")
                self.log.warning(self.realm_name, "请求超时: %s (%s)" % (url, exc))
            except _REQ_HTTP as exc:
                self.stats.inc("http_errors")
                self.log.error(self.realm_name, "HTTP 错误: %s" % exc)
            except _REQ_CONN as exc:
                self.stats.inc("conn_errors")
                self.log.warning(self.realm_name, "连接异常: %s" % exc)
            except (TimeoutError, OSError) as exc:
                self.stats.inc("net_errors")
                self.log.warning(self.realm_name, "网络异常: %s" % exc)
            except Exception as exc:
                self.stats.inc("errors")
                self.log.error(self.realm_name, "未预期错误: %s: %s" % (type(exc).__name__, exc))
            if attempt < max_retries - 1:
                try:
                    time.sleep(backoff * (2 ** attempt))
                except Exception:
                    pass
        return None

    def _get(self, url: str, params: Optional[Dict[str, Any]] = None,
             headers: Optional[Dict[str, str]] = None, timeout: Optional[int] = None) -> Optional[str]:
        return self._request(url, params=params, headers=headers, timeout=timeout, method="GET")

    def _get_json(self, url: str, params: Optional[Dict[str, Any]] = None,
                  headers: Optional[Dict[str, str]] = None, timeout: Optional[int] = None) -> Any:
        text = self._get(url, params=params, headers=headers, timeout=timeout)
        if not text:
            return None
        try:
            return json.loads(text)
        except json.JSONDecodeError as exc:
            self.log.error(self.realm_name, "JSON 解析失败: %s" % exc)
            return None
        except Exception as exc:
            self.log.error(self.realm_name, "JSON 未知错误: %s" % exc)
            return None

    def _post_json(self, url: str, payload: Any = None, headers: Optional[Dict[str, str]] = None,
                   timeout: Optional[int] = None) -> Any:
        text = self._request(url, headers=headers, timeout=timeout, method="POST",
                             data=json.dumps(payload if payload is not None else {}))
        if not text:
            return None
        try:
            return json.loads(text)
        except json.JSONDecodeError as exc:
            self.log.error(self.realm_name, "POST JSON 解析失败: %s" % exc)
            return None
        except Exception as exc:
            self.log.error(self.realm_name, "POST JSON 未知错误: %s" % exc)
            return None

    def _resolve_search_args(self, key: Any, quick: Any, pg: Any, filter_flag: bool = False) -> Tuple[str, bool, int, bool]:
        """兼容两套调用约定：
           遮天法 / TVBox：searchContent(key, quick, pg)   quick ∈ {0,1}
           dr_py 接口源：  searchContent(key, pg, filter)  第二个位置参数是页码
        返回 (keyword, is_quick, page, filter_flag)。
        """
        page = 1
        is_quick = True
        if isinstance(pg, bool):
            filter_flag = pg
            page = self._to_int(quick, 1)
        elif isinstance(quick, bool):
            filter_flag = quick
            page = self._to_int(pg, 1)
        else:
            quick_text = str(quick).strip().lower() if quick is not None else "1"
            if quick_text in ("0", "1", "true", "false", "yes", "no"):
                is_quick = quick_text in ("1", "true", "yes")
                page = self._to_int(pg, 1)
            else:
                page = self._to_int(quick, 1)
        return str(key or "").strip(), is_quick, max(1, page), bool(filter_flag)

    # ---------- TVBox 六接口默认实现 ----------
    def homeContent(self, filter: bool = False) -> Dict[str, Any]:
        return {"class": [], "list": [], "page": 1, "pagecount": 1, "limit": 0, "total": 0}

    def homeVideoContent(self) -> Dict[str, Any]:
        """TVBox 可选接口：首页推荐视频列表。"""
        return {"list": []}

    def categoryContent(self, tid: Any, pg: Any, filter: bool = False, extend: Any = None) -> Dict[str, Any]:
        return {"list": [], "page": max(1, self._to_int(pg, 1)), "pagecount": 0, "limit": 0, "total": 0}

    def detailContent(self, ids: Any) -> Dict[str, Any]:
        return {"list": []}

    def searchContent(self, key: Any, quick: Any = "1", pg: Any = "1", filter: bool = False) -> Dict[str, Any]:
        return {"list": [], "page": 1, "pagecount": 0, "limit": 0, "total": 0}

    def playerContent(self, flag: Any, id: Any, vipFlags: Any = None) -> Dict[str, Any]:
        return {"parse": 1, "url": str(id or ""), "header": {}}

    def localProxy(self, param: Any) -> List[Any]:
        return [200, "text/plain", "ok"]


class LunHai_BiAn(JieJingBase):
    """轮海·彼岸 —— 五接口齐全，轻量直取（标准 JSON API 站点，配置驱动）。"""

    realm_name = "轮海·彼岸"
    defense_level = 0

    # ---------- 列表解析 ----------
    def _classes(self) -> List[Dict[str, str]]:
        classes: List[Dict[str, str]] = []
        for item in (self.config.get("catalog", default=[]) or []):
            if isinstance(item, dict) and item.get("type_id") is not None:
                classes.append({"type_id": str(item.get("type_id")), "type_name": str(item.get("type_name", ""))})
        if not classes:
            for name, url in zip(self.config.get("class_name", default=[]) or [], self.config.get("class_url", default=[]) or []):
                classes.append({"type_id": str(url), "type_name": str(name)})
        return classes

    def _pick_list(self, payload: Any) -> List[Any]:
        if not isinstance(payload, dict):
            return []
        response_cfg = self.config.get("response", default={}) or {}
        list_field = str(response_cfg.get("list_field", "list") or "list")
        data_field = str(response_cfg.get("data_field", "") or "")
        node: Any = payload
        if data_field:
            node = ZheZiMi.safe_get(payload, data_field, {})
        if isinstance(node, list):
            return node
        if isinstance(node, dict):
            value = node.get(list_field)
            if isinstance(value, list):
                return value
            inner = node.get("data")
            if isinstance(inner, dict) and isinstance(inner.get(list_field), list):
                return inner[list_field]
            if isinstance(inner, list):
                return inner
        return []

    def _map_item(self, raw: Any) -> Dict[str, str]:
        fields = self.config.get("fields", default={}) or {}
        if not isinstance(raw, dict):
            raw = {}

        def pick(key: str) -> Any:
            field = fields.get(key) or key
            value = ZheZiMi.safe_get(raw, field, "")
            return "" if value is None else value

        return {
            "vod_id": str(pick("vod_id")),
            "vod_name": str(pick("vod_name")),
            "vod_pic": str(pick("vod_pic")),
            "vod_remarks": str(pick("vod_remarks")),
            "vod_year": str(pick("vod_year")),
            "vod_area": str(pick("vod_area")),
            "vod_actor": str(pick("vod_actor")),
            "vod_director": str(pick("vod_director")),
            "vod_type": str(pick("vod_type")),
            "vod_score": str(pick("vod_score")),
        }

    def _page_params(self, page: Any) -> Dict[str, Any]:
        pagination = self.config.get("pagination", default={}) or {}
        params: Dict[str, Any] = {str(pagination.get("page_param", "page")): max(1, self._to_int(page, 1))}
        limit_param = pagination.get("limit_param")
        if limit_param:
            params[str(limit_param)] = int(pagination.get("page_size", 20) or 20)
        return params

    def _fill_paging(self, result: Dict[str, Any], payload: Any, page: Any, fallback_count: int = 0) -> Dict[str, Any]:
        response_cfg = self.config.get("response", default={}) or {}
        pagination = self.config.get("pagination", default={}) or {}
        total: Any = None
        limit: Any = None
        if isinstance(payload, dict):
            total = ZheZiMi.safe_get(payload, str(response_cfg.get("total_field", "total") or "total"), None)
            limit = ZheZiMi.safe_get(payload, str(response_cfg.get("limit_field", "limit") or "limit"), None)
        try:
            total_value = int(total) if total is not None else int(fallback_count or 0)
        except Exception:
            total_value = int(fallback_count or 0)
        try:
            limit_value = int(limit) if limit not in (None, "") and int(limit) > 0 else int(pagination.get("page_size", 20) or 20)
        except Exception:
            limit_value = 20
        page_value = max(1, self._to_int(page, 1))
        result["page"] = page_value
        result["limit"] = limit_value
        result["total"] = total_value
        result["pagecount"] = max(1, (total_value + limit_value - 1) // limit_value) if total_value else 1
        return result

    # ---------- 五接口 ----------
    def homeContent(self, filter: bool = False) -> Dict[str, Any]:
        result: Dict[str, Any] = {"class": self._classes(), "list": [], "page": 1, "pagecount": 1, "limit": 20, "total": 0}
        try:
            endpoints = self.config.get("endpoints", default={}) or {}
            payload = self._get_json(self._api_url(str(endpoints.get("home", "resources"))))
            if isinstance(payload, dict):
                items = self._pick_list(payload)
                result["list"] = [self._map_item(item) for item in items if isinstance(item, dict)]
                self._fill_paging(result, payload, 1, len(items))
            if filter:
                fallback = self.config.get("fallback_classes", default=[]) or []
                if fallback:
                    self.log.debug(self.realm_name, "备用分类: %s" % fallback)
        except Exception as exc:
            self.log.error(self.realm_name, "首页异常: %s" % exc)
        return result

    def categoryContent(self, tid: Any, pg: Any, filter: bool = False, extend: Any = None) -> Dict[str, Any]:
        result: Dict[str, Any] = {"list": [], "page": 1, "pagecount": 1, "limit": 20, "total": 0}
        try:
            page = max(1, self._to_int(pg, 1))
            endpoints = self.config.get("endpoints", default={}) or {}
            params = self._page_params(page)
            params["type"] = str(tid or "")
            if isinstance(extend, dict):
                params.update(extend)
            if filter:
                self.log.debug(self.realm_name, "分类筛选: %s" % tid)
            payload = self._get_json(self._api_url(str(endpoints.get("category", "resources"))), params=params)
            items = self._pick_list(payload)
            result["list"] = [self._map_item(item) for item in items if isinstance(item, dict)]
            self._fill_paging(result, payload, page, len(items))
        except Exception as exc:
            self.log.error(self.realm_name, "分类异常: %s" % exc)
        return result

    def detailContent(self, ids: Any) -> Dict[str, Any]:
        results: List[Dict[str, Any]] = []
        try:
            id_list = list(ids) if isinstance(ids, (list, tuple)) else [ids]
            endpoints = self.config.get("endpoints", default={}) or {}
            template = str(endpoints.get("detail", "detail/{id}"))
            for raw_id in id_list:
                vod_id = str(raw_id or "")
                if not vod_id:
                    continue
                url = self._api_url(template.replace("{id}", urllib.parse.quote(vod_id)))
                payload = self._get_json(url)
                info: Any = payload
                if isinstance(payload, dict):
                    data_field = str((self.config.get("response", default={}) or {}).get("data_field", "") or "")
                    if data_field:
                        info = ZheZiMi.safe_get(payload, data_field, payload)
                    elif isinstance(payload.get("data"), (dict, list)):
                        info = payload.get("data")
                if isinstance(info, list):
                    info = info[0] if info else {}
                if not isinstance(info, dict):
                    continue
                vod = self._map_item(info)
                vod["vod_id"] = str(vod.get("vod_id") or vod_id)
                content_field = str((self.config.get("fields", default={}) or {}).get("vod_content", "vod_content") or "vod_content")
                vod["vod_content"] = str(ZheZiMi.safe_get(info, content_field, "") or "")
                line_names: List[str] = []
                line_urls: List[str] = []
                for line in (info.get("play_list") or []):
                    if not isinstance(line, dict):
                        continue
                    episode_parts: List[str] = []
                    for episode in (line.get("episodes") or []):
                        if isinstance(episode, dict):
                            episode_parts.append("%s$%s" % (episode.get("name", "正片"), episode.get("url", "")))
                    if episode_parts:
                        line_names.append(str(line.get("name", "线路%d" % (len(line_names) + 1))))
                        line_urls.append("#".join(episode_parts))
                vod["vod_play_from"] = "$$$".join(line_names)
                vod["vod_play_url"] = "$$$".join(line_urls)
                results.append(vod)
        except Exception as exc:
            self.log.error(self.realm_name, "详情异常: %s" % exc)
        return {"list": results}

    def searchContent(self, key: Any, quick: Any = "1", pg: Any = "1", filter: bool = False) -> Dict[str, Any]:
        result: Dict[str, Any] = {"list": [], "page": 1, "pagecount": 1, "limit": 20, "total": 0}
        try:
            keyword, is_quick, page, _filter_flag = self._resolve_search_args(key, quick, pg, filter)
            if not keyword:
                return result
            endpoints = self.config.get("endpoints", default={}) or {}
            params = self._page_params(page)
            params["wd"] = keyword
            if not is_quick:
                params["quick"] = "0"
            payload = self._get_json(self._api_url(str(endpoints.get("search", "search"))), params=params)
            items = self._pick_list(payload)
            result["list"] = [self._map_item(item) for item in items if isinstance(item, dict)]
            self._fill_paging(result, payload, page, len(items))
        except Exception as exc:
            self.log.error(self.realm_name, "搜索异常: %s" % exc)
        return result

    def playerContent(self, flag: Any, id: Any, vipFlags: Any = None) -> Dict[str, Any]:
        try:
            play_id = str(id or "")
            header = {"User-Agent": self._random_ua(), "Referer": self.siteUrl + "/"}
            if self.isVideoFormat(play_id):
                return {"parse": 0, "url": play_id, "header": header}
            endpoints = self.config.get("endpoints", default={}) or {}
            endpoint = str(endpoints.get("play_parse", "") or "")
            if endpoint:
                url = self._api_url(endpoint.replace("{id}", urllib.parse.quote(play_id)))
                if flag not in (None, ""):
                    url += ("&" if "?" in url else "?") + "flag=" + urllib.parse.quote(str(flag))
                payload = self._get_json(url)
                if isinstance(payload, dict) and payload.get("url"):
                    return {"parse": 0, "url": str(payload.get("url")), "header": header}
            return {"parse": 1, "url": play_id, "header": header}
        except Exception as exc:
            self.log.error(self.realm_name, "播放异常: %s" % exc)
            return {"parse": 1, "url": str(id or ""), "header": {}}


class DaoGong_ShenZang(LunHai_BiAn):
    """道宫·五脏神藏 —— 轮海 + 本地代理 + m3u8 过滤 + Referer 伪装。"""

    realm_name = "道宫·五脏神藏"
    defense_level = 1

    def _proxy_enabled(self) -> bool:
        proxy_cfg = self.config.get("proxy", default={}) or {}
        return bool(proxy_cfg.get("enabled", False))

    def _proxify(self, url: str) -> str:
        if not self._proxy_enabled():
            return url
        port = ZhenZiMi.start_proxy(self.config.raw())
        if not port:
            return url
        return ZhenZiMi.proxy_url(url)

    def playerContent(self, flag: Any, id: Any, vipFlags: Any = None) -> Dict[str, Any]:
        result = super(DaoGong_ShenZang, self).playerContent(flag, id, vipFlags)
        try:
            url = str(result.get("url", "") or "")
            if url and self.isVideoFormat(url):
                proxied = self._proxify(url)
                if proxied != url:
                    result["url"] = proxied
                header = result.get("header") if isinstance(result.get("header"), dict) else None
                result["header"] = LieZiMi.build_headers_with_referer(url, self.siteUrl + "/", header)
        except Exception as exc:
            self.log.warning(self.realm_name, "播放包装异常: %s" % exc)
        return result

    def localProxy(self, param: Any) -> List[Any]:
        try:
            if isinstance(param, dict):
                target = str(param.get("url") or param.get("u") or "")
                if target:
                    port = self._proxify(target)
                    return [200, "text/plain", port]
            return [200, "text/plain", "ok"]
        except Exception as exc:
            self.log.warning(self.realm_name, "localProxy 异常: %s" % exc)
            return [500, "text/plain", str(exc)]


class SiJi_TongTian(DaoGong_ShenZang):
    """四极·四肢通天 —— 道宫 + AES / XOR / Base64 解密。"""

    realm_name = "四极·四肢通天"
    defense_level = 2

    def decode_content(self, data: Any) -> Any:
        try:
            enc = self.config.get("encryption", default={}) or {}
            if not enc.get("enabled"):
                return data
            text = str(data or "")
            enc_type = str(enc.get("type", "aes-128-cbc") or "").lower()
            key = enc.get("key", "")
            iv = enc.get("iv", "")
            if "aes" in enc_type:
                plain = BingZiMi.aes_cbc_decrypt(text, key, iv if iv else None)
                return plain if plain is not None else text
            if "xor" in enc_type:
                return BingZiMi.xor_decrypt(text, int(key or 18)).decode("utf-8", "ignore")
            if "base64" in enc_type:
                plain = BingZiMi.base64_decode(text)
                return plain if plain is not None else text
            return BingZiMi.multi_layer_decrypt(text)
        except Exception as exc:
            self.log.warning(self.realm_name, "解密异常: %s" % exc)
            return data

    def _get_json(self, url: str, params: Optional[Dict[str, Any]] = None,
                  headers: Optional[Dict[str, str]] = None, timeout: Optional[int] = None) -> Any:
        text = self._get(url, params=params, headers=headers, timeout=timeout)
        if not text:
            return None
        enc = self.config.get("encryption", default={}) or {}
        if enc.get("enabled"):
            text = str(self.decode_content(text))
        try:
            return json.loads(text)
        except json.JSONDecodeError as exc:
            self.log.error(self.realm_name, "JSON 解析失败: %s" % exc)
            return None
        except Exception as exc:
            self.log.error(self.realm_name, "JSON 未知错误: %s" % exc)
            return None


class HuaLong_JiuBian(SiJi_TongTian):
    """化龙·九变登仙 —— 四极 + 九种内容类型自动分发。"""

    realm_name = "化龙·九变登仙"
    defense_level = 3

    CONTENT_RULES: List[Tuple[str, List[str]]] = [
        ("video", [".m3u8", ".mp4", ".mkv", ".flv", ".ts", ".avi", ".mov", ".webm", ".m2ts"]),
        ("music", [".mp3", ".flac", ".wav", ".m4a", ".aac", ".ogg"]),
        ("image", [".jpg", ".jpeg", ".png", ".webp", ".gif", ".bmp"]),
        ("novel", [".txt", ".epub", ".mobi", ".pdf", ".azw3"]),
        ("comic", ["漫画", "comic", "manga"]),
        ("live", ["直播", "live", ".m3u"]),
        ("doc", [".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx"]),
    ]

    def classify_content(self, url_or_name: Any) -> str:
        text = str(url_or_name or "").lower()
        for kind, keywords in self.CONTENT_RULES:
            for keyword in keywords:
                if keyword in text:
                    return kind
        return "other"

    def dispatch_content(self, items: Any) -> Dict[str, List[Any]]:
        grouped: Dict[str, List[Any]] = {}
        for item in items or []:
            if not isinstance(item, dict):
                continue
            kind = self.classify_content("%s %s" % (item.get("vod_name", ""), item.get("url", "")))
            grouped.setdefault(kind, []).append(item)
        return grouped


class XianTai_DiJiuTian(HuaLong_JiuBian):
    """仙台·大帝 —— 化龙 + 内部自动路由（带防递归降级）。"""

    realm_name = "仙台·大帝"
    defense_level = 4

    def __init__(self, siteUrl: Optional[str] = None, extend: str = "") -> None:
        super(XianTai_DiJiuTian, self).__init__(siteUrl, extend)
        self.router: Any = None
        self.sub_realm: Optional[str] = None

    def _ensure_sub_spider(self) -> Any:
        # 修复 3（v3.1）：防递归 —— 分析结果若仍为仙台，强制降级到化龙
        if self.sub_spider is None:
            if self.router is None:
                self.router = RealmAutoRouter()
            analysis = self.router.analyze(self.siteUrl)
            realm = str(analysis.get("realm", "化龙"))
            if realm in ("仙台", "仙台·大帝"):
                realm = "化龙"
            self.sub_realm = realm
            self.sub_spider = self.router._instantiate(realm, self.siteUrl)
        return self.sub_spider

    def homeContent(self, filter: bool = False) -> Dict[str, Any]:
        sub = self._ensure_sub_spider()
        return sub.homeContent(filter) if sub is not None else {"class": []}

    def categoryContent(self, tid: Any, pg: Any, filter: bool = False, extend: Any = None) -> Dict[str, Any]:
        sub = self._ensure_sub_spider()
        if sub is None:
            return {"list": [], "page": self._to_int(pg, 1), "pagecount": 0, "limit": 0, "total": 0}
        return sub.categoryContent(tid, pg, filter, extend)

    def detailContent(self, ids: Any) -> Dict[str, Any]:
        sub = self._ensure_sub_spider()
        return sub.detailContent(ids) if sub is not None else {"list": []}

    def searchContent(self, key: Any, quick: Any = "1", pg: Any = "1", filter: bool = False) -> Dict[str, Any]:
        sub = self._ensure_sub_spider()
        if sub is None:
            return {"list": [], "page": 1, "pagecount": 0, "limit": 0, "total": 0}
        return sub.searchContent(key, quick, pg)

    def playerContent(self, flag: Any, id: Any, vipFlags: Any = None) -> Dict[str, Any]:
        sub = self._ensure_sub_spider()
        if sub is None:
            return {"parse": 1, "url": str(id or ""), "header": {}}
        return sub.playerContent(flag, id, vipFlags)

    def localProxy(self, param: Any) -> List[Any]:
        sub = self._ensure_sub_spider()
        return sub.localProxy(param) if sub is not None else [200, "text/plain", "ok"]


class DongTian_HengYu(JieJingBase):
    """洞天境·横宇 —— HTMX / CloudFlare / 现代 SPA 站点（独立继承 JieJingBase）。"""

    realm_name = "洞天·横宇"
    defense_level = 4
    USE_CFFI: bool = False  # 需要 pip install curl_cffi

    def _tian_cfg(self) -> Dict[str, Any]:
        cfg = self.config.get("洞天", default={})
        return cfg if isinstance(cfg, dict) else {}

    def _fetch(self, url: str, headers: Optional[Dict[str, str]] = None,
               timeout: int = 15, htmx: bool = False) -> str:
        request_headers = self._headers(headers)
        if htmx:
            htmx_headers = (self._tian_cfg().get("htmx", {}) or {}).get("headers", {})
            if isinstance(htmx_headers, dict) and htmx_headers:
                request_headers.update(htmx_headers)
            else:
                request_headers.update({"HX-Request": "true", "HX-Target": "main"})
        if self.USE_CFFI:
            try:
                import curl_cffi.requests as cffi_requests  # type: ignore
            except ImportError as exc:
                raise RuntimeError("USE_CFFI=True 但未安装 curl_cffi，请执行 pip install curl_cffi") from exc
            # 修复 4 / 铁律 4：curl_cffi.requests 是模块，直接 .get() 调用
            response = cffi_requests.get(url, headers=request_headers, timeout=timeout, impersonate="chrome131")
            return str(getattr(response, "text", "") or "")
        session = self._get_session()
        if session is None:
            return self._get(url, headers=headers, timeout=timeout) or ""
        try:
            response = session.get(url, headers=request_headers, timeout=timeout)
            if response.status_code != 200:
                self.log.warning(self.realm_name, "洞天请求 HTTP %s: %s" % (response.status_code, url))
            return response.text or ""
        except Exception as exc:
            self.log.warning(self.realm_name, "洞天请求异常: %s (%s)" % (exc, url))
            return ""

    def homeContent(self, filter: bool = False) -> Dict[str, Any]:
        classes = [
            {"type_id": "movie", "type_name": "电影"},
            {"type_id": "tv", "type_name": "电视剧"},
            {"type_id": "show", "type_name": "综艺"},
            {"type_id": "cartoon", "type_name": "动漫"},
        ]
        return {"class": classes, "list": [], "page": 1, "pagecount": 1, "limit": 20, "total": 0}

    def categoryContent(self, tid: Any, pg: Any, filter: bool = False, extend: Any = None) -> Dict[str, Any]:
        result: Dict[str, Any] = {"list": [], "page": 1, "pagecount": 1, "limit": 20, "total": 0}
        try:
            page = max(1, self._to_int(pg, 1))
            tian = self._tian_cfg()
            endpoints = tian.get("endpoints", {}) if isinstance(tian.get("endpoints"), dict) else {}
            template = str(endpoints.get("discover", "/discover/{type}"))
            url = urllib.parse.urljoin(self.siteUrl + "/", template.replace("{type}", urllib.parse.quote(str(tid or ""))))
            if page > 1:
                url += ("&" if "?" in url else "?") + "page=%d" % page
            use_htmx = bool((tian.get("htmx", {}) or {}).get("content_api_use_htmx", True))
            html = self._fetch(url, htmx=use_htmx)
            if not html:
                html = self._fetch(url + ("&" if "?" in url else "?") + "type=" + urllib.parse.quote(str(tid or "")), htmx=False)
            items = DouZiMi.parse_video_list(html, self.config.raw())
            result["list"] = items
            result["page"] = page
            result["pagecount"] = page + 1 if items else page
            result["total"] = len(items)
            result["limit"] = len(items) or 20
            if filter and isinstance(extend, dict) and extend:
                self.log.debug(self.realm_name, "洞天扩展参数: %s" % extend)
        except Exception as exc:
            self.log.error(self.realm_name, "洞天分类异常: %s" % exc)
        return result

    def searchContent(self, key: Any, quick: Any = "1", pg: Any = "1", filter: bool = False) -> Dict[str, Any]:
        result: Dict[str, Any] = {"list": [], "page": 1, "pagecount": 1, "limit": 20, "total": 0}
        try:
            keyword, _is_quick, page, _filter_flag = self._resolve_search_args(key, quick, pg, filter)
            if not keyword:
                return result
            tian = self._tian_cfg()
            endpoints = tian.get("endpoints", {}) if isinstance(tian.get("endpoints"), dict) else {}
            template = str(endpoints.get("search", "/api/htmx/search?kw={kw}"))
            url = urllib.parse.urljoin(self.siteUrl + "/", template.replace("{kw}", urllib.parse.quote(keyword)))
            html = self._fetch(url, htmx=True)
            items: List[Dict[str, Any]] = []
            try:
                data = json.loads(html)
                raw_items = data.get("list") or data.get("items") or data.get("data") or []
                for raw in raw_items:
                    if isinstance(raw, dict):
                        items.append({
                            "vod_id": str(raw.get("vod_id", raw.get("id", raw.get("url", "")))),
                            "vod_name": str(raw.get("vod_name", raw.get("name", raw.get("title", "")))),
                            "vod_pic": str(raw.get("vod_pic", raw.get("pic", ""))),
                            "vod_remarks": str(raw.get("vod_remarks", raw.get("remarks", ""))),
                        })
            except (json.JSONDecodeError, ValueError):
                items = DouZiMi.parse_video_list(html, self.config.raw())
            result["list"] = items
            result["page"] = page
            result["total"] = len(items)
            result["limit"] = len(items) or 20
            result["pagecount"] = page + 1 if items else page
        except Exception as exc:
            self.log.error(self.realm_name, "洞天搜索异常: %s" % exc)
        return result

    def detailContent(self, ids: Any) -> Dict[str, Any]:
        results: List[Dict[str, Any]] = []
        try:
            tian = self._tian_cfg()
            regex_cfg = tian.get("regex", {}) if isinstance(tian.get("regex"), dict) else {}
            endpoints = tian.get("endpoints", {}) if isinstance(tian.get("endpoints"), dict) else {}
            ep_pattern = str(regex_cfg.get("episode_list", r"episodeList\s*=\s*(\[.*?\]);"))
            play_template = str(endpoints.get("play", "/play/{src}/{vod}"))
            id_list = list(ids) if isinstance(ids, (list, tuple)) else [ids]
            for raw_id in id_list:
                text = str(raw_id or "")
                if not text:
                    continue
                if "/" in text:
                    src, vod = text.split("/", 1)
                else:
                    src, vod = "default", text
                url = urllib.parse.urljoin(
                    self.siteUrl + "/",
                    play_template.replace("{src}", urllib.parse.quote(src)).replace("{vod}", urllib.parse.quote(vod)),
                )
                # 铁律：播放页必须普通 GET（带 HX 头会 404）
                html = self._fetch(url, htmx=False)
                episodes: List[Any] = []
                try:
                    found = re.findall(ep_pattern, html, re.S)
                    if found:
                        raw_json = found[-1] if isinstance(found[-1], str) else found[-1][0]
                        episodes = json.loads(raw_json)
                except (json.JSONDecodeError, IndexError, ValueError):
                    episodes = []
                episode_parts: List[str] = []
                for index, episode in enumerate(episodes or []):
                    if isinstance(episode, dict):
                        ep_name = episode.get("title") or episode.get("name") or ("第%d集" % (index + 1))
                        ep_url = episode.get("url") or episode.get("link") or ""
                        if ep_url:
                            episode_parts.append("%s$%s" % (ep_name, ep_url))
                title_match = re.search(r"<title>(.*?)</title>", html, re.S)
                vod_name = DouZiMi.clean_text(title_match.group(1)) if title_match else text
                results.append({
                    "vod_id": text,
                    "vod_name": vod_name,
                    "vod_pic": "",
                    "vod_play_from": "洞天线路",
                    "vod_play_url": "#".join(episode_parts),
                })
        except Exception as exc:
            self.log.error(self.realm_name, "洞天详情异常: %s" % exc)
        return {"list": results}

    def playerContent(self, flag: Any, id: Any, vipFlags: Any = None) -> Dict[str, Any]:
        try:
            url = str(id or "")
            if self.isVideoFormat(url) and url.startswith("http"):
                return {"parse": 0, "url": url, "header": LieZiMi.build_headers_with_referer(url, self.siteUrl + "/")}
            tian = self._tian_cfg()
            regex_cfg = tian.get("regex", {}) if isinstance(tian.get("regex"), dict) else {}
            endpoints = tian.get("endpoints", {}) if isinstance(tian.get("endpoints"), dict) else {}
            pattern = str(regex_cfg.get("init_player", r"initPlayer\(\s*'[^']*'\s*,\s*'([^']+)'\s*,"))
            play_template = str(endpoints.get("play", "/play/{src}/{vod}"))
            parts = url.split("/", 2)
            src = parts[0] if parts and parts[0] else "default"
            vod = parts[1] if len(parts) > 1 else url
            if url.startswith("http"):
                page_url = url
            else:
                page_url = urllib.parse.urljoin(
                    self.siteUrl + "/",
                    play_template.replace("{src}", urllib.parse.quote(src)).replace("{vod}", urllib.parse.quote(vod)),
                )
            html = self._fetch(page_url, htmx=False)
            matched = re.search(pattern, html, re.S)
            play_url = ""
            if matched:
                play_url = matched.group(1).replace("\\/", "/")
            if not play_url:
                play_url = QianZiMi.extract_player_url(html, self.config.raw())
            if play_url:
                self.log.debug(self.realm_name, "洞天播放 flag=%s url=%s" % (flag, play_url))
                return {"parse": 0, "url": play_url, "header": LieZiMi.build_headers_with_referer(play_url, self.siteUrl + "/")}
            return {"parse": 1, "url": url, "header": {}}
        except Exception as exc:
            self.log.error(self.realm_name, "洞天播放异常: %s" % exc)
            return {"parse": 1, "url": str(id or ""), "header": {}}


class HongChenXian(XianTai_DiJiuTian):
    """红尘仙 —— TVBox 标准入口（能力全部来自父类，保持空壳即可）。"""

    realm_name = "红尘仙"
    defense_level = 4


# ====================================================================
# 五、大帝路由：RealmAutoRouter / create_spider_for
# ====================================================================

class RealmAutoRouter:
    """大帝级自动路由引擎：30 项特征扫描 → 防御等级 → 境界判定 → 实例化。"""

    FEATURES: Dict[str, List[Tuple[str, List[str]]]] = {
        "encrypt": [
            ("encrypt_aes", ["aes", "aes-128", "aes/cbc"]),
            ("encrypt_base64_url", ["atob(", "base64", "b64decode"]),
            ("encrypt_player_aaaa", ["player_aaaa", "player_bbb", "player_data"]),
            ("encrypt_eval", ["eval(", "eval ("]),
            ("encrypt_js_obfuscate", ["_0x", "obfuscate", "javascript:void"]),
            ("encrypt_xor", ["xor", "异或"]),
            ("encrypt_token_sign", ["sign=", "signature", "token="]),
            ("encrypt_crypto_js", ["crypto-js", "cryptojs"]),
        ],
        "anticrawl": [
            ("anticrawl_cf", ["cloudflare", "cf-ray", "__cf_chl", "challenge-platform"]),
            ("anticrawl_captcha", ["captcha", "验证码", "人机验证"]),
            ("anticrawl_waf", ["waf", "安全狗", "加速乐"]),
            ("anticrawl_referer", ["referer", "防盗链"]),
            ("anticrawl_ad_ts", ["#ext-x-key", "ad-ts", "ad_ts", "广告"]),
        ],
        "mixed": [
            ("mixed_novel", ["小说", "novel", "chapter-list"]),
            ("mixed_image", ["图片", "gallery", "photo-list"]),
            ("mixed_comic", ["漫画", "comic", "manga"]),
            ("mixed_live", ["直播", "live", "channel"]),
            ("mixed_music", ["音乐", "music", "song"]),
        ],
        "advanced": [
            ("advanced_wasm", [".wasm", "webassembly"]),
            ("advanced_iframe_nest", ["iframe", "srcdoc"]),
            ("advanced_api_multi", ["api.php", "/api/", "ajax"]),
            ("advanced_dynamic_load", ["动态加载", "loadmore", "infinite", "lazy"]),
        ],
        "modern": [
            ("modern_htmx", ["htmx", "hx-get", "hx-post", "hx-target"]),
            ("modern_cloudflare", ["__cf_bm", "cf-ray", "cloudflare"]),
            ("modern_async_shell", ["__next", "nuxt", "hydration", "async_shell"]),
        ],
        "reverse": [
            ("reverse_protobuf", ["protobuf", "grpc", ".proto"]),
            ("reverse_wasm", [".wasm", "wasm"]),
            ("reverse_signature", ["signature", "hmac", "sign="]),
        ],
        "other": [
            ("other_cdn", ["cdn.", "static."]),
            ("other_cookie", ["cookie", "set-cookie"]),
        ],
    }

    WEAPONS: Dict[int, List[str]] = {
        0: ["荒塔"],
        1: ["荒塔", "诛仙四剑"],
        2: ["荒塔", "诛仙四剑", "吞天魔罐"],
        3: ["荒塔", "诛仙四剑", "吞天魔罐", "诛仙阵图"],
        4: ["荒塔", "诛仙四剑", "吞天魔罐", "诛仙阵图", "虚空镜", "不死天刀", "逆字秘"],
    }

    def __init__(self) -> None:
        self._routing_depth: int = 0

    def _category_of(self, feature_name: str) -> str:
        for category, table in self.FEATURES.items():
            for name, _keywords in table:
                if name == feature_name:
                    return category
        return "other"

    @staticmethod
    def _detect_cms(low: str) -> str:
        if "maccms" in low or "api.php/provide/vod" in low or "mac_cms" in low:
            return "maccms"
        if "dedecms" in low:
            return "dedecms"
        if "wordpress" in low or "wp-content" in low:
            return "wordpress"
        if "mediahub" in low and "webdav" in low:
            return "mediahub"
        return "unknown"

    def _fetch_html(self, url: str) -> str:
        headers = dict(DEFAULT_CONFIG.get("headers", {}))
        if requests is not None:
            try:
                response = requests.get(url, headers=headers, timeout=10)
                return response.text or ""
            except Exception:
                return ""
        try:
            request = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(request, timeout=10) as response:
                return response.read().decode("utf-8", "ignore")
        except Exception:
            return ""

    @staticmethod
    def _contains_keyword(low: str, keyword: Any) -> bool:
        """ASCII 关键词按词边界匹配（避免 delivery 命中 live），中文按子串匹配。"""
        kw = str(keyword or "").lower().strip()
        if not kw:
            return False
        if not kw.isascii():
            return kw in low
        pattern = re.escape(kw)
        if kw[0].isalnum():
            pattern = r"(?<![a-z0-9])" + pattern
        if kw[-1].isalnum():
            pattern = pattern + r"(?![a-z0-9])"
        try:
            return re.search(pattern, low) is not None
        except re.error:
            return kw in low

    def analyze(self, url: str) -> Dict[str, Any]:
        target = str(url or "")
        html = self._fetch_html(target) if target.startswith("http") else ""
        low = html.lower()
        features: List[str] = []
        for _category, table in self.FEATURES.items():
            for name, keywords in table:
                if any(self._contains_keyword(low, keyword) for keyword in keywords):
                    features.append(name)
        counts: Dict[str, int] = {}
        for name in features:
            category = self._category_of(name)
            counts[category] = counts.get(category, 0) + 1
        if counts.get("modern", 0) >= 1:
            realm, level = "洞天", 4
        elif counts.get("reverse", 0) >= 2:
            realm, level = "仙台", 4
        elif counts.get("advanced", 0) >= 3:
            realm, level = "仙台", 4
        elif counts.get("mixed", 0) >= 3:
            realm, level = "化龙", 3
        elif counts.get("encrypt", 0) >= 3:
            realm, level = "四极", 2
        elif counts.get("anticrawl", 0) >= 2:
            realm, level = "道宫", 1
        else:
            realm, level = "轮海", 0
        return {
            "url": target,
            "defense_level": level,
            "realm": realm,
            "features": features,
            "recommend_weapons": list(self.WEAPONS.get(level, [])),
            "cms_type": self._detect_cms(low),
            "modern": counts.get("modern", 0) >= 1,
        }

    def route(self, url: str) -> Any:
        # 站点适配层：本站点直接用专用适配类（配置驱动的 MediaHubSpider）
        host = urllib.parse.urlparse(str(url or "")).netloc.lower()
        if host == "webdav.fucku.top" or host.endswith(".webdav.fucku.top"):
            return MediaHubSpider(url)
        analysis = self.analyze(url)
        realm = str(analysis.get("realm", "轮海"))
        if realm == "仙台":
            # 铁律 3：路由深度保护，避免 仙台 → 仙台 的无限递归
            self._routing_depth = int(getattr(self, "_routing_depth", 0)) + 1
            if self._routing_depth > 2:
                realm = "化龙"
        return self._instantiate(realm, url)

    def _instantiate(self, realm: str, url: str) -> Any:
        mapping = {
            "轮海": LunHai_BiAn,
            "道宫": DaoGong_ShenZang,
            "四极": SiJi_TongTian,
            "化龙": HuaLong_JiuBian,
            "仙台": XianTai_DiJiuTian,
            "洞天": DongTian_HengYu,
            "红尘仙": HongChenXian,
        }
        spider_cls = mapping.get(str(realm), LunHai_BiAn)
        return spider_cls(url)


def create_spider_for(url: str) -> Any:
    """一行代码自动路由：create_spider_for("https://webdav.fucku.top")。"""
    return RealmAutoRouter().route(url)


# ====================================================================
# 六、MediaHub 站点适配层（webdav.fucku.top）
# ====================================================================

# 电影文件名里常见技术标记：从这些标记开始截断，只保留片名部分
_MH_TECH_RE = re.compile(
    r"(?:[.\s_\[(-]+)(?:2160p|1080p|720p|480p|4k|8k|web[-.]?dl|webrip|bluray|blu[-.]?ray|"
    r"remux|hdr10\+?|hdr|dovi|dolby|hevc|h\.?265|h\.?264|x265|x264|10bit|8bit|60fps|50fps|"
    r"nf|amzn|ddp\d?(?:\.\d)?|dts(?:-hd)?|atmos|aac|truehd|lpcm)",
    re.I,
)

_MH_VIDEO_EXTS = [
    ".mkv", ".mp4", ".mov", ".avi", ".ts", ".m2ts", ".iso", ".wmv",
    ".flv", ".rmvb", ".webm", ".mpg", ".mpeg", ".m4v", ".vob", ".f4v", ".3gp",
]
_MH_IGNORE_EXTS = [
    ".nfo", ".jpg", ".jpeg", ".png", ".webp", ".gif", ".bmp", ".txt",
    ".srt", ".ass", ".ssa", ".sub", ".idx", ".sup", ".pdf", ".mobi",
    ".epub", ".azw3", ".torrent", ".js", ".json", ".url", ".htm",
    ".html", ".zip", ".rar", ".7z", ".exe", ".md", ".xml",
]


class MediaHubSpider(HongChenXian):
    """MediaHub 资源库 · 站点适配（webdav.fucku.top）。

    * 首页 / 分类：GET /api/v1/resources?page=&q=&visibility=all&limit=24
    * 搜索：资源名搜索 + （无结果或非快速搜索时）文件名搜索 /api/v1/files?q=
    * 详情：GET /api/v1/resources/{id}?page=N（100 条/页，循环取完）
    * 播放：GET /api/v1/resources/{id}/dav?name=文件名 -> {"url": ...}（parse=0）
    """

    realm_name = "MediaHub"
    defense_level = 0

    # ---------- 基础小工具 ----------
    @staticmethod
    def _year_from_name(name: Any) -> str:
        try:
            matched = re.search(r"(?<!\d)(19\d{2}|20[0-3]\d)(?!\d)", str(name or ""))
            return matched.group(1) if matched else ""
        except Exception:
            return ""

    @staticmethod
    def _human_size(size: Any) -> str:
        try:
            value = float(size or 0)
        except Exception:
            return ""
        if value <= 0:
            return ""
        units = ["B", "KB", "MB", "GB", "TB", "PB"]
        index = 0
        while value >= 1024 and index < len(units) - 1:
            value /= 1024.0
            index += 1
        if index == 0:
            return "%dB" % int(value)
        if value < 10:
            return "%.2f%s" % (value, units[index])
        if value < 100:
            return "%.1f%s" % (value, units[index])
        return "%.0f%s" % (value, units[index])

    @staticmethod
    def _mh_short_name(text: Any, limit: int = 40) -> str:
        stem = re.sub(r"\.[A-Za-z0-9]{2,5}$", "", str(text or "").strip())
        stem = re.sub(r"\s+", " ", stem).strip()
        if len(stem) > limit:
            stem = stem[:max(1, limit - 1)] + "…"
        return stem

    @staticmethod
    def _mh_sanitize_label(text: Any) -> str:
        return re.sub(r"\s+", " ", str(text or "").replace("$", " ").replace("#", " ")).strip()

    @staticmethod
    def _mh_b64(text: Any) -> str:
        return base64.urlsafe_b64encode(str(text or "").encode("utf-8")).decode("ascii").rstrip("=")

    @staticmethod
    def _mh_unb64(text: Any) -> str:
        raw = str(text or "")
        raw += "=" * (-len(raw) % 4)
        try:
            return base64.urlsafe_b64decode(raw.encode("ascii")).decode("utf-8", "ignore")
        except Exception:
            return ""

    @staticmethod
    def _mh_parse_episode(file_name: Any) -> Tuple[Optional[int], Optional[int]]:
        """从文件名解析 (季, 集)：S01E02 / 第2季第3集 / E05 / 第06集 / 01.xxx。"""
        stem = re.sub(r"\.[A-Za-z0-9]{2,5}$", "", str(file_name or "").strip())
        matched = re.search(r"[Ss](\d{1,2})[\s._-]*[Ee][Pp]?(\d{1,4})", stem)
        if matched:
            return int(matched.group(1)), int(matched.group(2))
        matched = re.search(r"第\s*(\d{1,2})\s*季.*?第\s*(\d{1,4})\s*[集话期]", stem)
        if matched:
            return int(matched.group(1)), int(matched.group(2))
        matched = re.search(r"(?:^|[^A-Za-z])EP?(\d{1,4})(?:[^0-9]|$)", stem)
        if matched:
            return None, int(matched.group(1))
        matched = re.search(r"第\s*(\d{1,4})\s*[集话期]", stem)
        if matched:
            return None, int(matched.group(1))
        matched = re.search(r"^(\d{1,3})[\s._-]", stem)
        if matched:
            return None, int(matched.group(1))
        return None, None

    def _mh_compact_title(self, file_name: Any) -> str:
        stem = re.sub(r"\.[A-Za-z0-9]{2,5}$", "", str(file_name or "").strip())
        matched = _MH_TECH_RE.search(stem)
        if matched and matched.start() >= 4:
            title = stem[:matched.start()].strip(" ._-")
            if title:
                return self._mh_short_name(title, 40)
        return self._mh_short_name(stem, 40)

    def _mh_poster(self) -> str:
        return str(self.config.get("poster", default="") or "")

    # ---------- API 层 ----------
    def _mh_params(self, page: Any = 1, query: str = "") -> Dict[str, Any]:
        pagination = self.config.get("pagination", default={}) or {}
        return {
            str(pagination.get("page_param", "page")): max(1, self._to_int(page, 1)),
            "q": str(query or ""),
            "visibility": str(pagination.get("visibility", "all") or "all"),
            str(pagination.get("limit_param", "limit")): int(pagination.get("page_size", 24) or 24),
        }

    def _mh_fetch_list(self, page: Any = 1, query: str = "") -> Dict[str, Any]:
        endpoints = self.config.get("endpoints", default={}) or {}
        url = self._api_url(str(endpoints.get("category", "resources")))
        payload = self._get_json(url, params=self._mh_params(page, query))
        if not isinstance(payload, dict):
            return {"items": [], "total": 0, "limit": 24, "page": 1, "has_next": False}
        return payload

    def _mh_detail_page(self, rid: str, page: Any = 1) -> Any:
        endpoints = self.config.get("endpoints", default={}) or {}
        template = str(endpoints.get("detail", "resources/{id}"))
        url = self._api_url(template.replace("{id}", urllib.parse.quote(str(rid))))
        return self._get_json(url, params={"page": max(1, self._to_int(page, 1))}, timeout=30)

    def _mh_dav_url(self, rid: str, file_name: str) -> str:
        endpoints = self.config.get("endpoints", default={}) or {}
        template = str(endpoints.get("dav", "resources/{id}/dav"))
        url = self._api_url(template.replace("{id}", urllib.parse.quote(str(rid))))
        payload = self._get_json(url, params={"name": file_name}, timeout=20)
        if isinstance(payload, dict):
            return str(payload.get("url", "") or "")
        return ""

    _DAV_CACHE: Dict[Tuple[str, str], str] = {}
    _DAV_DISK_LOADED = False

    @staticmethod
    def _dav_disk_path() -> str:
        base_dir = os.path.dirname(os.path.abspath(__file__))
        if os.access(base_dir, os.W_OK):
            return os.path.join(base_dir, "mediahub_dav_cache.json")
        return os.path.join(os.environ.get("TMPDIR", "/tmp"), "mediahub_dav_cache.json")

    @classmethod
    def _dav_disk_load(cls) -> Dict[str, str]:
        try:
            with open(cls._dav_disk_path(), encoding="utf-8") as fh:
                data = json.load(fh)
                return {str(k): str(v) for k, v in data.items()} if isinstance(data, dict) else {}
        except Exception:
            return {}

    @classmethod
    def _dav_disk_save(cls) -> None:
        try:
            with open(cls._dav_disk_path(), "w", encoding="utf-8") as fh:
                json.dump(dict(cls._DAV_CACHE), fh, ensure_ascii=False)
        except Exception:
            pass

    def _mh_dav_disk_sync(self) -> None:
        """把磁盘 dav 缓存并入内存，避免重复解析（跨重启秒开）。"""
        if MediaHubSpider._DAV_DISK_LOADED:
            return
        disk = MediaHubSpider._dav_disk_load()
        for pid, url in disk.items():
            if url and pid not in MediaHubSpider._DAV_CACHE:
                MediaHubSpider._DAV_CACHE[pid] = url
        if disk:
            self.log.debug(self.realm_name, "载入 %d 条 dav 磁盘缓存" % len(disk))
        MediaHubSpider._DAV_DISK_LOADED = True

    def _mh_resolve_dav_batch(self, play_ids: List[str]) -> Dict[str, str]:
        """把一批 "资源id|b64(文件名)" 播放 id 并发解析成 dav 直链（带缓存）。"""
        self._mh_dav_disk_sync()
        detail_cfg = self.config.get("detail", default={}) or {}
        workers = max(1, int(detail_cfg.get("dav_workers", 6) or 6))
        unique: List[str] = []
        seen = set()
        for pid in play_ids:
            if pid and not pid.startswith("http") and pid not in seen:
                seen.add(pid)
                unique.append(pid)
        resolved: Dict[str, str] = {}
        for pid in unique:
            cached = MediaHubSpider._DAV_CACHE.get(pid)
            if cached:
                resolved[pid] = cached
                continue
            rid, _, enc = pid.partition("|")
            file_name = self._mh_unb64(enc)
            url = self._mh_dav_url(rid, file_name)
            resolved[pid] = url
            if url:
                MediaHubSpider._DAV_CACHE[pid] = url
        # 用线程池并发解析未命中缓存的
        pending = [pid for pid in unique if not resolved.get(pid) and MediaHubSpider._DAV_CACHE.get(pid) is None]
        if pending:
            try:
                from concurrent.futures import ThreadPoolExecutor
                with ThreadPoolExecutor(max_workers=workers) as pool:
                    def _one(pid: str) -> str:
                        rid, _, enc = pid.partition("|")
                        return self._mh_dav_url(rid, self._mh_unb64(enc))
                    for pid, url in zip(pending, pool.map(_one, pending)):
                        resolved[pid] = url
                        if url:
                            MediaHubSpider._DAV_CACHE[pid] = url
            except Exception as exc:
                self.log.warning(self.realm_name, "dav 并发解析失败，降级串行: %s" % exc)
                for pid in pending:
                    if resolved.get(pid):
                        continue
                    rid, _, enc = pid.partition("|")
                    url = self._mh_dav_url(rid, self._mh_unb64(enc))
                    resolved[pid] = url
                    if url:
                        MediaHubSpider._DAV_CACHE[pid] = url
        if any(resolved.values()):
            MediaHubSpider._dav_disk_save()
        return resolved

    def _mh_inline_dav(self, rid: str, lines: List[Tuple[str, str]], video_count: int) -> List[Tuple[str, str]]:
        """把每集播放地址换成可直接播放的 dav 直链（超过上限则保留 /play 兜底 id）。"""
        detail_cfg = self.config.get("detail", default={}) or {}
        if not detail_cfg.get("dav_inline", True):
            return lines
        cap = int(detail_cfg.get("dav_inline_max", 60) or 60)
        if video_count > cap:
            return lines
        all_pids: List[str] = []
        for _name, joined in lines:
            for part in joined.split("#"):
                if "$" in part:
                    all_pids.append(part.split("$", 1)[1])
        resolved = self._mh_resolve_dav_batch(all_pids)
        new_lines: List[Tuple[str, str]] = []
        for name, joined in lines:
            parts: List[str] = []
            for part in joined.split("#"):
                if not part:
                    continue
                if "$" in part:
                    label, pid = part.split("$", 1)
                else:
                    label, pid = part, ""
                url = resolved.get(pid, "")
                parts.append("%s$%s" % (label, (url or pid)))
            new_lines.append((name, "#".join(parts)))
        return new_lines

    _RESP_CACHE: Dict[str, Tuple[float, Any]] = {}

    def _get_json(self, url: str, params: Optional[Dict[str, Any]] = None,
                  headers: Optional[Dict[str, str]] = None, timeout: Optional[int] = None) -> Any:
        """响应缓存：重复浏览秒开；本次网络失败(Errno103/超时)时用上一份兜底，避免整页崩。"""
        cfg = self.config.get("detail", default={}) or {}
        ttl = float(cfg.get("cache_ttl", 90) or 90)
        key = "%s?\u0000%s" % (url, json.dumps(params or {}, sort_keys=True, ensure_ascii=False))
        now = time.time()
        hit = MediaHubSpider._RESP_CACHE.get(key)
        if hit and (now - hit[0]) < ttl:
            return hit[1]
        value = super()._get_json(url, params=params, headers=headers, timeout=timeout)
        if value is not None:
            MediaHubSpider._RESP_CACHE[key] = (now, value)
            if len(MediaHubSpider._RESP_CACHE) > 600:
                for stale in list(MediaHubSpider._RESP_CACHE)[:200]:
                    del MediaHubSpider._RESP_CACHE[stale]
            return value
        if hit is not None:
            self.log.warning(self.realm_name, "本次失败→用 %ds 前缓存兜底 %s" % (int(now - hit[0]), url[:48]))
            return hit[1]
        return value

    # ---------- 列表 / 搜索 / 详情 数据整形 ----------
    def _mh_classes(self) -> List[Dict[str, str]]:
        classes: List[Dict[str, str]] = []
        for item in (self.config.get("catalog", default=[]) or []):
            if isinstance(item, dict) and item.get("type_id") is not None:
                classes.append({"type_id": str(item.get("type_id")), "type_name": str(item.get("type_name", ""))})
        return classes

    def _mh_vod(self, raw: Any) -> Dict[str, str]:
        if not isinstance(raw, dict):
            raw = {}
        name = str(raw.get("name", "") or "")
        created = str(raw.get("created", "") or "")
        remarks = created[:10] if len(created) >= 10 else (created or "云盘资源")
        return {
            "vod_id": str(raw.get("id", "") or ""),
            "vod_name": name,
            "vod_pic": self._mh_poster(),
            "vod_remarks": remarks,
            "vod_year": self._year_from_name(name),
            "vod_area": "",
            "vod_actor": "",
            "vod_director": "",
            "vod_type": "云盘资源",
            "vod_score": "",
        }

    def _mh_fill_paging(self, result: Dict[str, Any], payload: Any, page: Any) -> Dict[str, Any]:
        total = 0
        limit = 24
        if isinstance(payload, dict):
            total = self._to_int(payload.get("total"), 0)
            limit = self._to_int(payload.get("limit"), 24)
        if limit <= 0:
            limit = int((self.config.get("pagination", default={}) or {}).get("page_size", 24) or 24)
        page_value = max(1, self._to_int(page, 1))
        pagecount = (total + limit - 1) // limit if total > 0 else 0
        if isinstance(payload, dict) and payload.get("has_next") and pagecount <= page_value:
            pagecount = page_value + 1
        result["page"] = page_value
        result["limit"] = limit
        result["total"] = total
        result["pagecount"] = pagecount
        return result

    @staticmethod
    def _mh_tid_query(tid: Any) -> str:
        text = str(tid or "latest")
        if text.startswith("year:"):
            return "(%s)" % text.split(":", 1)[1].strip()
        if text.startswith("kw:"):
            return text.split(":", 1)[1].strip()
        if text.startswith("q:"):
            return text.split(":", 1)[1].strip()
        return ""

    # ---------- 搜索：资源名 + 文件名 ----------
    def _mh_search_files(self, keyword: str, max_items: int = 30) -> List[Dict[str, Any]]:
        hits: List[Dict[str, Any]] = []
        try:
            endpoints = self.config.get("endpoints", default={}) or {}
            url = self._api_url(str(endpoints.get("file_search", "files")))
            payload = self._get_json(url, params={"q": keyword}, timeout=40)
            items = payload.get("items", []) if isinstance(payload, dict) else []
            for raw in items or []:
                if not isinstance(raw, dict):
                    continue
                hits.append({
                    "id": str(raw.get("id", "") or ""),
                    "share": str(raw.get("share", "") or ""),
                    "name": str(raw.get("name", "") or ""),
                    "size": raw.get("size", 0),
                })
                if len(hits) >= max_items:
                    break
        except Exception as exc:
            self.log.warning(self.realm_name, "文件名搜索异常: %s" % exc)
        return hits

    def _mh_file_hit_vod(self, hit: Dict[str, Any]) -> Dict[str, str]:
        share = str(hit.get("share") or hit.get("name") or "")
        vod = self._mh_vod({"id": hit.get("id", ""), "name": share, "created": ""})
        vod["vod_remarks"] = "匹配: " + self._mh_short_name(hit.get("name", ""), 26)
        return vod

    # ---------- 剧集拆条 ----------
    def _mh_is_video(self, file_name: Any) -> bool:
        ext = os.path.splitext(str(file_name or "").lower())[1]
        exts = (self.config.get("detail", default={}) or {}).get("video_exts") or _MH_VIDEO_EXTS
        return ext in [str(item).lower() for item in exts]

    def _mh_is_ignored(self, file_name: Any) -> bool:
        ext = os.path.splitext(str(file_name or "").lower())[1]
        exts = (self.config.get("detail", default={}) or {}).get("ignore_exts") or _MH_IGNORE_EXTS
        return ext in [str(item).lower() for item in exts]

    def _mh_episode_label(self, entry: Dict[str, Any]) -> str:
        season = entry.get("season")
        episode = entry.get("episode")
        size_text = self._human_size(entry.get("size", 0))
        if season is not None and episode is not None:
            label = "S%02dE%02d" % (season, episode)
            return "%s · %s" % (label, size_text) if size_text else label
        if episode is not None:
            label = "E%02d" % episode
            return "%s · %s" % (label, size_text) if size_text else label
        title = self._mh_compact_title(entry.get("name", ""))
        return "%s [%s]" % (title, size_text) if size_text else title

    def _mh_join_line(self, rid: str, entries: List[Dict[str, Any]]) -> str:
        parts: List[str] = []
        for entry in entries:
            label = self._mh_sanitize_label(self._mh_episode_label(entry))
            episode_id = "%s|%s" % (rid, self._mh_b64(entry.get("name", "")))
            parts.append("%s$%s" % (label, episode_id))
        return "#".join(parts)

    def _mh_build_lines(self, rid: str, files: List[Dict[str, Any]]) -> List[Tuple[str, str]]:
        detail_cfg = self.config.get("detail", default={}) or {}
        default_line = str(detail_cfg.get("line_name", "MediaHub") or "MediaHub")
        entries: List[Dict[str, Any]] = []
        for item in files:
            file_name = str(item.get("name", "") or "")
            if not file_name:
                continue
            season, episode = self._mh_parse_episode(file_name)
            entries.append({
                "name": file_name,
                "size": item.get("size", 0),
                "season": season,
                "episode": episode,
            })
        if not entries:
            return []
        seasons = sorted(set(entry["season"] for entry in entries if entry["season"] is not None))
        if len(seasons) > 1:
            # 正季在前、特别篇（S00）在后
            ordered = [season for season in seasons if season > 0] + [season for season in seasons if season == 0]
            lines: List[Tuple[str, str]] = []
            for season in ordered:
                group = [entry for entry in entries if entry["season"] == season]
                group.sort(key=lambda entry: (entry["episode"] if entry["episode"] is not None else 0, entry["name"]))
                line_name = "特别篇" if season == 0 else ("第%d季" % season)
                lines.append((line_name, self._mh_join_line(rid, group)))
            return lines
        entries.sort(key=lambda entry: (entry["episode"] if entry["episode"] is not None else 0, entry["name"]))
        if seasons and seasons[0] == 0:
            line_name = "特别篇"
        elif seasons:
            line_name = "第%d季" % seasons[0]
        else:
            line_name = default_line
        return [(line_name, self._mh_join_line(rid, entries))]

    def _mh_content_text(self, name: str, count: int, total_size: int, files: List[Dict[str, Any]]) -> str:
        try:
            ext_count: Dict[str, int] = {}
            for item in files:
                ext = os.path.splitext(str(item.get("name", "")).lower())[1] or "无后缀"
                ext_count[ext] = ext_count.get(ext, 0) + 1
            top = sorted(ext_count.items(), key=lambda pair: pair[1], reverse=True)[:6]
            ext_text = "、".join("%s×%d" % (key, value) for key, value in top) or "未知"
            return "资源「%s」共 %d 个文件，总大小 %s。文件类型：%s。来源：MediaHub 共享资源库（webdav.fucku.top），123 云盘匿名分享，可直接在线播放。" % (
                name, count, self._human_size(total_size) or "未知", ext_text)
        except Exception as exc:
            self.log.debug(self.realm_name, "简介生成异常: %s" % exc)
            return name

    def _mh_detail_one(self, rid: str) -> Optional[Dict[str, Any]]:
        if not rid:
            return None
        detail_cfg = self.config.get("detail", default={}) or {}
        max_pages = max(1, int(detail_cfg.get("max_pages", 20) or 20))
        meta: Dict[str, Any] = {}
        files: List[Dict[str, Any]] = []
        page = 1
        while page <= max_pages:
            payload = self._mh_detail_page(rid, page)
            if not isinstance(payload, dict):
                break
            if not meta:
                meta = payload
            chunk = payload.get("files")
            if isinstance(chunk, list):
                files.extend([item for item in chunk if isinstance(item, dict)])
            if not payload.get("has_next"):
                break
            page += 1
        if not meta and not files:
            return None
        name = str(meta.get("name", "") or rid)
        count = self._to_int(meta.get("count"), len(files))
        total_size = self._to_int(meta.get("total_size"), 0)
        videos = [item for item in files if self._mh_is_video(str(item.get("name", "")))]
        if not videos:
            videos = [item for item in files if not self._mh_is_ignored(str(item.get("name", "")))]
        if not videos:
            videos = files
        lines = self._mh_build_lines(rid, videos)
        lines = self._mh_inline_dav(rid, lines, len(videos))
        vod: Dict[str, Any] = {
            "vod_id": rid,
            "vod_name": name,
            "vod_pic": self._mh_poster(),
            "vod_year": self._year_from_name(name),
            "vod_area": "",
            "vod_actor": "",
            "vod_director": "",
            "vod_type": "云盘资源",
            "vod_remarks": "%d个文件 · %s" % (count, self._human_size(total_size) or "0B"),
            "vod_content": self._mh_content_text(name, count, total_size, files),
            "vod_play_from": "$$$".join([line[0] for line in lines]),
            "vod_play_url": "$$$".join([line[1] for line in lines]),
        }
        return vod

    # ---------- TVBox 六接口 ----------
    def homeContent(self, filter: bool = False) -> Dict[str, Any]:
        result: Dict[str, Any] = {"class": self._mh_classes(), "list": [], "page": 1, "pagecount": 1, "limit": 24, "total": 0}
        try:
            payload = self._mh_fetch_list(1, "")
            items = payload.get("items") if isinstance(payload.get("items"), list) else []
            result["list"] = [self._mh_vod(item) for item in items if isinstance(item, dict)]
            self._mh_fill_paging(result, payload, 1)
            if filter:
                self.log.debug(self.realm_name, "首页 filter=True，分类数=%d" % len(result["class"]))
        except Exception as exc:
            self.log.error(self.realm_name, "首页异常: %s" % exc)
        return result

    def homeVideoContent(self) -> Dict[str, Any]:
        """TVBox 可选接口：首页推荐列表（复用首页第一页，避免重复请求）。"""
        try:
            data = self.homeContent(False)
            return {"list": data.get("list", [])}
        except Exception as exc:
            self.log.error(self.realm_name, "首页视频异常: %s" % exc)
            return {"list": []}

    def categoryContent(self, tid: Any, pg: Any, filter: bool = False, extend: Any = None) -> Dict[str, Any]:
        result: Dict[str, Any] = {"list": [], "page": 1, "pagecount": 0, "limit": 24, "total": 0}
        try:
            page = max(1, self._to_int(pg, 1))
            query = self._mh_tid_query(tid)
            if isinstance(extend, dict) and extend.get("q") is not None:
                query = str(extend.get("q"))
            if filter:
                self.log.debug(self.realm_name, "分类筛选 tid=%s q=%s" % (tid, query))
            payload = self._mh_fetch_list(page, query)
            items = payload.get("items") if isinstance(payload.get("items"), list) else []
            result["list"] = [self._mh_vod(item) for item in items if isinstance(item, dict)]
            self._mh_fill_paging(result, payload, page)
        except Exception as exc:
            self.log.error(self.realm_name, "分类异常: %s" % exc)
        return result

    def searchContent(self, key: Any, quick: Any = "1", pg: Any = "1", filter: bool = False) -> Dict[str, Any]:
        result: Dict[str, Any] = {"list": [], "page": 1, "pagecount": 0, "limit": 24, "total": 0}
        try:
            keyword, is_quick, page, filter_flag = self._resolve_search_args(key, quick, pg, filter)
            if not keyword:
                return result
            payload = self._mh_fetch_list(page, keyword)
            raw_items = payload.get("items") if isinstance(payload.get("items"), list) else []
            items = [self._mh_vod(item) for item in raw_items if isinstance(item, dict)]
            self._mh_fill_paging(result, payload, page)
            used_file_search = False
            if page == 1 and (not items or not is_quick or filter_flag):
                seen = set(vod.get("vod_id") for vod in items)
                for hit in self._mh_search_files(keyword, 30):
                    if not hit.get("id") or hit["id"] in seen:
                        continue
                    seen.add(hit["id"])
                    items.append(self._mh_file_hit_vod(hit))
                    used_file_search = True
            result["list"] = items
            if used_file_search and not raw_items:
                result["page"] = 1
                result["limit"] = max(len(items), 24)
                result["total"] = len(items)
                result["pagecount"] = 1
            elif used_file_search:
                result["total"] = max(int(result.get("total", 0) or 0), len(items))
        except Exception as exc:
            self.log.error(self.realm_name, "搜索异常: %s" % exc)
        return result

    def detailContent(self, ids: Any) -> Dict[str, Any]:
        results: List[Dict[str, Any]] = []
        try:
            id_list = list(ids) if isinstance(ids, (list, tuple)) else [ids]
            for raw_id in id_list:
                vod_id = str(raw_id or "").split("|")[0]
                vod = self._mh_detail_one(vod_id)
                if vod:
                    results.append(vod)
        except Exception as exc:
            self.log.error(self.realm_name, "详情异常: %s" % exc)
        return {"list": results}

    def playerContent(self, flag: Any, id: Any, vipFlags: Any = None) -> Dict[str, Any]:
        try:
            raw_id = str(id or "")
            if not raw_id:
                return {"parse": 1, "url": "", "header": {}}
            if re.match(r"^https?://", raw_id):
                return {"parse": 0, "url": raw_id, "header": self._mh_player_header(flag)}
            rid = raw_id
            file_name = ""
            if "|" in raw_id:
                rid, encoded = raw_id.split("|", 1)
                file_name = self._mh_unb64(encoded)
            if not file_name:
                self.log.warning(self.realm_name, "播放 id 缺少文件名: %s" % raw_id[:80])
                return {"parse": 1, "url": raw_id, "header": self._mh_player_header(flag)}
            url = self._mh_dav_url(rid, file_name)
            if not url:
                return {"parse": 1, "url": raw_id, "header": self._mh_player_header(flag)}
            self.log.debug(self.realm_name, "播放解析 flag=%s vip=%s -> %s" % (flag, vipFlags, url[:90]))
            return {"parse": 0, "url": url, "header": self._mh_player_header(flag)}
        except Exception as exc:
            self.log.error(self.realm_name, "播放解析异常: %s" % exc)
            return {"parse": 1, "url": str(id or ""), "header": {}}

    def _mh_player_header(self, flag: Any) -> Dict[str, str]:
        player_cfg = self.config.get("player", default={}) or {}
        referer = str(player_cfg.get("referer", "") or (self.siteUrl + "/"))
        headers = {"User-Agent": self._random_ua(), "Referer": referer}
        flag_hosts = player_cfg.get("flag_hosts", {})
        if isinstance(flag_hosts, dict) and flag is not None:
            host = flag_hosts.get(str(flag))
            if host:
                headers["Referer"] = str(host).rstrip("/") + "/"
        return headers

    def localProxy(self, param: Any) -> List[Any]:
        # MediaHub 直链无需代理；保留接口以兼容 TVBox 的 localProxy 调用
        try:
            if isinstance(param, dict) and param.get("url"):
                return [302, "text/plain", str(param.get("url"))]
            return [200, "text/plain", "ok"]
        except Exception as exc:
            self.log.warning(self.realm_name, "localProxy 异常: %s" % exc)
            return [500, "text/plain", str(exc)]


# 宿主入口别名：TVBox py 常见约定 —— 模块内名为 Spider 的类
Spider = MediaHubSpider


# ====================================================================
# 七、自检 + CLI（铁律 8：每次修改后必须运行 self_test()）
# ====================================================================

def self_test() -> bool:
    """零网络依赖自检：配置、铁律、九秘、八境、MediaHub 解析逻辑。"""
    checks: List[Tuple[str, bool]] = []

    def check(title: str, condition: Any) -> bool:
        passed = bool(condition)
        checks.append((title, passed))
        print("[%s] %s" % ("PASS" if passed else "FAIL", title))
        return passed

    cfg = RealmConfig()
    host = cfg.get("host", default="")

    # ---- 配置 / 铁律 ----
    check("DEFAULT_CONFIG 关键字段齐全", all(k in DEFAULT_CONFIG for k in ("name", "host", "endpoints", "pagination", "fields", "response", "headers", "catalog")))
    check("RealmConfig 多级 get", cfg.get("pagination", "page_size") == 24 and cfg.get("response", "list_field") == "items")
    check("RealmConfig 缺失返回 default", cfg.get("no_such_key", default="x") == "x")
    check("sec-ch-ua 引号转义", cfg.get("headers", "sec-ch-ua") == '"Chromium";v="131", "Not_A Brand";v="24"')

    # ---- JieJingBase 必修方法（修复 0 / 铁律 9、10） ----
    probe = JieJingBase(host)
    check("getName 可调用", probe.getName() == cfg.get("name"))
    check("isVideoFormat m3u8", probe.isVideoFormat("https://x/a.m3u8") is True)
    check("isVideoFormat mkv", probe.isVideoFormat("https://x/a.mkv") is True)
    check("isVideoFormat jpg == False", probe.isVideoFormat("https://x/a.jpg") is False)
    check("manualVideoCheck 可调用", probe.manualVideoCheck() is False)

    # ---- 九秘 ----
    check("BingZiMi.base64_decode", BingZiMi.base64_decode("aGVsbG8=") == "hello")
    check("BingZiMi.xor_decrypt 自反", BingZiMi.xor_decrypt(BingZiMi.xor_decrypt(b"hello", 18), 18) == b"hello")
    check("BingZiMi.url_decode", BingZiMi.url_decode("%E4%B8%AD%E6%96%87") == "中文")
    check("DouZiMi.clean_text", DouZiMi.clean_text("<b>你好</b> &amp; 世界") == "你好 & 世界")
    check("DouZiMi.fix_pic", DouZiMi.fix_pic("//img/a.jpg") == "https://img/a.jpg")
    check("ZheZiMi.safe_get 点号路径", ZheZiMi.safe_get({"data": {"list": [{"title": "x"}]}}, "data.list.0.title") == "x")
    check("ZheZiMi.retry_with_backoff", ZheZiMi.retry_with_backoff(lambda: "ok", 1) == "ok")
    check("JieZiMi.absolutize_m3u8", "https://cdn/seg/a.ts" in JieZiMi.absolutize_m3u8("#EXTM3U\n/seg/a.ts", "https://cdn/x/y.m3u8"))
    sample_m3u8 = "#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:100\n#EXTINF:10,\nseg001.ts\n#EXTINF:0.5,\nad001.ts\n#EXTINF:10,\nseg002.ts"
    cleaned_m3u8 = JieZiMi.clean_m3u8(sample_m3u8, "https://cdn/x/")
    check("JieZiMi.clean_m3u8 过滤广告", ("ad001.ts" not in cleaned_m3u8) and ("seg001.ts" in cleaned_m3u8))
    check("ZhenZiMi.proxy_url 无端口原样返回", ZhenZiMi.proxy_url("https://a/b") == "https://a/b")
    check("LieZiMi.build_headers_with_referer", LieZiMi.build_headers_with_referer("https://cdn/a.m3u8", "https://site/").get("Referer") == "https://site/")
    check("QianZiMi.extract_player_url", QianZiMi.extract_player_url('<script>var player_aaaa={"url":"https:\\/\\/cdn\\/a.m3u8"}</script>', cfg.raw()) == "https://cdn/a.m3u8")
    payload = NiZiMi.protobuf_encode({"url": "test", "flag": "hd"})
    decoded = NiZiMi.protobuf_decode(payload)
    check("NiZiMi protobuf 编解码", "test" in decoded.values() and "hd" in decoded.values())
    check("NiZiMi.generate_md5_sign", NiZiMi.generate_md5_sign({"b": "2", "a": "1"}, "k") == hashlib.md5(b"a=1&b=2&key=k").hexdigest().upper())
    check("NiZiMi.generate_signature sha256", len(NiZiMi.generate_signature({"a": 1}, "k", "sha256")) == 64)

    # ---- 八境可实例化 ----
    for realm_cls in (LunHai_BiAn, DaoGong_ShenZang, SiJi_TongTian, HuaLong_JiuBian, XianTai_DiJiuTian, DongTian_HengYu, HongChenXian):
        check("八境类可实例化: %s" % realm_cls.__name__, isinstance(realm_cls(host), JieJingBase))

    # ---- 路由 ----
    router = RealmAutoRouter()
    feature_total = sum(len(table) for table in router.FEATURES.values())
    check("30 项特征扫描表完整", feature_total == 30)
    check("路由防递归降级", router.route("not-a-url") is not None)

    # ---- MediaHub 站点逻辑 ----
    spider = MediaHubSpider(host)
    check("MediaHub getName", spider.getName() == cfg.get("name"))
    check("MediaHub 分类数 >= 4", len(spider._mh_classes()) >= 4)
    check("MediaHub 分类 tid:year:2026", MediaHubSpider._mh_tid_query("year:2026") == "(2026)")
    check("MediaHub 分类 tid:kw:4K", MediaHubSpider._mh_tid_query("kw:4K") == "4K")
    check("S01E02 解析", MediaHubSpider._mh_parse_episode("请再好好活一次(2026).-.S01E02.-.4K.WEB-DL.Lifetime.HEVC.mkv") == (1, 2))
    check("第2季第03集 解析", MediaHubSpider._mh_parse_episode("某剧 第2季 第03集.mp4") == (2, 3))
    check("E05 解析", MediaHubSpider._mh_parse_episode("Some.Show.E05.1080p.mkv") == (None, 5))
    check("电影无集号", MediaHubSpider._mh_parse_episode("飞驰人生3 (2026) 2160p.Web-DL.h265.Dolby Vision.60fps.DTS 5.1.mkv") == (None, None))
    check("视频扩展名判定", spider._mh_is_video("a.MKV") and not spider._mh_is_video("a.nfo"))
    check("文件 id 编解码", MediaHubSpider._mh_unb64(MediaHubSpider._mh_b64("测试 文件.mkv")) == "测试 文件.mkv")
    lines = spider._mh_build_lines("rid123", [
        {"name": "剧.S01E02.2160p.mkv", "size": 800000000},
        {"name": "剧.S01E01.2160p.mkv", "size": 700000000},
    ])
    check("剧集拆条排序", len(lines) == 1 and lines[0][1].split("#")[0].startswith("S01E01") and lines[0][1].split("#")[1].startswith("S01E02"))
    check("剧集 id 不含 $ 与 #", ("$" not in lines[0][1].split("#")[0].split("$")[1]) and ("#" not in lines[0][1].split("#")[0].split("$")[1]))
    movie_lines = spider._mh_build_lines("rid456", [
        {"name": "飞驰人生3 (2026) 2160p.Web-DL.h265.Dolby Vision.60fps.DTS 5.1.mkv", "size": 30062779674},
        {"name": "飞驰人生2 (2024) 2160p.Web-DL.h265.Dolby Vision.DTS 5.1.mkv", "size": 20625195266},
    ])
    check("电影合集拆条", len(movie_lines) == 1 and "飞驰人生3 (2026)" in movie_lines[0][1] and "飞驰人生2 (2024)" in movie_lines[0][1])
    check("_human_size", MediaHubSpider._human_size(706151908) == "673MB" and MediaHubSpider._human_size(88560911522) == "82.5GB")
    check("_year_from_name", MediaHubSpider._year_from_name("请再好好活一次(2026)") == "2026" and MediaHubSpider._year_from_name("1080p") == "")

    failed = [title for title, passed in checks if not passed]
    print("---- 自检结果: %d/%d 通过 ----" % (len(checks) - len(failed), len(checks)))
    if failed:
        print("失败项: %s" % ", ".join(failed))
    return len(failed) == 0


def live_test() -> bool:
    """联网联调：首页 → 分类 → 搜索 → 详情 → 播放 全链路。"""
    print("== MediaHub 实时联调 ==")
    spider = MediaHubSpider()
    home = spider.homeContent(True)
    print("home: classes=%d list=%d total=%d pagecount=%s" % (
        len(home.get("class", [])), len(home.get("list", [])), home.get("total", 0), home.get("pagecount")))
    category = spider.categoryContent("latest", "1", False, {})
    print("category latest: list=%d pagecount=%s total=%s" % (
        len(category.get("list", [])), category.get("pagecount"), category.get("total")))
    search = spider.searchContent("繁花", "1", "1")
    print("search 繁花: list=%d total=%s" % (len(search.get("list", [])), search.get("total")))
    if not search.get("list"):
        return False
    vod_id = search["list"][0].get("vod_id", "")
    detail = spider.detailContent([vod_id])
    item = detail["list"][0] if detail.get("list") else {}
    print("detail: %s | from=%s | url_len=%d" % (
        item.get("vod_name"), item.get("vod_play_from"), len(item.get("vod_play_url", ""))))
    play_from = (item.get("vod_play_from") or "").split("$$$")[0]
    first_episode = (item.get("vod_play_url") or "").split("$$$")[0].split("#")[0] if item.get("vod_play_url") else ""
    play_id = first_episode.split("$")[-1] if first_episode else ""
    if play_id:
        play = spider.playerContent(play_from, play_id)
        print("player: parse=%s url=%s" % (play.get("parse"), str(play.get("url"))[:110]))
        return play.get("parse") == 0 and str(play.get("url", "")).startswith("http")
    return False


if __name__ == "__main__":
    if "--live" in sys.argv:
        live_test()
    elif "--self-test" in sys.argv or len(sys.argv) == 1:
        sys.exit(0 if self_test() else 1)
    else:
        url_arg = ""
        for arg in sys.argv[1:]:
            if arg.startswith("http"):
                url_arg = arg
                break
        if url_arg:
            router_obj = RealmAutoRouter()
            print(json.dumps(router_obj.analyze(url_arg), ensure_ascii=False, indent=2))
            print("已实例化: %s" % type(router_obj.route(url_arg)).__name__)
        else:
            sys.exit(0 if self_test() else 1)

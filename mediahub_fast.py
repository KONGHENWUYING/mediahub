"""MediaHub overlay. Load this entry point instead of the original host; no changes to remote libraries."""
import base64
import concurrent.futures as cf
import io, json, os, re, sys, threading, time, urllib.parse as U
from pathlib import Path
import requests
import mediahub_host as H

ROOT = Path(__file__).resolve().parent
SNAP = ROOT / 'snapshots.json'
VERSION = 'mh-covers-3'
LOCK = threading.RLock()
REFRESH = cf.ThreadPoolExecutor(2, thread_name_prefix='covers')
BUSY = set()
GOOD, LAST, REFS, BY_ID = {}, {}, {}, {}
CARDS = {}
REPORT = dict(cover_version=VERSION, baked_posters=0, snapshot_classes=0,
              snapshot_rows=0, snapshot_posters=0, snapshot_time=0, snapshot_source='none')
TTL = 6*3600
IMG = re.compile(r'https://(?:image\.tmdb\.org/t/p/(?:w185|w342|w500)/[A-Za-z0-9_.-]+|img[0-9]*\.doubanio\.com/view/(?:subject|photo)/[a-zA-Z0-9_./-]+)\Z')
UID = re.compile('[0-9a-f]{64}\\Z')
ORIG_IMG, ORIG_EMBY, ORIG_VIEWS = H._fetch_image, H._emby_image, H._emby_views
ORIG_CLS, ORIG_LOOKUP = H.get_classes, H._douban_lookup
ORIG_HANDLE = H.handle_vod

# 递归防护：fetch_det 必须读「原始 detail」里的真实剧集表，
# 不能走 vod()（它会 enrich 把还没进缓存的条目改写成「▶ 播放」占位入口，
# 于是 fetch_det 缓存到 DET 的永远是占位串 → /play 找不到真实地址 → 502 no play url）。
_TLS = threading.local()

def raw_vod(qs):
    prev = getattr(_TLS, 'raw', False)
    _TLS.raw = True
    try:
        return ORIG_HANDLE(qs, '{BASE}')
    finally:
        _TLS.raw = prev

def _is_ph(pu):
    s = str(pu or '').strip()
    return (not s) or s.startswith('▶ 播放$')

def clean(u):
    return u if isinstance(u,str) and len(u)<300 and IMG.fullmatch(u) and '..' not in u else ''

def extract(pic):
    if '/img?u=' in pic:
        pic=U.parse_qs(U.urlsplit(pic).query).get('u',[''])[0]
    return clean(pic)

def classes():
    if H.CLASSES is None and callable(getattr(H.SPIDER, '_mh_classes', None)):
        with H.CLASS_LOCK:
            if H.CLASSES is None:
                H.CLASSES=[dict(type_id=str(i),type_name=str(c['type_name']),_tid=str(c['type_id']))
                           for i,c in enumerate(H.SPIDER._mh_classes(),1)]
    return ORIG_CLS()

def ck(title,year): return title.strip()+'|'+str(year or '')

def remember(k,u,stamp=None):
    if not clean(u): return
    stamp=time.time() if stamp is None else stamp
    with LOCK:
        GOOD[k]=(stamp,u)
        if len(GOOD)>12000:
            for old in list(GOOD)[:1500]:
                GOOD.pop(old,None); LAST.pop(old,None)
    with H._DOUBAN_LOCK: H._DOUBAN_CACHE[k]=(stamp,u)

def peek(title,year=''):
    # Leave a good URL usable when the metadata cache expires or a refresh fails.
    k=ck(title,year)
    with LOCK: old=GOOD.get(k,(0,''))
    with H._DOUBAN_LOCK: hit=H._DOUBAN_CACHE.get(k,(0,''))
    if hit[0]>old[0] and clean(hit[1]):
        remember(k,hit[1],hit[0]); return hit[1]
    return old[1]

def lookup(t,y,budget=4.0):
    k=ck(t,y); old=peek(t,y)
    try:
        got=clean(ORIG_LOOKUP(t,y,budget))
        if got:
            remember(k,got); return got
    except Exception: pass
    if old: remember(k,old,time.time()-TTL)
    return old

def schedule(pairs):
    def work(t,y,k):
        try: lookup(t,y,2.8)
        finally:
            with LOCK: BUSY.discard(k)
    for t,y in pairs:
        if not t: continue
        k=ck(t,y); now=time.time()
        with LOCK:
            if len(BUSY)>=100: break
            if k in BUSY or now-LAST.get(k,0)<300: continue
            if now-GOOD.get(k,(0,''))[0]<TTL: continue
            BUSY.add(k); LAST[k]=now
            if len(LAST)>16000:
                for old in list(LAST)[:2500]: LAST.pop(old,None)
        try: REFRESH.submit(work,t,y,k)
        except RuntimeError:
            with LOCK: BUSY.discard(k)
            return

def resolve(vid,t,y,existing=''):
    u=peek(t,y) or extract(existing)
    with LOCK:
        if UID.fullmatch(vid):
            if u or vid not in REFS: REFS[vid]=(t,y)
            if u: BY_ID[vid]=u
            if len(REFS)>7000:
                for old in list(REFS)[:1200]: REFS.pop(old,None); BY_ID.pop(old,None)
            u=u or BY_ID.get(vid,'')
    return u

def posters(items,base='',fast=False):
    todo=[]
    for row in items:
        if not isinstance(row,dict): continue
        vid=str(row.get('vod_id','')); t,y=H._poster_lookup_key(row)
        if not UID.fullmatch(vid): continue
        u=resolve(vid,t,y,str(row.get('vod_pic') or ''))
        root=base or '{BASE}'
        if u: row['vod_pic']=root+'/img?u='+U.quote(u,safe='')
        else: row['vod_pic']=root+'/mh-art/'+vid+'?v='+str(int(time.time()/300))
        if not fast: todo.append((t,y))
    if todo: schedule(todo)
    return items

def read_baked():
    try: data=json.loads((ROOT/'posters.json').read_text('utf-8'))
    except (ValueError,OSError): data={}
    if not isinstance(data,dict): data={}
    for k,u in data.items():
        if clean(u): remember(k,u)
    REPORT['baked_posters']=len(GOOD)
    REPORT['dav_links']=len(DAV)
    return len(GOOD)

# Preload only non-personal, read-only category metadata, never URLs for playback.
FIELDS=('vod_id','vod_name','vod_year','vod_remarks','vod_class')
def install_snapshot(doc,source='file'):
    ts=int(doc['generated_at']); now=time.time()
    if not 0<ts<now+600 or ts<=REPORT['snapshot_time']: return False
    if source!='file' and now-ts>48*3600: return False
    loaded={}; mapped=0; count=0; assets={}
    for c in classes():
        key=c['_tid']; part=doc['classes'][key]; rows=[]
        for row in part['items']:
            x={f:str(row.get(f) or '')[:600] for f in FIELDS}
            if not UID.fullmatch(x['vod_id']) or not x['vod_name'] or any('{BASE}' in v for v in x.values()):
                raise ValueError('invalid snapshot row')
            u=extract(str(row.get('vod_pic') or ''))
            if u:
                assets[x['vod_id']]=(H._poster_lookup_key(x),u); mapped+=1
            rows.append(x)
        total=int(part['total']); n=int(part['limit'])
        if n!=100 or len(rows)!=min(100,total) or not 0<total<10000000: raise ValueError('partial page')
        loaded[c['type_id']]=H._wrap_list(rows,1,(total+99)//100,total,100)
        count+=len(rows)
    for vid,((t,y),u) in assets.items():
        k=ck(t,y)
        remember(k,u)
        with LOCK: REFS[vid]=(t,y); BY_ID[vid]=u
    for tid,d in loaded.items():
        pics=[assets[r['vod_id']][1] for r in d['list'] if r['vod_id'] in assets]
        if pics: CARDS['lib:'+tid]=pics[0]
    with H._VOD_CACHE_LOCK:
        for tid,d in loaded.items():
            for ac in ('list','videolist','detail','class'):
                for t in ([tid,''] if tid=='1' else [tid]):
                    key=H._vod_cache_key({'ac':[ac],'t':[t],'pg':['1']})
                    if H._VOD_CACHE.get(key,(0,))[0]>=ts: continue
                    item=d.copy()
                    if ac in ('list','class') or not t: item['class']=H.public_classes()
                    H._VOD_CACHE[key]=(ts,item)
    SNAP_VIDS[:]=list(dict.fromkeys(r['vod_id'] for d in loaded.values() for r in d['list']))
    REPORT.update(snapshot_time=ts,snapshot_classes=len(loaded),snapshot_rows=count,
                  snapshot_posters=mapped,snapshot_source=source)
    print('[mh] snapshot',source,count,mapped,flush=True)
    return True

def pull(url):
    while True:
        try:
            with requests.get(url,timeout=(4,8),allow_redirects=False,stream=True) as r:
                if r.status_code==200:
                    buf=bytearray()
                    for part in r.iter_content(32768):
                        buf.extend(part)
                        if len(buf)>1200000: raise ValueError('too large')
                    install_snapshot(json.loads(buf.decode('utf-8')),'cdn')
        except Exception as e: print('[mh] snapshot fallback',type(e).__name__)
        time.sleep(3600)

SNAP_VIDS=[]
_WARM_ON=False

def warm_details():
    time.sleep(15)
    while True:
        try:
            for vid in list(SNAP_VIDS):
                now=time.time()
                with LOCK: hit=DET.get(vid)
                if not (hit and now-hit[0]<DET_TTL):
                    fetch_det(vid)
                    time.sleep(0.3)
                _dav_trickle(vid)
                time.sleep(0.35)
        except Exception as exc:
            print('[mh] warm detail',type(exc).__name__)
        time.sleep(1800)

def boot():
    global _WARM_ON
    n=read_baked()
    seed_dav_cache()
    if SNAP.is_file():
        try: install_snapshot(json.loads(SNAP.read_text('utf-8')))
        except Exception as e: print('[mh] invalid snapshot; use live lists',type(e).__name__)
    url=os.getenv('MH_SNAPSHOT_URL','').strip()
    if re.fullmatch(r'https://[a-zA-Z0-9-]+\.(?:github\.io|pages\.dev)/[a-zA-Z0-9_/-]*snapshots\.json',url):
        threading.Thread(target=pull,args=(url,),daemon=True).start()
    if not _WARM_ON:
        _WARM_ON=True
        threading.Thread(target=warm_details,daemon=True).start()
    return n

DET = {}          # vid -> (ts, vod_play_from, vod_play_url)
DET_BUSY = set()
DET_POOL = cf.ThreadPoolExecutor(4, thread_name_prefix='det')
FILL_POOL = cf.ThreadPoolExecutor(2, thread_name_prefix='detfill')
DET_TTL = 6 * 3600
ORIG_RESOLVE = None

DAV = {}          # play id (rid|b64) -> (ts, webdav direct url)
DAV_POOL = cf.ThreadPoolExecutor(6, thread_name_prefix='dav')

def seed_dav_cache():
    """Load the shipped mediahub_dav_cache.json into the spider's in-memory cache
    so /play and list DAV lookups are instant (no DAV API calls from Render)."""
    try:
        H.SPIDER._mh_dav_disk_sync()
    except Exception as exc:
        print('[mh] dav disk cache load failed:', type(exc).__name__)
    with LOCK:
        for pid, url in list(getattr(H.SPIDER, '_DAV_CACHE', {}).items()):
            if url:
                DAV.setdefault(pid, (time.time(), url))
    print('[mh] dav cache seeded:', len(getattr(H.SPIDER, '_DAV_CACHE', {})))

def resolve_dav(e):
    """play id -> stable webdav direct URL (same shape Emby playback already uses)."""
    e = str(e or '')
    if not e or '|' not in e:
        return ''
    now = time.time()
    with LOCK:
        hit = DAV.get(e)
        if hit and now - hit[0] < DET_TTL:
            return hit[1]
    try:
        c = H.SPIDER._DAV_CACHE.get(e)
        if c and c.startswith('http'):
            with LOCK:
                DAV[e] = (time.time(), c)
            return c
    except Exception:
        pass
    try:
        r = H.SPIDER.playerContent('MediaHub', e)
        u = str((r or {}).get('url') or '') if isinstance(r, dict) else ''
        if u.startswith('http') and u != e:
            with LOCK:
                DAV[e] = (time.time(), u)
                if len(DAV) > 12000:
                    for old in list(DAV)[:1500]:
                        DAV.pop(old, None)
            try:
                H.SPIDER._DAV_CACHE[e] = u
                H.SPIDER._dav_disk_save()
            except Exception:
                pass
            return u
    except Exception:
        pass
    return ''

_PURL_RE = re.compile(r'(?:\{BASE\}|https?://[^?#]+)/play(?:\.[a-z0-9]+)?\?[^#$]+')

def _play_urls_of(text):
    for m in _PURL_RE.finditer(str(text or '')):
        u = m.group(0).replace('{BASE}', '')
        e = (U.parse_qs(U.urlsplit(u).query).get('e') or [''])[0]
        if e:
            yield U.unquote(e)

def davize(items, budget=1.5, cap=40):
    """Rewrite /play proxy links into direct webdav links so the phone player
    only has to follow the webdav->CDN hop (the path Emby playback already uses).
    Only the first `cap` play-ids are resolved (list stays fast); the rest keep
    the /play 302 fallback and get filled in the background."""
    es, seen = [], set()
    for it in items:
        if isinstance(it, dict):
            for e in _play_urls_of(it.get('vod_play_url')):
                if e not in seen:
                    seen.add(e); es.append(e)
                if len(es) >= cap:
                    break
            if len(es) >= cap:
                break
    if not es:
        return
    futs = []
    for e in es:
        with LOCK:
            h = DAV.get(e)
            if h and time.time() - h[0] < DET_TTL:
                continue
        try:
            futs.append(DAV_POOL.submit(resolve_dav, e))
        except RuntimeError:
            break
    try:
        cf.wait(futs, timeout=budget)
    except Exception:
        pass
    for e in es:
        with LOCK:
            h = DAV.get(e)
        if not (h and time.time() - h[0] < DET_TTL):
            try:
                FILL_POOL.submit(resolve_dav, e)
            except RuntimeError:
                pass
    for it in items:
        if not isinstance(it, dict):
            continue
        def repl(m):
            u = m.group(0).replace('{BASE}', '')
            e = U.unquote((U.parse_qs(U.urlsplit(u).query).get('e') or [''])[0])
            with LOCK:
                h = DAV.get(e)
            return h[1] if h else m.group(0)
        it['vod_play_url'] = _PURL_RE.sub(repl, str(it.get('vod_play_url') or ''))
    return items

def _dav_trickle(vid):
    with LOCK:
        row = DET.get(vid)
    if not row:
        return
    # 后台只预热第 1 集（用户最常点的），避免把 DAV API 灌爆
    for e in _play_urls_of(row[2]):
        with LOCK:
            if DAV.get(e):
                continue
        try:
            FILL_POOL.submit(resolve_dav, e)
        except RuntimeError:
            break
        break


def _first(qs, *keys):
    return H._first(qs, *keys)

def fetch_det(vid):
    """Fetch one vod's episode list (cached). Safe to call from any thread."""
    vid = str(vid or '')
    if not UID.fullmatch(vid):
        return None
    now = time.time()
    with LOCK:
        hit = DET.get(vid)
        if hit and now - hit[0] < DET_TTL:
            return hit[1], hit[2]
        if vid in DET_BUSY:
            return None
        DET_BUSY.add(vid)
    try:
        d = raw_vod({'ac': ['detail'], 'ids': [vid]})
        lst = d.get('list') or []
        if lst:
            v = lst[0]
            pf = str(v.get('vod_play_from') or '')
            pu = str(v.get('vod_play_url') or '')
            if pu and not _is_ph(pu):
                with LOCK:
                    DET[vid] = (time.time(), pf, pu)
                    if len(DET) > 6000:
                        for old in list(DET)[:1200]:
                            DET.pop(old, None)
                return pf, pu
    except Exception:
        pass
    finally:
        with LOCK:
            DET_BUSY.discard(vid)
    return None

def _is_detail_list(qs):
    """影视仓(部分版本) 把分类列表当成「详情列表」请求：ac=detail&t=1&pg=1（不带 ids），
    并且直接在列表条目上读 vod_play_url —— 没有就点不开（一直加载）。"""
    if str(H._first(qs, 'ac', default='')).lower() != 'detail':
        return False
    if H._first(qs, 'ids', 'id') or H._first(qs, 'wd', 'keyword', 'k', 'key'):
        return False
    return bool(H._first(qs, 't', 'tid', 'type') or H._first(qs, 'pg', 'page'))

EXTRE = re.compile(r'\.(mp4|mkv|avi|mov|flv|ts|m2ts|wmv|webm|rmvb|iso|mpg|mpeg)\Z', re.I)

def _ext_of(enc):
    """Films URL: many TVBox forks sniff a "web page" when the URL has no media
    extension; give /play a real suffix like /play.mkv so it goes to the player."""
    try:
        e = U.unquote(str(enc or ''))
        if '|' in e:
            b = e.split('|', 1)[1]
            b += '=' * (-len(b) % 4)
            nm = base64.urlsafe_b64decode(b).decode('utf-8', 'ignore')
            m = EXTRE.search(nm)
            if m:
                return m.group(1).lower()
    except Exception:
        pass
    return 'mp4'

def add_ext(urlstr):
    return re.sub(r'/play\?d=1&e=([^&#]+)',
                  lambda m: '/play.%s?d=1&e=%s' % (_ext_of(m.group(1)), m.group(1)), urlstr)

def enrich(items, budget=2.2):
    miss = []
    for it in items:
        if not isinstance(it, dict):
            continue
        vid = str(it.get('vod_id') or '')
        cur = it.get('vod_play_url')
        if not _is_ph(cur):
            # 这条详情自带真实剧集表：记进 DET，后面列表请求直接复用
            if UID.fullmatch(vid):
                with LOCK:
                    if vid not in DET:
                        DET[vid] = (time.time(), str(it.get('vod_play_from') or ''), str(cur))
            continue
        with LOCK:
            hit = DET.get(vid)
            if hit and _is_ph(hit[2]):
                DET.pop(vid, None)
                hit = None
        if hit and (time.time() - hit[0]) < DET_TTL:
            it['vod_play_from'], it['vod_play_url'] = hit[1], hit[2]
        else:
            miss.append(vid)
    if miss:
        futs = []
        for vid in miss:
            try:
                futs.append(DET_POOL.submit(fetch_det, vid))
            except RuntimeError:
                break
        try:
            cf.wait(futs, timeout=budget)
        except Exception:
            pass
        for vid in miss:
            with LOCK:
                hit = DET.get(vid)
            if hit:
                continue
        for f in futs:
            f.cancel() if not f.done() else None
    for it in items:
        if not isinstance(it, dict):
            continue
        vid = str(it.get('vod_id') or '')
        with LOCK:
            hit = DET.get(vid)
        if hit:
            it['vod_play_from'], it['vod_play_url'] = hit[1], add_ext(hit[2].replace('/play?e=', '/play?d=1&e='))
        elif UID.fullmatch(vid) and _is_ph(it.get('vod_play_url')):
            # 详情还没补上：先给一个可直接起播的入口（/play?e=<vid> 会自动解析第一集）
            it['vod_play_from'] = 'MediaHub'
            it['vod_play_url'] = '▶ 播放${BASE}/play.mp4?d=1&e=' + vid + '&f=MediaHub'
            try:
                FILL_POOL.submit(fetch_det, vid)
            except RuntimeError:
                pass
    return items

def _resolve_play(play_id, flag=''):
    pid = str(play_id or '')
    if '|' in pid:
        return ORIG_RESOLVE(pid, flag)
    # 裸资源 id（列表里的 "▶ 播放" 入口）：取该片第一集再走原逻辑
    with LOCK:
        hit = DET.get(pid)
    if hit and not _is_ph(hit[2]) and (time.time() - hit[0]) < DET_TTL:
        row = {'vod_play_from': hit[1], 'vod_play_url': hit[2]}
    else:
        d = raw_vod({'ac': ['detail'], 'ids': [pid]})
        lst = d.get('list') or []
        if not lst:
            return ''
        row = lst[0]
    pu = str(row.get('vod_play_url') or '')
    if not _is_ph(pu):
        with LOCK:
            if pid not in DET:
                DET[pid] = (time.time(), str(row.get('vod_play_from') or ''), pu)
    first = pu.split('$$$')[0].split('#')[0]
    if '$' in first:
        url = first.split('$', 1)[1]
        q = U.parse_qs(U.urlsplit(url).query)
        e = (q.get('e') or [''])[0]
        f = (q.get('f') or [''])[0]
        if e and '|' in e:
            return ORIG_RESOLVE(e, f or flag)
        if url.startswith('https://') or url.startswith('http://'):
            return url
    elif first.startswith('http'):
        return first
    return ''

def vod(qs,base_url=''):
    # Every caller sees the correct origin; pre-warmed data always uses {BASE}.
    if getattr(_TLS,'raw',False):
        return ORIG_HANDLE(qs,'{BASE}')
    k=H._vod_cache_key(qs)
    result=ORIG_HANDLE(qs,'{BASE}')
    if not result.get('list'):
        with H._VOD_CACHE_LOCK:
            if not H._VOD_CACHE.get(k,(0,{}))[1].get('list'): H._VOD_CACHE.pop(k,None)
    elif _is_detail_list(qs) or H._first(qs,'ids','id'):
        try:
            enrich(result['list'])
            davize(result['list'])
        except Exception as exc:
            print('[mh] davize',type(exc).__name__)
    return result

def pending(vid): return str(int(time.time()/300)) if not BY_ID.get(vid) else BY_ID[vid]

def tag(row):
    vid=str(row.get('vod_id') or '')
    return H._emby_tag(VERSION+':'+vid+':'+pending(vid))

def views():
    out=ORIG_VIEWS()
    for c in out:
        asset=CARDS.get(c['Id'])
        if asset: c['ImageTags']={'Primary':H._emby_tag(VERSION+asset)}
    return out

def valid(data):
    return (data[:3]==b'\xff\xd8\xff' or data.startswith(b'\x89PNG\r\n\x1a\n') or data[8:12]==b'WEBP')

def image(u,referer=''):
    if not clean(u): return b'','image/jpeg'
    data,ct=ORIG_IMG(u,referer)
    if not valid(data):
        with H._IMG_LOCK: H._IMG_CACHE.pop(u,None)
        return b'','image/jpeg'
    if data[:3]==b'\xff\xd8\xff': ct='image/jpeg'
    return data,ct

def serve_art(vid,width=300):
    if vid in CARDS: u=CARDS[vid]
    else:
        with LOCK: pair=REFS.get(vid)
        if not pair: return ('status',None,404)
        t,y=pair; u=resolve(vid,t,y)
        if not u:
            schedule([pair]); return ('status',None,404)
    small=u.replace('/t/p/w342/','/t/p/w185/')
    urls=[small,u] if width<=240 else [u,small]
    for url in dict.fromkeys(urls):
        data,ct=image(url)
        if data: return 'bytes',(data,ct),200
    return 'status',None,502

def emby(iid,qs,base):
    kind,vid,num=H._emby_item_id_parts(iid)
    if not UID.fullmatch(vid) and vid not in CARDS: return ORIG_EMBY(iid,qs,base)
    if vid not in CARDS and vid not in REFS:
        row=H._emby_vod_detail(vid)
        if row: posters([row],'{BASE}')
    return serve_art(vid,H._to_int(H._first_ci(qs,'maxWidth','width','w'),300))

# Only genuinely missing artwork gets a short-lived, text-free collection tile.
from functools import lru_cache
@lru_cache(maxsize=8)
def tile(n):
    from PIL import Image, ImageDraw
    colors=[('#15293F','#23688A'),('#302351','#AE4F74'),('#142C31','#29968C'),('#182557','#5768BE'),('#342345','#8B6893'),('#3A2240','#BF604F'),('#17254D','#328CA8'),('#143339','#307487')]
    from PIL.ImageColor import getrgb
    a,b=map(getrgb,colors[n]); im=Image.new('RGB',(240,360)); pen=ImageDraw.Draw(im)
    for j in range(360):
        p=j/360; pen.line((0,j,240,j),tuple(round(x*(1-p)+y*p) for x,y in zip(a,b)))
    pen=ImageDraw.Draw(im,'RGBA')
    pen.ellipse((-90,215,204,509),fill=(240,255,255,15)); pen.ellipse((75,-104,364,185),fill=(240,255,255,11))
    for i in range(2,-1,-1):
        x,y=57+8*i,133-9*i
        pen.rounded_rectangle([x,y,x+109,y+119],radius=12,fill=(*a,255),outline=(240,250,255,178),width=3)
    pen.polygon([(100,171),(100,212),(132,192)],fill=(240,250,255,245))
    for j in range(6):
        for y in (146,232): pen.rounded_rectangle([68+16*j,y,76+16*j,y+6],radius=1,fill=(232,255,255,173))
    buf=io.BytesIO(); im.save(buf,'JPEG',quality=85); return buf.getvalue()

def art(vid,width):
    k,v,s=serve_art(vid,width)
    if s==404 and vid in REFS:
        try: return 'tile',(tile(int(vid[:2],16)%8),'image/jpeg'),200
        except (ValueError,ImportError): pass
    return k,v,s

class Server(H.Handler):
    def handle(self):
        try: H.BaseHTTPRequestHandler.handle(self)
        except (ConnectionResetError,BrokenPipeError,TimeoutError,OSError): pass
    def log_message(self,fmt,*args):
        # Avoid logging search terms, image query strings and client identifiers.
        pass
    def _read_body(self):
        # Cache the request body: it may be read once to merge POST params, then
        # again by the Emby layer (authentication etc.).
        if getattr(self,'_body_cache',None) is not None: return self._body_cache
        try: n=int(self.headers.get('Content-Length') or 0)
        except Exception: n=0
        data=b''
        if n>0:
            try: data=self.rfile.read(min(n,1<<20))
            except Exception: pass
        self._body_cache=data
        return data
    def _handle(self):
        self._body_cache=None
        raw_body=b''; ct=''
        if self.command=='POST':
            raw_body=self._read_body()
            ct=str(self.headers.get('Content-Type') or '')
            text=raw_body[:400].decode('utf-8','ignore').strip()
            # Some TVBox forks send CMS params as an x-www-form-urlencoded body.
            parts=text.split('&')
            keys={p.split('=',1)[0] for p in parts if '=' in p}
            if (text and not text.startswith(('{','[')) and '\n' not in text
                    and re.fullmatch(r"[A-Za-z0-9_%=&+.\-]+",text)
                    and keys & {'ac','ids','id','wd','t','pg','page','keyword'}):
                sep='' if self.path.endswith(('?','&')) else ('&' if '?' in self.path else '?')
                self.path=self.path+sep+text
            elif text.startswith('{') and len(raw_body)<16384:
                # ...or as a JSON body: {"ac":"detail","ids":"..."}
                try:
                    obj=json.loads(raw_body.decode('utf-8','ignore'))
                    if isinstance(obj,dict) and set(map(str,obj)) & {'ac','ids','id','wd','t','pg','page','keyword'}:
                        add=U.urlencode({str(k):str(v) for k,v in obj.items() if isinstance(v,(str,int,float))})
                        sep='' if self.path.endswith(('?','&')) else ('&' if '?' in self.path else '?')
                        self.path=self.path+sep+add
                except (ValueError,TypeError):
                    pass
        path=U.unquote(U.urlsplit(self.path).path).rstrip('/')
        if path.startswith('/play.'):
            _q=U.urlsplit(self.path).query
            self.path='/play'+('?'+_q if _q else '')
            path='/play'
        if path=='/play':
            _pq=U.parse_qs(U.urlsplit(self.path).query)
            # Default: 302 straight to the 123-CDN link (fast, no Render proxy).
            # &s=1 keeps the old streamed-proxy mode as a fallback.
            if not _pq.get('s'):
                try: _up=_resolve_play((_pq.get('e') or [''])[0],(_pq.get('f') or [''])[0])
                except Exception: _up=''
                if _up.startswith('http'):
                    with LOCK:
                        REPORT['play_redirect']=REPORT.get('play_redirect',0)+1
                        _r=REPORT.setdefault('recent',[])
                        _r.append('PLAY 302 -> %s' % _up.split('?')[0][-34:])
                        del _r[:-14]
                    self.send_response(302)
                    self.send_header('Location',_up)
                    self.send_header('Content-Length','0')
                    self.send_header('Access-Control-Allow-Origin','*')
                    self.send_header('Cache-Control','no-store')
                    self.end_headers()
                    return
            _e=(_pq.get('e') or [''])[0]
            with LOCK:
                REPORT['play_reqs']=REPORT.get('play_reqs',0)+1
                REPORT['play_last']=time.strftime('%H:%M:%S')
                _r=REPORT.setdefault('recent',[])
                _r.append('PLAY e_len=%d pipe=%s f=%s' % (len(_e),'|' in _e,(_pq.get('f') or [''])[0][:6]))
                del _r[:-14]
        if path=='/api.php/provide/vod':
            _p=U.parse_qs(U.urlsplit(self.path).query)
            with LOCK:
                REPORT['cms_reqs']=REPORT.get('cms_reqs',0)+1
                if _p.get('ids') or _p.get('id'): REPORT['cms_detail']=REPORT.get('cms_detail',0)+1
                if self.command=='POST': REPORT['cms_post']=REPORT.get('cms_post',0)+1
                seen=REPORT.setdefault('recent',[])
                seen.append('%s %s ac=%s t=%s pg=%s%s%s body=%d %s' % (
                    self.command,path[-22:],(_p.get('ac') or [''])[0],(_p.get('t') or [''])[0],
                    (_p.get('pg') or [''])[0],' ids' if (_p.get('ids') or _p.get('id')) else '',
                    ' wd' if _p.get('wd') else '',len(raw_body),ct[:24].split(';')[0]))
                del seen[:-14]
        m=re.fullmatch(r'(?:/emby)?/Items/([^/]+)/Images/Primary(?:/0)?(?:\.jpg)?',path,re.I)
        key=path[8:] if path.startswith('/mh-art/') else (m.group(1) if m else '')
        vid=H._emby_item_id_parts(key)[1]
        if self.command in ('GET','HEAD') and (vid in CARDS or UID.fullmatch(vid)):
            self._t0=time.time()
            params=U.parse_qs(U.urlsplit(self.path).query)
            if vid not in CARDS and vid not in REFS and m:
                row=H._emby_vod_detail(vid)
                if row: posters([row],'{BASE}')
            width=H._to_int(H._first_ci(params,'maxWidth','width','w'),300)
            kind,res,status=art(vid,width)
            if status==200: self._send(res[0],res[1],max_age=0 if kind=='tile' else 86400)
            else: self._send(b'','image/jpeg',status=status)
            return
        super()._handle()
    def _send_json(self,data,status=200):
        if status>=400:
            with LOCK:
                _err=REPORT.setdefault('errors',[])
                _err.append('%s %s %s' % (status,U.urlsplit(self.path).path[-16:],str((data or {}).get('msg',''))[:70]))
                del _err[:-5]
        if isinstance(data,dict) and 'poster_hits' in data and 'vod_cache' in data:
            data.update(REPORT); data['cover_queue']=len(BUSY)
            data['tmdb_err']='lookup error' if data.get('tmdb_err') else ''
        super()._send_json(data,status)

ORIG_STREAM=None

class _CountWriter:
    def __init__(self,w): self.w=w; self.n=0
    def write(self,b):
        r=self.w.write(b); self.n+=len(b); return r
    def flush(self): return self.w.flush()
    def __getattr__(self,k): return getattr(self.w,k)

def _stream_spy(self,upstream_url,play_id):
    cw=_CountWriter(self.wfile); self.wfile=cw
    rng=(self.headers.get('Range') or '')[:24]
    ua=(self.headers.get('User-Agent') or '')[:22]
    with LOCK:
        REPORT['play_open']=REPORT.get('play_open',0)+1
    try: ORIG_STREAM(self,upstream_url,play_id)
    finally:
        self.wfile=cw.w
        with LOCK:
            REPORT['play_done']=REPORT.get('play_done',0)+1
            REPORT['play_bytes']=REPORT.get('play_bytes',0)+cw.n
            _r=REPORT.setdefault('recent',[])
            _r.append('PLAY end bytes=%d range=%s ua=%s' % (cw.n,rng,ua))
            del _r[:-14]


# ---------------------------------------------------------------------------
# 可播性预检（Playability probe）
#   目的：浏览器（<video>）只能放 mp4(ftyp)；mkv / 403 死链 / NoMedia 一律不可播。
#   _play_probe 对单个条目：PlaybackInfo -> DirectStreamUrl -> Range 取 64 字节 -> 认魔数。
#   结果缓存在 _PLAY（ok 6h，坏状态 15min 后自动重探，源恢复能自愈）。
#   列表请求时顺手给每个条目打 Playable = True/False，ok 排前、死的排后。
# ---------------------------------------------------------------------------
_PLAY = {}                 # vid -> (ts, state); state: ok|mkv|dead|none|err|other
_PLAY_LOCK = threading.RLock()
_PLAY_BUSY = set()
_PLAY_POOL = cf.ThreadPoolExecutor(3, thread_name_prefix='playchk')
_PLAY_UA = ('Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) '
            'AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1')
_PLAY_TTL = {'ok': 6 * 3600, 'mkv': 6 * 3600, 'dead': 900, 'none': 900, 'err': 300, 'other': 1800}
_PLAY_RANK = {'ok': 0, 'other': 1, 'err': 2, 'none': 3, 'dead': 4, 'mkv': 5, 'series': 6}


def _series_ep_probe_id(vid):
    """Series id（py 源 pyi:name:vid）→ 第一集 id pye:name:vid:0；取不到返回 ''"""
    try:
        if vid.startswith('pyi:') and vid.count(':') >= 2:
            p = vid.split(':')
            nm, enc = p[1], p[2]
            vod = H._py_detail(nm, H._py_vid_dec(enc))
            if vod:
                eps = H._emby_episodes_from_vod(vod)
                if eps:
                    return "pye:%s:%s:0" % (nm, enc)
    except Exception:
        pass
    return ''


def _play_probe(vid, base):
    """探测一个条目在浏览器里能不能播：ok=mp4(ftyp) / mkv=EBML / dead=4xx / none=无源 / err=异常"""
    try:
        d = H._emby_playback_info(vid, base)
        ms = (d or {}).get('MediaSources') or []
    except Exception:
        return 'err'
    if not ms:
        return 'none'
    url = str(ms[0].get('DirectStreamUrl') or '')
    if not url:
        return 'none'
    try:
        r = requests.get(url, headers={'Range': 'bytes=0-63', 'User-Agent': _PLAY_UA},
                         timeout=(8, 25), stream=True, allow_redirects=True)
        code = r.status_code
        head = b''
        if code in (200, 206):
            for chunk in r.iter_content(64):
                head = chunk[:64]
                break
        r.close()
    except Exception:
        return 'err'
    if code >= 400:
        return 'dead'
    if head[4:8] == b'ftyp' or head[:4] == b'ftyp':
        return 'ok'
    if head[:4] == b'\x1a\x45\xdf\xa3':
        return 'mkv'
    return 'other'


def _play_get(vid):
    with _PLAY_LOCK:
        hit = _PLAY.get(vid)
    if not hit:
        return None
    ts, st = hit
    if time.time() - ts > _PLAY_TTL.get(st, 600):
        return None
    return st


def _play_kick(vid, base):
    with _PLAY_LOCK:
        if vid in _PLAY_BUSY:
            return
        _PLAY_BUSY.add(vid)

    def run():
        try:
            st = _play_probe(vid, base)
            with _PLAY_LOCK:
                _PLAY[vid] = (time.time(), st)
                if len(_PLAY) > 20000:
                    for old in list(_PLAY)[:2000]:
                        _PLAY.pop(old, None)
        except Exception:
            pass
        finally:
            with _PLAY_LOCK:
                _PLAY_BUSY.discard(vid)

    try:
        _PLAY_POOL.submit(run)
    except Exception:
        with _PLAY_LOCK:
            _PLAY_BUSY.discard(vid)


_ORIG_EMBY_LIST = H._emby_list_items


def _merge_py_search(items, total, wd, limit):
    """全局搜索时把 3 个 py 源（椰子4K / 4K专区 / 臻彩4K）的搜索结果也并进来。
    原逻辑在「基础库上游死」时只搜免扫4K，所以之前搜索只能搜到一部分。"""
    names = list(getattr(H, '_PYV', {}) or {})
    if not names:
        return items, total
    seen = set(str(it.get('Id') or '') for it in items if isinstance(it, dict))
    out = list(items)
    n_each = max(10, min(int(limit or 30), 30))

    def one(name):
        try:
            return H._py_list_items('pyv:%s:0' % name, 0, n_each, wd)
        except Exception:
            return ([], 0)

    ex = cf.ThreadPoolExecutor(len(names), thread_name_prefix='pysearch')
    try:
        futs = [ex.submit(one, n) for n in names]
        cf.wait(futs, timeout=9)
        for f in futs:
            if not f.done():
                continue
            try:
                pitems, _pt = f.result()
            except Exception:
                continue
            for it in (pitems or []):
                if not isinstance(it, dict):
                    continue
                iid = str(it.get('Id') or '')
                if not iid or iid in seen:
                    continue
                seen.add(iid)
                out.append(it)
    except Exception:
        pass
    finally:
        try:
            ex.shutdown(wait=False)
        except Exception:
            pass
    if len(out) != len(items):
        total = max(int(total or 0), len(out))
    return out, total


_SEARCH_POOL = cf.ThreadPoolExecutor(16, thread_name_prefix='searchchk')


def _probe_one(vid, base):
    """探一个 vid 的可播性并写进 _PLAY 缓存（已有缓存则直接返回）。"""
    st = _play_get(vid)
    if st is not None:
        return st
    st = _play_probe(vid, base)
    with _PLAY_LOCK:
        _PLAY[vid] = (time.time(), st)
        if len(_PLAY) > 20000:
            for old in list(_PLAY)[:2000]:
                _PLAY.pop(old, None)
    return st


def _src_rank(iid):
    """候选来源优先级：免扫4K(数字id) > 4K专区 > 其它 py 源 > 基础库(snapshot)"""
    if iid.startswith('pyi:'):
        nm = iid.split(':')[1] if iid.count(':') >= 2 else ''
        return 1 if nm == 'k4zone' else 2
    if iid.isdigit():
        return 0
    return 3


def _search_annotate(items, base, budget=10.0):
    """搜索：并发预检（最多等 budget 秒），**不删任何结果**——全部保留，
    能播的 Playable=True（排前），其余标记为 False/未知（前端灰显）。"""
    if not isinstance(items, list) or not items:
        return items
    pend = {}
    for it in items:
        if not isinstance(it, dict):
            continue
        if str(it.get('Type') or '') == 'Series' or it.get('IsFolder'):
            continue                      # 剧集不做探活（太慢），直接由 _annotate_playable 标成播不了
        iid = str(it.get('Id') or '')
        if not iid or iid in pend:
            continue
        if _play_get(iid) is None:
            try:
                pend[iid] = _SEARCH_POOL.submit(_probe_one, iid, base)
            except Exception:
                pass
    if pend:
        try:
            cf.wait(list(pend.values()), timeout=budget)
        except Exception:
            pass
    return items


def _search_playable_only(items, base, wd='', budget=22.0, cap=60):
    """搜索专用：按「来源可靠度 + 名字相关度」挑前 cap 个候选 → 并发预检 → **只返回能播的（206+ftyp）**。
    超时/不能播的一律不返回。"""
    if not isinstance(items, list) or not items:
        return items
    q = str(wd or '').strip().lower()

    def rel(it):
        nm = str(it.get('Name') or '').lower()
        if not q:
            return 1
        if nm == q:
            return 0
        if q in nm:
            return 1
        return 2

    cands = [it for it in items if isinstance(it, dict) and it.get('Id')]
    cands.sort(key=lambda it: (_src_rank(str(it.get('Id') or '')), rel(it)))
    cands = cands[:cap]

    pend = {}
    for it in cands:
        iid = str(it.get('Id') or '')
        if not iid or iid in pend:
            continue
        if _play_get(iid) is None:
            try:
                pend[iid] = _SEARCH_POOL.submit(_probe_one, iid, base)
            except Exception:
                pass
    if pend:
        try:
            cf.wait(list(pend.values()), timeout=budget)
        except Exception:
            pass

    out = []
    seen = set()
    for it in cands:
        iid = str(it.get('Id') or '')
        if iid in seen:
            continue
        if _play_get(iid) == 'ok':
            seen.add(iid)
            it['Playable'] = True
            it['PlayableState'] = 'ok'
            out.append(it)
    return out


def _wait_playable(items, base, budget=8.0):
    """列表（非搜索）：给还没有预检结果的 Movie/Episode 并发探一遍，最多等 budget 秒。
    这样本次响应里就会带上确定的 Playable 状态（前端只显示 Playable=true 的）。"""
    if not isinstance(items, list) or not items:
        return items
    pend = {}
    for it in items:
        if not isinstance(it, dict):
            continue
        if it.get('IsFolder') or str(it.get('Type') or '') == 'Series':
            continue
        iid = str(it.get('Id') or '')
        if not iid or iid in pend:
            continue
        if _play_get(iid) is None:
            try:
                pend[iid] = _SEARCH_POOL.submit(_probe_one, iid, base)
            except Exception:
                pass
    if pend:
        try:
            cf.wait(list(pend.values()), timeout=budget)
        except Exception:
            pass
    return items


def list_items_playable(parent_id, start, limit, wd, base, extra=None):
    """包一层 _emby_list_items：
    - 全局搜索：并上 py 源结果 → 并发现场预检 → **只留可播的**（播不了的直接不返回）
    - 列表：给条目打 Playable 标记并按可播性排序"""
    items, total = _ORIG_EMBY_LIST(parent_id, start, limit, wd, base, extra)
    if wd and not parent_id and int(start or 0) == 0:
        try:
            items, total = _merge_py_search(items, total, wd, limit)
        except Exception:
            pass
        try:
            # 上游活时原逻辑不搜免扫4K（只有 <8 条才搜）；这里无论死活都补上，免扫4K 是主要可播来源
            if not H._dav_upstream_dead():
                oi, ot = H._okemby_list("", 0, max(10, min(int(limit or 30), 30)), wd)
                if oi:
                    items = list(oi) + list(items)
                    total = int(total or 0) + int(ot or 0)
        except Exception:
            pass
        try:
            items = _search_annotate(items, base)   # 只打标记、不删：搜索恢复正常数量，可播的排前
            total = max(int(total or 0), len(items))
        except Exception:
            pass
    else:
        try:
            items = _wait_playable(items, base)
        except Exception:
            pass
    try:
        items = _annotate_playable(items, base)
    except Exception:
        pass
    return items, total


def _annotate_playable(items, base):
    if not isinstance(items, list) or not items:
        return items
    out = []
    for it in items:
        if not isinstance(it, dict):
            out.append(it)
            continue
        iid = str(it.get('Id') or '')
        if not iid:
            out.append(it)
            continue
        if it.get('IsFolder') or str(it.get('Type') or '') == 'Series':
            it['Playable'] = False
            it['PlayableState'] = 'series'
            out.append(it)
            continue
        st = _play_get(iid)
        if st is None:
            _play_kick(iid, base)
        else:
            it['Playable'] = (st == 'ok')
            it['PlayableState'] = st
        out.append(it)
    out.sort(key=lambda x: _PLAY_RANK.get(str(x.get('PlayableState') or ''), 2) if isinstance(x, dict) else 2)
    return out


def activate():
    global ORIG_RESOLVE,ORIG_STREAM
    ORIG_STREAM=H.Handler._stream_proxy
    H.Handler._stream_proxy=_stream_spy
    ORIG_RESOLVE=H.resolve_play
    H.resolve_play=_resolve_play
    H.get_classes=classes
    H._load_baked_posters=boot
    H._douban_peek=peek
    H._warm_posters_async=schedule
    H._with_poster=posters
    H._reposter=lambda rows,base: rows
    H._fetch_image=image
    H._emby_pic_tag=tag
    H._emby_views=views
    H._emby_image=emby
    H.handle_vod=vod
    H.Handler=Server
    # Do not queue hundreds of unrelated images or metadata while a phone scrolls.
    H._prefetch_next=lambda qs: None
    H._emby_warm_covers=lambda rows: None
    global _ORIG_EMBY_LIST
    _ORIG_EMBY_LIST = H._emby_list_items
    H._emby_list_items = list_items_playable
    H._keep_warm_bg=lambda: None
    H._warm_loop=lambda: None
    H._get_tmdb_pool=lambda: TMDB

TMDB=cf.ThreadPoolExecutor(4,thread_name_prefix='lookup')
if __name__=='__main__':
    activate()
    H.main()

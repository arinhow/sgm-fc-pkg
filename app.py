'''
Function:
    A modern web-based music search / download / player powered by musicdl.

    The hard, slow part of musicdl is search: for every track it resolves the real
    audio URL (network round-trips), which is why a naive blocking call feels frozen.
    This server never blocks on that. It drives musicdl's per-result `_search` itself,
    watches the shared result list grow, and streams every track to the browser the
    instant it is resolved (Server-Sent Events). A per-source watchdog abandons any
    source that hangs, so one stuck platform can never freeze the whole UI.

Author:
    Built on top of CharlesPikachu/musicdl.
'''
import os
import re
import time
import uuid
import json
import queue
import inspect
import hashlib
import threading
import requests
from types import SimpleNamespace
from flask import Flask, request, Response, jsonify, send_from_directory, stream_with_context

from musicdl import musicdl


# ---------------------------------------------------------------------------
# configuration
# ---------------------------------------------------------------------------
HERE = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(HERE, 'static')
DATA_DIR = os.environ.get('DATA_DIR') or ('/tmp/musicdl' if os.path.isdir('/tmp') else HERE)
try:
    os.makedirs(DATA_DIR, exist_ok=True)
except Exception:
    pass
DOWNLOAD_DIR = os.path.join(DATA_DIR, 'downloads')
os.makedirs(DOWNLOAD_DIR, exist_ok=True)

# All sources we expose. All four are enabled by default; each can be toggled in the UI.
SUPPORTED_SOURCES = {
    'MiguMusicClient':    {'label': '咪咕音乐', 'short': 'Migu',    'default': True},
    'NeteaseMusicClient': {'label': '网易云音乐', 'short': 'Netease', 'default': True},
    'KuwoMusicClient':    {'label': '酷我音乐', 'short': 'Kuwo',    'default': True},
    'QQMusicClient':      {'label': 'QQ音乐',   'short': 'QQ',      'default': True},
}
SOURCE_ORDER = ['MiguMusicClient', 'NeteaseMusicClient', 'KuwoMusicClient', 'QQMusicClient']

SEARCH_SIZE_PER_SOURCE = 8       # how many tracks to try to resolve per source
PER_SOURCE_TIMEOUT = 35          # seconds before a hanging source is abandoned
RESULT_EXT_TO_MIME = {
    'mp3': 'audio/mpeg', 'flac': 'audio/flac', 'wav': 'audio/wav',
    'm4a': 'audio/mp4', 'aac': 'audio/aac', 'ape': 'audio/x-ape', 'ogg': 'audio/ogg',
}


# ---------------------------------------------------------------------------
# musicdl client manager (one MusicClient, lazily built, holds all sources)
# ---------------------------------------------------------------------------
class ClientManager:
    def __init__(self):
        self._lock = threading.Lock()
        self._mc = None

    def _build(self):
        cfg = {s: {'search_size_per_source': SEARCH_SIZE_PER_SOURCE, 'disable_print': True}
               for s in SUPPORTED_SOURCES}
        return musicdl.MusicClient(music_sources=list(SUPPORTED_SOURCES.keys()),
                                   init_music_clients_cfg=cfg)

    def client(self, source):
        with self._lock:
            if self._mc is None:
                self._mc = self._build()
        return self._mc.music_clients[source]


MANAGER = ClientManager()


# ---------------------------------------------------------------------------
# in-memory registry: token -> resolved track (so play/download need no re-search)
# ---------------------------------------------------------------------------
class TrackRegistry:
    def __init__(self):
        self._lock = threading.Lock()
        self._tracks = {}

    def add(self, song_info, source):
        token = uuid.uuid4().hex[:16]
        client = MANAGER.client(source)
        headers = dict(getattr(client, 'default_download_headers', {}) or {})
        headers.update(dict(getattr(song_info, 'default_download_headers', {}) or {}))
        cookies = dict(getattr(client, 'default_download_cookies', {}) or {})
        cookies.update(dict(getattr(song_info, 'default_download_cookies', {}) or {}))
        with self._lock:
            self._tracks[token] = {
                'song_info': song_info,
                'source': source,
                'headers': headers,
                'cookies': cookies,
            }
        return token

    def get(self, token):
        with self._lock:
            return self._tracks.get(token)


REGISTRY = TrackRegistry()


class _NullProgress:
    '''A no-op stand-in for rich.Progress so we can call musicdl's `_search`
    without rendering anything to a terminal.'''
    def add_task(self, *a, **k): return 0
    def update(self, *a, **k): pass
    def advance(self, *a, **k): pass
    def __getattr__(self, _): return lambda *a, **k: None


def _track_payload(song_info, token):
    '''Serialize a SongInfo into the minimal JSON the frontend needs.'''
    def s(v):
        return '' if v is None else str(v)
    ext = s(song_info.ext).lower().lstrip('.')
    return {
        'token': token,
        'fav_id': _fav_id(song_info),
        'source': SUPPORTED_SOURCES.get(s(song_info.source), {}).get('short', s(song_info.source)),
        'source_label': SUPPORTED_SOURCES.get(s(song_info.source), {}).get('label', s(song_info.source)),
        'song_name': s(song_info.song_name) or '未知曲目',
        'singers': s(song_info.singers) or '未知艺人',
        'album': s(song_info.album),
        'ext': ext,
        'file_size': s(song_info.file_size),
        'duration': s(song_info.duration),
        'cover_url': s(song_info.cover_url),
        'has_lyric': bool(getattr(song_info, 'lyric', None)),
        'lossless': ext in {'flac', 'wav', 'ape', 'alac'},
    }


# ---------------------------------------------------------------------------
# streaming search: drive musicdl per result, emit each track as it resolves
# ---------------------------------------------------------------------------
def search_stream(keyword, sources):
    '''Generator yielding SSE messages. Every source runs concurrently; each
    resolved track is pushed the moment musicdl appends it to its result list.'''
    out = queue.Queue()
    seen_identifiers = set()
    seen_lock = threading.Lock()
    active = {'n': 0}

    def emit(event, data):
        out.put(f'event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n')

    def run_source(source):
        try:
            client = MANAGER.client(source)
            progress = _NullProgress()
            try:
                search_urls = client._constructsearchurls(keyword=keyword, rule={}, request_overrides={})
            except Exception as err:
                emit('source_error', {'source': source, 'message': str(err)})
                return
            buckets = [[] for _ in search_urls]
            threads = []
            for i, url in enumerate(search_urls):
                t = threading.Thread(
                    target=_safe_search,
                    args=(client, keyword, url, buckets[i], progress),
                    daemon=True,
                )
                t.start()
                threads.append(t)

            deadline = time.time() + PER_SOURCE_TIMEOUT
            cursors = [0] * len(buckets)
            count = 0
            while True:
                drained = _drain(buckets, cursors, source, seen_identifiers, seen_lock, emit)
                count += drained
                alive = any(t.is_alive() for t in threads)
                if not alive or time.time() > deadline:
                    break
                time.sleep(0.12)
            # final flush of anything that landed at the very end
            count += _drain(buckets, cursors, source, seen_identifiers, seen_lock, emit)
            timed_out = any(t.is_alive() for t in threads)
            emit('source_done', {'source': source, 'count': count, 'timed_out': timed_out})
        except Exception as err:
            emit('source_error', {'source': source, 'message': str(err)})
        finally:
            with seen_lock:
                active['n'] -= 1
                if active['n'] == 0:
                    out.put(None)  # sentinel: all sources finished

    valid = [s for s in SOURCE_ORDER if s in sources]
    if not valid:
        yield 'event: done\ndata: {"count": 0}\n\n'
        return

    active['n'] = len(valid)
    for source in valid:
        emit('source_start', {'source': source,
                              'label': SUPPORTED_SOURCES[source]['label']})
        threading.Thread(target=run_source, args=(source,), daemon=True).start()

    total = 0
    while True:
        msg = out.get()
        if msg is None:
            break
        if msg.startswith('event: result'):
            total += 1
        yield msg
    yield f'event: done\ndata: {{"count": {total}}}\n\n'


def _safe_search(client, keyword, url, bucket, progress):
    kwargs = dict(keyword=keyword, search_url=url, request_overrides={},
                  song_infos=bucket, progress=progress)
    # musicdl >= 2.13 dropped the `progress_id` argument; keep both versions working.
    try:
        if 'progress_id' in inspect.signature(client._search).parameters:
            kwargs['progress_id'] = 0
    except (TypeError, ValueError):
        pass
    try:
        client._search(**kwargs)
    except Exception:
        pass


def _drain(buckets, cursors, source, seen, lock, emit):
    '''Emit every newly-appeared track across all page buckets; dedup by id.'''
    emitted = 0
    for i, bucket in enumerate(buckets):
        while cursors[i] < len(bucket):
            song_info = bucket[cursors[i]]
            cursors[i] += 1
            try:
                ident = str(getattr(song_info, 'identifier', None))
                with lock:
                    if ident in seen:
                        continue
                    seen.add(ident)
                token = REGISTRY.add(song_info, source)
                emit('result', _track_payload(song_info, token))
                emitted += 1
            except Exception:
                continue
    return emitted


# ---------------------------------------------------------------------------
# downloads: chunked, with live progress, using the musicdl-resolved URL
# ---------------------------------------------------------------------------
DOWNLOADS = {}
DL_LOCK = threading.Lock()


def _safe_name(name):
    name = re.sub(r'[\\/:*?"<>|]', '_', name or 'track').strip()
    return name[:120] or 'track'


def run_download(download_id, token):
    entry = REGISTRY.get(token)
    if not entry:
        _set_dl(download_id, status='error', message='曲目已过期，请重新搜索')
        return
    song = entry['song_info']
    url = getattr(song, 'download_url', None)
    if not isinstance(url, str) or not url.startswith('http'):
        _set_dl(download_id, status='error', message='该曲目没有可用的下载地址')
        return

    source = entry['source']
    sub = os.path.join(DOWNLOAD_DIR, SUPPORTED_SOURCES.get(source, {}).get('short', source))
    os.makedirs(sub, exist_ok=True)
    ext = (str(song.ext) or 'mp3').lstrip('.')
    fname = f"{_safe_name(str(song.song_name))} - {_safe_name(str(song.singers))}.{ext}"
    path = os.path.join(sub, fname)

    try:
        with requests.get(url, headers=entry['headers'], cookies=entry['cookies'],
                          stream=True, timeout=(10, 30), verify=False) as resp:
            resp.raise_for_status()
            total = int(float(resp.headers.get('Content-Length', 0) or 0))
            if total <= 0:
                total = int(getattr(song, 'file_size_bytes', 0) or 0)
            _set_dl(download_id, status='downloading', total=total, downloaded=0,
                    name=fname, path=path)
            done = 0
            last = time.time()
            last_bytes = 0
            tmp = path + '.part'
            with open(tmp, 'wb') as fp:
                for chunk in resp.iter_content(chunk_size=256 * 1024):
                    if not chunk:
                        continue
                    fp.write(chunk)
                    done += len(chunk)
                    now = time.time()
                    if now - last >= 0.25:
                        speed = (done - last_bytes) / (now - last)
                        _set_dl(download_id, downloaded=done, total=total, speed=speed)
                        last, last_bytes = now, done
            os.replace(tmp, path)
            _set_dl(download_id, status='done', downloaded=done,
                    total=total or done, speed=0, name=fname, path=path)
    except Exception as err:
        _set_dl(download_id, status='error', message=str(err))


def _set_dl(download_id, **fields):
    with DL_LOCK:
        rec = DOWNLOADS.setdefault(download_id, {})
        rec.update(fields)
        rec['updated'] = time.time()


def _get_dl(download_id):
    with DL_LOCK:
        return dict(DOWNLOADS.get(download_id, {}))


# ---------------------------------------------------------------------------
# favorites: persisted to favorites.json, playable again after a restart
# ---------------------------------------------------------------------------
FAV_FILE = os.path.join(DATA_DIR, 'favorites.json')
FAV_LOCK = threading.RLock()


def _load_favorites():
    try:
        with open(FAV_FILE, 'r', encoding='utf-8') as fp:
            data = json.load(fp)
        return {k: v for k, v in data.items() if isinstance(v, dict)}
    except FileNotFoundError:
        return {}
    except Exception:
        return {}


FAVORITES = _load_favorites()


def _save_favorites():
    with FAV_LOCK:
        tmp = FAV_FILE + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as fp:
            json.dump(FAVORITES, fp, ensure_ascii=False, indent=1)
        os.replace(tmp, FAV_FILE)


def _fav_id(song_info):
    '''Stable id for a track: same source + same title + same artists = same favourite.'''
    raw = '|'.join(str(getattr(song_info, k, '') or '') for k in ('source', 'song_name', 'singers'))
    return hashlib.md5(raw.encode('utf-8')).hexdigest()[:12]


def _fav_public(rec):
    keys = ('id', 'song_name', 'singers', 'album', 'source', 'source_label',
            'ext', 'duration', 'file_size', 'cover_url', 'created')
    return {k: rec.get(k, '') for k in keys}


def _fav_to_song(rec):
    '''Rebuild something shaped like musicdl's SongInfo from a stored favourite.'''
    song = SimpleNamespace()
    song.source = rec.get('source', '')
    song.song_name = rec.get('song_name', '')
    song.singers = rec.get('singers', '')
    song.album = rec.get('album', '')
    song.ext = rec.get('ext', 'mp3')
    song.duration = rec.get('duration', '')
    song.file_size = rec.get('file_size', '')
    song.file_size_bytes = int(rec.get('file_size_bytes') or 0)
    song.cover_url = rec.get('cover_url', '')
    song.download_url = rec.get('download_url', '')
    song.lyric = rec.get('lyric', '')
    song.identifier = rec.get('id', '')
    song.default_download_headers = dict(rec.get('headers') or {})
    song.default_download_cookies = dict(rec.get('cookies') or {})
    return song


def _norm_name(text):
    return re.sub(r'[\s\-_()（）\[\]【】·.,，。!！?？\'"、]+', '', str(text or '')).lower()


def _fav_url_ok(rec):
    '''A stored direct url goes stale after a while; check it before handing it out.'''
    url = rec.get('download_url')
    if not isinstance(url, str) or not url.startswith('http'):
        return False
    try:
        resp = requests.get(url, headers=rec.get('headers') or {}, cookies=rec.get('cookies') or {},
                            stream=True, timeout=(5, 8), verify=False)
        ok = resp.status_code in (200, 206)
        resp.close()
        return ok
    except Exception:
        return False


def _fav_reresolve(rec, timeout=45):
    '''Search the same source again to get a fresh direct url for a favourite.'''
    box = {}

    def work():
        try:
            client = MANAGER.client(rec['source'])
            keyword = f"{rec.get('song_name', '')} {rec.get('singers', '')}".strip()
            infos = client.search(keyword=keyword) or []
            target_name = _norm_name(rec.get('song_name'))
            target_singer = _norm_name(rec.get('singers'))
            best, best_score = None, -1
            for info in infos:
                url = getattr(info, 'download_url', None)
                if not isinstance(url, str) or not url.startswith('http'):
                    continue
                score = 0
                name = _norm_name(getattr(info, 'song_name', ''))
                if name and name == target_name:
                    score += 4
                elif target_name and target_name in name:
                    score += 1
                singer = _norm_name(getattr(info, 'singers', ''))
                if target_singer and singer and (target_singer in singer or singer in target_singer):
                    score += 2
                if score > best_score:
                    best, best_score = info, score
            if best is None:
                box['err'] = '没有找到可播放的版本'
            else:
                box['info'] = best
        except Exception as err:
            box['err'] = str(err)

    th = threading.Thread(target=work, daemon=True)
    th.start()
    th.join(timeout)
    if 'info' not in box:
        return None, box.get('err') or '解析超时，请稍后再试'

    info = box['info']
    client = MANAGER.client(rec['source'])
    headers = dict(getattr(client, 'default_download_headers', {}) or {})
    headers.update(dict(getattr(info, 'default_download_headers', {}) or {}))
    cookies = dict(getattr(client, 'default_download_cookies', {}) or {})
    cookies.update(dict(getattr(info, 'default_download_cookies', {}) or {}))
    with FAV_LOCK:
        cur = FAVORITES.get(rec['id'])
        if cur is not None:
            cur.update({
                'download_url': info.download_url,
                'headers': headers,
                'cookies': cookies,
                'lyric': str(getattr(info, 'lyric', '') or cur.get('lyric', '') or ''),
                'ext': (str(getattr(info, 'ext', '') or 'mp3')).lstrip('.'),
                'duration': getattr(info, 'duration', '') or cur.get('duration', ''),
                'file_size': getattr(info, 'file_size', '') or cur.get('file_size', ''),
                'file_size_bytes': int(getattr(info, 'file_size_bytes', 0) or 0),
            })
            if not cur.get('cover_url'):
                cur['cover_url'] = getattr(info, 'cover_url', '') or ''
            _save_favorites()
    return _fav_to_song(cur if cur is not None else rec), None


# ---------------------------------------------------------------------------
# Flask app + routes
# ---------------------------------------------------------------------------
app = Flask(__name__, static_folder=None)
requests.packages.urllib3.disable_warnings()


# ---------------------------------------------------------------------------
# CORS: allow other local pages (e.g. an alternative player UI opened from
# file://) to call this service directly.
# ---------------------------------------------------------------------------
@app.after_request
def add_cors_headers(resp):
    resp.headers['Access-Control-Allow-Origin'] = '*'
    resp.headers['Access-Control-Allow-Methods'] = 'GET, POST, DELETE, OPTIONS'
    resp.headers['Access-Control-Allow-Headers'] = 'Content-Type, Range'
    resp.headers['Access-Control-Expose-Headers'] = 'Content-Length, Content-Range, Accept-Ranges'
    return resp


@app.route('/api/ping')
def api_ping():
    return jsonify({'ok': True, 'service': 'musicdl-web'})


@app.route('/api/health')
def api_health():
    return jsonify({'ok': True, 'sources': SOURCE_ORDER,
                    'defaults': [s for s in SOURCE_ORDER if SUPPORTED_SOURCES[s]['default']]})


@app.route('/')
def index():
    return send_from_directory(STATIC_DIR, 'index.html')


@app.route('/static/<path:fname>')
def static_files(fname):
    return send_from_directory(STATIC_DIR, fname)


@app.route('/api/sources')
def api_sources():
    return jsonify([
        {'id': sid, 'label': SUPPORTED_SOURCES[sid]['label'],
         'short': SUPPORTED_SOURCES[sid]['short'], 'default': SUPPORTED_SOURCES[sid]['default']}
        for sid in SOURCE_ORDER
    ])


@app.route('/api/search')
def api_search():
    keyword = (request.args.get('q') or '').strip()
    raw_sources = (request.args.get('sources') or '').strip()
    sources = [s for s in raw_sources.split(',') if s in SUPPORTED_SOURCES]
    if not sources:
        sources = [s for s in SOURCE_ORDER if SUPPORTED_SOURCES[s]['default']]
    if not keyword:
        return jsonify({'error': '请输入搜索关键词'}), 400

    @stream_with_context
    def generate():
        yield 'retry: 10000\n\n'
        for msg in search_stream(keyword, sources):
            yield msg

    return Response(generate(), mimetype='text/event-stream',
                    headers={'Cache-Control': 'no-cache', 'X-Accel-Buffering': 'no'})


@app.route('/api/stream/<token>')
def api_stream(token):
    '''Proxy the upstream audio with Range support so <audio> can seek.'''
    entry = REGISTRY.get(token)
    if not entry:
        return 'expired', 404
    song = entry['song_info']
    url = getattr(song, 'download_url', None)
    if not isinstance(url, str) or not url.startswith('http'):
        return 'no audio url', 404

    upstream_headers = dict(entry['headers'])
    range_header = request.headers.get('Range')
    if range_header:
        upstream_headers['Range'] = range_header

    try:
        up = requests.get(url, headers=upstream_headers, cookies=entry['cookies'],
                          stream=True, timeout=(10, 30), verify=False)
    except Exception as err:
        return f'upstream error: {err}', 502

    ext = (str(song.ext) or 'mp3').lstrip('.').lower()
    resp_headers = {
        'Content-Type': RESULT_EXT_TO_MIME.get(ext, 'application/octet-stream'),
        'Accept-Ranges': 'bytes',
        'Cache-Control': 'no-cache',
    }
    for h in ('Content-Length', 'Content-Range'):
        if h in up.headers:
            resp_headers[h] = up.headers[h]

    def generate():
        try:
            for chunk in up.iter_content(chunk_size=64 * 1024):
                if chunk:
                    yield chunk
        finally:
            up.close()

    return Response(stream_with_context(generate()), status=up.status_code,
                    headers=resp_headers)


@app.route('/api/cover/<token>')
def api_cover(token):
    '''Proxy cover art (some hosts block hotlinking / need referer).'''
    entry = REGISTRY.get(token)
    if not entry:
        return '', 404
    url = getattr(entry['song_info'], 'cover_url', None)
    if not isinstance(url, str) or not url.startswith('http'):
        return '', 404
    try:
        up = requests.get(url, headers={'User-Agent': entry['headers'].get('User-Agent', 'Mozilla/5.0')},
                          timeout=(10, 20), verify=False)
        return Response(up.content, status=up.status_code,
                        headers={'Content-Type': up.headers.get('Content-Type', 'image/jpeg'),
                                 'Cache-Control': 'public, max-age=86400'})
    except Exception:
        return '', 502


@app.route('/api/lyric/<token>')
def api_lyric(token):
    entry = REGISTRY.get(token)
    if not entry:
        return jsonify({'lyric': ''})
    return jsonify({'lyric': getattr(entry['song_info'], 'lyric', '') or ''})


@app.route('/api/download', methods=['POST'])
def api_download():
    data = request.get_json(force=True, silent=True) or {}
    token = data.get('token')
    entry = REGISTRY.get(token)
    if not entry:
        return jsonify({'error': '曲目已过期，请重新搜索'}), 404
    download_id = uuid.uuid4().hex[:16]
    _set_dl(download_id, status='starting', downloaded=0, total=0,
            name=str(entry['song_info'].song_name))
    threading.Thread(target=run_download, args=(download_id, token), daemon=True).start()
    return jsonify({'download_id': download_id})


@app.route('/api/download/<download_id>/progress')
def api_download_progress(download_id):
    @stream_with_context
    def generate():
        yield 'retry: 10000\n\n'
        while True:
            rec = _get_dl(download_id)
            if not rec:
                yield 'event: error\ndata: {"message":"unknown download"}\n\n'
                return
            yield f'event: progress\ndata: {json.dumps(rec, ensure_ascii=False)}\n\n'
            if rec.get('status') in ('done', 'error'):
                return
            time.sleep(0.3)

    return Response(generate(), mimetype='text/event-stream',
                    headers={'Cache-Control': 'no-cache', 'X-Accel-Buffering': 'no'})


@app.route('/api/file/<download_id>')
def api_file(download_id):
    rec = _get_dl(download_id)
    if not rec or rec.get('status') != 'done' or not rec.get('path'):
        return 'not ready', 404
    path = rec['path']
    return send_from_directory(os.path.dirname(path), os.path.basename(path), as_attachment=True)


# ---------------------------------------------------------------------------
# favorites api
# ---------------------------------------------------------------------------
@app.route('/api/favorites', methods=['GET', 'POST'])
def api_favorites():
    if request.method == 'GET':
        with FAV_LOCK:
            items = [_fav_public(v) for v in FAVORITES.values()]
        items.sort(key=lambda x: x.get('created') or 0, reverse=True)
        return jsonify({'items': items, 'count': len(items)})

    data = request.get_json(force=True, silent=True) or {}
    entry = REGISTRY.get(data.get('token'))
    if not entry:
        return jsonify({'error': '曲目已过期，请重新搜索'}), 404
    song = entry['song_info']
    fid = _fav_id(song)
    with FAV_LOCK:
        if fid in FAVORITES:
            return jsonify({'ok': True, 'exists': True, 'id': fid, 'count': len(FAVORITES)})
        rec = {
            'id': fid,
            'song_name': str(getattr(song, 'song_name', '') or ''),
            'singers': str(getattr(song, 'singers', '') or ''),
            'album': str(getattr(song, 'album', '') or ''),
            'source': str(getattr(song, 'source', '') or ''),
            'source_label': SUPPORTED_SOURCES.get(str(getattr(song, 'source', '')), {}).get('label', ''),
            'ext': (str(getattr(song, 'ext', '') or 'mp3')).lstrip('.'),
            'duration': str(getattr(song, 'duration', '') or ''),
            'file_size': str(getattr(song, 'file_size', '') or ''),
            'file_size_bytes': int(getattr(song, 'file_size_bytes', 0) or 0),
            'cover_url': str(getattr(song, 'cover_url', '') or ''),
            'download_url': str(getattr(song, 'download_url', '') or ''),
            'lyric': str(getattr(song, 'lyric', '') or ''),
            'headers': dict(entry.get('headers') or {}),
            'cookies': dict(entry.get('cookies') or {}),
            'created': int(time.time()),
        }
        FAVORITES[fid] = rec
        _save_favorites()
    return jsonify({'ok': True, 'id': fid, 'item': _fav_public(rec), 'count': len(FAVORITES)})


@app.route('/api/favorites/<fav_id>', methods=['DELETE'])
def api_favorite_delete(fav_id):
    with FAV_LOCK:
        existed = FAVORITES.pop(fav_id, None) is not None
        if existed:
            _save_favorites()
        count = len(FAVORITES)
    return jsonify({'ok': True, 'removed': existed, 'count': count})


@app.route('/api/favorites/<fav_id>/play', methods=['POST'])
def api_favorite_play(fav_id):
    '''Return a fresh registry token for a favourite, re-resolving a stale url if needed.'''
    with FAV_LOCK:
        rec = dict(FAVORITES.get(fav_id) or {})
    if not rec:
        return jsonify({'error': '收藏项不存在'}), 404

    song = None
    if _fav_url_ok(rec):
        song = _fav_to_song(rec)
    else:
        song, err = _fav_reresolve(rec)
        if song is None:
            return jsonify({'error': err or '该曲目暂时无法播放'}), 502

    token = REGISTRY.add(song, rec['source'])
    payload = _track_payload(song, token)
    payload['fav_id'] = rec['id']
    return jsonify({'token': token, 'track': payload})


@app.route('/api/favorites/<fav_id>/cover')
def api_favorite_cover(fav_id):
    with FAV_LOCK:
        rec = dict(FAVORITES.get(fav_id) or {})
    url = rec.get('cover_url')
    if not isinstance(url, str) or not url.startswith('http'):
        return '', 404
    try:
        up = requests.get(url, headers=rec.get('headers') or {'User-Agent': 'Mozilla/5.0'},
                          timeout=(10, 20), verify=False)
        return Response(up.content, status=up.status_code,
                        headers={'Content-Type': up.headers.get('Content-Type', 'image/jpeg'),
                                 'Cache-Control': 'public, max-age=86400'})
    except Exception:
        return '', 502


# ---------------------------------------------------------------------------
# charts ("本周最热" / "新歌快递"): built by quick multi-source searches,
# aggregated and cached so the home page loads instantly.
# ---------------------------------------------------------------------------
from concurrent.futures import ThreadPoolExecutor

CHART_KEYWORDS = {
    'hot': ['跳楼机', '若月亮没来', '春不晚', '你画我猜', '大展鸿图',
            '苹果香', '罗刹海市', '可能', '晚风心里吹', '追光的人'],
    'new': ['小美满', '离别开出花', '我期待的不是雪', '半生雪',
            '若把你', '悬溺', '落日与晚风', '一路生花'],
}
CHART_TTL = 1800            # seconds a built chart stays fresh
CHART_SEARCH_SOURCES = ['MiguMusicClient', 'KuwoMusicClient']
CHART_CACHE = {}
CHART_BUILDING = set()
CHART_LOCK = threading.Lock()
_ENCRYPTED_EXT = {'mflac', 'mgg', 'mmp4', 'm4a_enc'}


def _quick_search(keyword, sources, size=2, timeout=12):
    '''Blocking mini search: a couple of tracks per source, hard time limit.'''
    found = []
    for source in sources:
        try:
            client = MANAGER.client(source)
            progress = _NullProgress()
            try:
                urls = client._constructsearchurls(keyword=keyword, rule={}, request_overrides={})
            except Exception:
                continue
            urls = list(urls)[:2]
            buckets = [[] for _ in urls]
            threads = []
            for i, url in enumerate(urls):
                t = threading.Thread(target=_safe_search,
                                     args=(client, keyword, url, buckets[i], progress),
                                     daemon=True)
                t.start()
                threads.append(t)
            deadline = time.time() + timeout
            while time.time() < deadline and any(t.is_alive() for t in threads):
                if sum(len(b) for b in buckets) >= size:
                    break
                time.sleep(0.1)
            for bucket in buckets:
                for song_info in bucket:
                    found.append((song_info, source))
        except Exception:
            continue
    return found


def _chart_key(song_info):
    '''Collapse variants of the same song: "小美满（电影版）" and "小美满" share a key.
    Only the base title matters, so DJ / live / 伴奏 versions collapse into one entry.'''
    name = str(getattr(song_info, 'song_name', '') or '').strip()
    base = re.split(r'[（(\[【]', name)[0].strip().lower()
    return base or name.lower()


def _chart_score(song_info, platforms, exact):
    ext = str(getattr(song_info, 'ext', '') or '').lower().lstrip('.')
    try:
        size = int(getattr(song_info, 'file_size_bytes', 0) or 0)
    except (TypeError, ValueError):
        size = 0
    return (exact, ext in {'flac', 'wav', 'ape', 'alac'}, platforms, size)


def _build_chart(kind):
    keywords = CHART_KEYWORDS.get(kind) or CHART_KEYWORDS['hot']
    raw = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(_quick_search, kw, CHART_SEARCH_SOURCES, 2, 12) for kw in keywords]
        for fut in futures:
            try:
                raw.extend(fut.result(timeout=25))
            except Exception:
                continue

    merged, order = {}, []
    for song_info, source in raw:
        title = str(getattr(song_info, 'song_name', '') or '').strip()
        if not title:
            continue
        # drop audiobook / podcast episodes that match a song title
        if len(title) > 14 or ('第' in title and ('集' in title or '章' in title)):
            continue
        if str(getattr(song_info, 'ext', '') or '').lower().lstrip('.') in _ENCRYPTED_EXT:
            continue
        base = re.split(r'[（(\[【]', title)[0].strip()
        exact = 1 if title == base else 0
        key = _chart_key(song_info)
        rec = merged.get(key)
        if rec is None:
            merged[key] = {'song_info': song_info, 'sources': {source}, 'exact': exact}
            order.append(key)
            continue
        rec['sources'].add(source)
        # keep the best variant: original title first, then lossless, then coverage
        if _chart_score(song_info, len(rec['sources']), exact) > \
                _chart_score(rec['song_info'], len(rec['sources']), rec['exact']):
            rec['song_info'] = song_info
            rec['exact'] = exact

    items = []
    for key in order:
        rec = merged[key]
        song_info = rec['song_info']
        token = REGISTRY.add(song_info, sorted(rec['sources'])[0])
        payload = _track_payload(song_info, token)
        payload['platforms'] = len(rec['sources'])
        payload['platform_labels'] = [SUPPORTED_SOURCES[s]['short'] for s in sorted(rec['sources'])]
        items.append(payload)

    items.sort(key=lambda it: (-it['platforms'], it['song_name']))
    return items[:14]


def _warm_charts():
    time.sleep(8)
    for kind in CHART_KEYWORDS:
        try:
            _chart_for(kind)
        except Exception:
            pass


def _chart_for(kind):
    with CHART_LOCK:
        rec = CHART_CACHE.get(kind)
        if rec and time.time() - rec['ts'] < CHART_TTL:
            return rec['items'], True
        if kind in CHART_BUILDING:
            return None, False
        CHART_BUILDING.add(kind)
    try:
        items = _build_chart(kind)
        if items:   # never cache an empty build, retry on the next request
            with CHART_LOCK:
                CHART_CACHE[kind] = {'ts': time.time(), 'items': items}
        return items, False
    finally:
        with CHART_LOCK:
            CHART_BUILDING.discard(kind)


@app.route('/api/chart')
def api_chart():
    kind = request.args.get('kind', 'hot')
    if kind not in CHART_KEYWORDS:
        kind = 'hot'
    if request.args.get('refresh') == '1':
        with CHART_LOCK:
            CHART_CACHE.pop(kind, None)
    items, cached = _chart_for(kind)
    if items is None:
        return jsonify({'kind': kind, 'items': [], 'building': True})
    return jsonify({'kind': kind, 'items': items, 'building': False,
                    'cached': cached,
                    'ts': int(CHART_CACHE.get(kind, {}).get('ts', time.time()))})


handler = app   # 函数计算 Web 函数（WSGI）入口

try:
    threading.Thread(target=_warm_charts, daemon=True).start()
except Exception:
    pass


if __name__ == '__main__':
    port = int(os.environ.get('FC_SERVER_PORT') or os.environ.get('PORT') or 5000)
    host = os.environ.get('HOST', '0.0.0.0')   # 0.0.0.0 so the phone can reach it over Wi-Fi
    print(f'\n  🎵  Music player running at  http://127.0.0.1:{port}  (LAN: http://<本机IP>:{port})\n')
    threading.Thread(target=_warm_charts, daemon=True).start()
    app.run(host=host, port=port, threaded=True, debug=False)


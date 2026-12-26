#!/usr/bin/env python3
"""End-to-end checks against a real server with a made-up provider.

  run.py <server binary>            starts the server on a temporary folder
  run.py --url http://host:port     uses a fresh, already running server

Set PROVIDER to the address under which the server reaches this script
(default 127.0.0.1). With FFmpeg installed, HLS and recordings are checked too.
"""
import base64, gzip, http.client, json, os, re, shutil, subprocess, sys, tempfile, threading, time, urllib.parse, urllib.request
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PPORT = int(os.environ.get("PROVIDER_PORT", "18099"))
PROV = f"http://{os.environ.get('PROVIDER', '127.0.0.1')}:{PPORT}"
now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
FILM = bytes(range(256)) * 4096
seen, live_open, dead = [], {}, set()
FF = shutil.which("ffmpeg")
TS = b"".join(b"\x47" + bytes([i % 256]) * 187 for i in range(400))
if FF:
    TS = subprocess.run("ffmpeg -v error -f lavfi -i testsrc=size=320x240:rate=25 -f lavfi -i sine -t 20 -c:v libx264 -preset ultrafast -g 25 -b:v 400k -c:a aac -f mpegts -".split(), capture_output=True).stdout


def xmltv():
    o = '<?xml version="1.0"?><!DOCTYPE tv SYSTEM "xmltv.dtd"><tv>'
    for c, n in (("one.fr", "One HD"), ("two.fr", "Two"), ("news.uk", "World News UK")):
        o += f'<channel id="{c}"><display-name>{n}</display-name><icon src="{PROV}/logo.png"/></channel>'
        for h in range(-3, 12):
            s = now + timedelta(hours=h)
            f = lambda t: t.strftime("%Y%m%d%H%M%S +0000")
            o += f'<programme start="{f(s)}" stop="{f(s + timedelta(hours=1))}" channel="{c}"><title>{"Match &amp; Goals" if h % 3 == 0 else "Show " + str(h)}</title><desc>About {c}</desc><category>Sports</category><episode-num system="xmltv_ns">1.{h + 3}.</episode-num>{"<new/>" if h == 3 else ""}</programme>'
    return (o + "</tv>").encode()


class P(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a): pass

    def out(self, b, t="application/json", code=200, **h):
        b = b if isinstance(b, bytes) else json.dumps(b).encode()
        self.send_response(code)
        self.send_header("Content-Type", t)
        self.send_header("Content-Length", str(len(b)))
        for k, v in h.items(): self.send_header(k.replace("_", "-"), v)
        self.end_headers()
        self.wfile.write(b)

    def do_POST(self):
        seen.append(("POST", self.path, self.rfile.read(int(self.headers.get("Content-Length", 0))).decode()))
        self.out({"ok": 1})

    def do_GET(self):
        u = urllib.parse.urlsplit(self.path)
        q = dict(urllib.parse.parse_qsl(u.query))
        seen.append(("GET", self.path, self.headers.get("Range", "")))
        if u.path == "/list.m3u":
            e = [("One HD", "one.fr", "France", "a"), ("Two", "two.fr", "France", "b"), ("World News UK", "", "News", "c"), ("One HD backup", "one.fr", "France", "d")]
            self.out(("#EXTM3U\n" + "".join(f'#EXTINF:-1 tvg-id="{i}" tvg-logo="{PROV}/logo.png" group-title="{g}",{n}\n{PROV}/live/{s}\n' for n, i, g, s in e)).encode(), "audio/x-mpegurl")
        elif u.path == "/guide.xml.gz": self.out(gzip.compress(xmltv()), "application/gzip")
        elif u.path == "/logo.png": self.out(base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="), "image/png")
        elif u.path.startswith(("/live/", "/timeshift/")): self.live(u.path)
        elif u.path.startswith(("/movie/", "/series/")):
            r = re.match(r"bytes=(\d+)-(\d*)", self.headers.get("Range", ""))
            if r:
                a, b = int(r[1]), int(r[2] or len(FILM) - 1)
                self.out(FILM[a:b + 1], "video/mp4", 206, Content_Range=f"bytes {a}-{b}/{len(FILM)}", Accept_Ranges="bytes")
            else: self.out(FILM, "video/mp4", Accept_Ranges="bytes")
        elif u.path == "/player_api.php":
            a = q.get("action")
            self.out({
                None: {"user_info": {"auth": 1, "status": "Active", "max_connections": "2", "active_cons": "0", "exp_date": "1999999999"}, "server_info": {"timezone": "Europe/Paris"}},
                "get_live_categories": [{"category_id": "7", "category_name": "XC Live"}],
                "get_live_streams": [{"stream_id": 501, "name": "Archive One", "category_id": "7", "stream_icon": "", "epg_channel_id": "one.fr", "tv_archive": 1, "tv_archive_duration": "3"}],
                "get_vod_categories": [{"category_id": "1", "category_name": "Action"}],
                "get_vod_streams": [{"stream_id": 9, "name": "Heat (1995)", "category_id": "1", "stream_icon": PROV + "/logo.png", "rating": "8.2", "container_extension": "mp4", "added": "1700000000"}],
                "get_series_categories": [{"category_id": "2", "category_name": "Drama"}],
                "get_series": [{"series_id": 77, "name": "The Wire", "category_id": "2", "cover": PROV + "/logo.png", "rating": 9}],
                "get_vod_info": {"info": {"plot": "Cops and robbers", "director": "Mann", "duration": "02:50:00", "video": {"height": 1080}}, "movie_data": {"stream_id": 9}},
                "get_series_info": {"info": {"plot": "Baltimore"}, "episodes": {"1": [{"id": "901", "episode_num": 1, "title": "The Target", "season": 1, "container_extension": "mkv", "info": {"duration_secs": 3600}}]}},
            }.get(a, []))
        else: self.out({"no": 1}, code=404)

    def live(self, path):
        k = path.split("/")[-1].split(".")[0]
        if k in dead: return self.out({}, code=404)
        live_open[k] = live_open.get(k, 0) + 1
        try:
            self.send_response(200)
            self.send_header("Content-Type", "video/mp2t")
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True
            i = 0
            while k not in dead:
                self.wfile.write(TS[i:i + 18800] if len(TS) > i else TS[:18800])
                i = i + 18800 if i + 18800 < len(TS) else 0
                time.sleep(0.05)
        except OSError: pass
        finally: live_open[k] -= 1


threading.Thread(target=ThreadingHTTPServer(("0.0.0.0", PPORT), P).serve_forever, daemon=True).start()
proc, tmp = None, None
if sys.argv[1] == "--url": BASE = sys.argv[2].rstrip("/")
else:
    tmp = tempfile.mkdtemp()
    BASE = f"http://127.0.0.1:{PPORT + 1092}"
    proc = subprocess.Popen([os.path.abspath(sys.argv[1])], env={**os.environ, "DISPATCHARR_PORT": str(PPORT + 1092), "DISPATCHARR_DATA_DIR": tmp}, stdout=open(tmp + "/out.log", "w"), stderr=subprocess.STDOUT)
good, bad, token = 0, [], None


def call(m, p, body=None, tok=True, raw=False, headers=None, files=None):
    h = dict(headers or {})
    t = token if tok is True else tok
    if t: h["Authorization"] = "Bearer " + t
    data = None
    if files:
        h["Content-Type"] = "multipart/form-data; boundary=XX"
        data = b"".join(b"--XX\r\nContent-Disposition: form-data; name=\"" + k.encode() + (b"\"; filename=\"" + f.encode() if f else b"") + b"\"\r\n\r\n" + v + b"\r\n" for k, f, v in files) + b"--XX--\r\n"
    elif body is not None:
        h["Content-Type"] = "application/json"
        data = json.dumps(body).encode()
    r = urllib.request.Request(BASE + p, data, h, method=m)
    try:
        with urllib.request.urlopen(r, timeout=30) as x: c, b, hd = x.status, x.read(), x.headers
    except urllib.error.HTTPError as e: c, b, hd = e.code, e.read(), e.headers
    if raw: return c, b, hd
    try: return c, json.loads(b) if b else None
    except ValueError: return c, b[:200]


def ok(name, cond, info=""):
    global good
    if cond: good += 1
    else:
        bad.append(name)
        print("FAIL", name, str(info)[:400], flush=True)


def wait(f, secs=15):
    end = time.time() + secs
    while time.time() < end:
        v = f()
        if v: return v
        time.sleep(0.2)
    return f()


class Stream:
    def __init__(s, path, headers=None):
        u = urllib.parse.urlsplit(BASE)
        s.c = http.client.HTTPConnection(u.hostname, u.port, timeout=15)
        s.c.request("GET", path, headers=headers or {})
        s.r = s.c.getresponse()
        s.status = s.r.status
    def read(s, n=20000): return s.r.read(n)
    def close(s): s.r.close(); s.c.close()


def main():
    global token
    wait(lambda: up(), 30)
    ok("api needs login", call("GET", "/api/channels/channels/")[0] == 401)
    PW = os.environ.get("E2E_PASSWORD") or "test-" + os.urandom(6).hex()
    ok("first admin", call("POST", "/api/accounts/initialize-superuser/", {"username": "boss", "password": PW})[0] in (200, 201))
    c, r = call("POST", "/api/accounts/token/", {"username": "boss", "password": PW})
    ok("login", c == 200, r)
    token = r["access"]

    # Playlist import
    c, a = call("POST", "/api/m3u/accounts/", {"name": "List", "server_url": PROV + "/list.m3u", "account_type": "STD", "max_streams": 0, "is_active": True})
    ok("add playlist", c == 201, (c, a))
    def total(): return call("GET", "/api/channels/streams/?page_size=50")[1].get("count", 0)
    if not wait(lambda: total() == 4, 5):
        call("POST", f"/api/m3u/refresh/{a['id']}/")
    ok("streams imported", wait(lambda: total() == 4), call("GET", f"/api/m3u/accounts/{a['id']}/"))
    c, m = call("GET", f"/api/m3u/accounts/{a['id']}/")
    ok("account ready", m["status"] == "success" and len(m["channel_groups"]) == 2 and m["profiles"], m)
    ls = {s["name"]: s for s in call("GET", "/api/channels/streams/?page_size=50")[1]["results"]}
    ok("stream filter", call("GET", "/api/channels/streams/?channel_group=News")[1]["count"] == 1)
    ok("stream ids", len(call("GET", "/api/channels/streams/ids/")[1]) == 4)

    # Channels
    c, one = call("POST", "/api/channels/channels/from-stream/", {"stream_id": ls["One HD"]["id"]})
    ok("channel from stream", c in (200, 201), (c, one))
    c, r = call("POST", "/api/channels/channels/from-stream/bulk/", {"stream_ids": [ls["Two"]["id"], ls["World News UK"]["id"]]})
    ok("bulk channels", c in (200, 201, 202), (c, r))
    ok("three channels", wait(lambda: len(call("GET", "/api/channels/channels/ids/")[1]) == 3), call("GET", "/api/channels/channels/ids/"))
    c, r = call("PATCH", f"/api/channels/channels/{one['id']}/", {"streams": [ls["One HD"]["id"], ls["One HD backup"]["id"]], "channel_number": 5})
    ok("edit channel", c == 200 and len(r["streams"]) == 2, (c, r))
    chans = call("GET", "/api/channels/channels/?page=1&page_size=50")[1]["results"]
    by = {x["name"]: x for x in chans}
    ok("logo served", call("GET", f"/api/channels/logos/{by['One HD']['logo_id']}/cache/", raw=True)[1][:4] == b"\x89PNG")

    # Guide
    c, src = call("POST", "/api/epg/sources/", {"name": "Guide", "source_type": "xmltv", "url": PROV + "/guide.xml.gz", "is_active": True})
    ok("add guide", c == 201, (c, src))
    if not wait(lambda: len(call("GET", "/api/epg/epgdata/")[1]) == 3, 5): call("POST", "/api/epg/import/", {"id": src["id"]})
    ok("guide channels", wait(lambda: len(call("GET", "/api/epg/epgdata/")[1]) == 3), call("GET", "/api/epg/sources/"))
    c, r = call("POST", "/api/channels/channels/match-epg/", {})
    ok("match guide", c in (200, 202), (c, r))
    def matched(): return sum(1 for x in call("GET", "/api/channels/channels/?page=1&page_size=50")[1]["results"] if x["epg_data_id"])
    ok("all matched", wait(lambda: matched() == 3), matched())
    ok("programmes in grid", wait(lambda: len(call("GET", "/api/epg/grid/")[1]["data"]) > 20), str(call("GET", "/api/epg/grid/"))[:300])
    c, r = call("POST", "/api/epg/current-programs/", {"channel_uuids": [by["One HD"]["uuid"]]})
    ok("current programme", c == 200 and r and r[0]["title"], (c, r))
    c, r = call("GET", "/api/epg/programs/search/?title=match")
    ok("guide search", c == 200 and r["count"] >= 3, (c, r))
    c, r = call("GET", "/api/epg/programs/search/?title=" + urllib.parse.quote("^Match.*s$") + "&title_regex=true")
    ok("guide regex search", c == 200 and r["count"] >= 3, (c, r))

    # Playlists for players
    c, b, _ = call("GET", "/output/m3u", tok=None, raw=True)
    t = b.decode()
    ok("m3u output", c == 200 and t.count("#EXTINF") == 3 and 'tvg-chno="5"' in t and "/proxy/ts/stream/" in t, t[:500])
    ids_ = set(re.findall(r'tvg-id="([^"]*)"', t))
    c, b, _ = call("GET", "/output/epg", tok=None, raw=True)
    x = b.decode()
    import xml.etree.ElementTree as ET
    tv = ET.fromstring(x)
    ok("guide output", set(e.get("id") for e in tv.iter("channel")) == ids_ and len(list(tv.iter("programme"))) >= 30, x[:500])
    ok("guide details", "Match &amp; Goals" in x and "<category>Sports</category>" in x and "xmltv_ns" in x and "<new/>" in x)
    c, p = call("POST", "/api/channels/profiles/", {"name": "Living Room"})
    ok("channel profile", c == 201, (c, p))
    c, r = call("PATCH", f"/api/channels/profiles/{p['id']}/channels/{by['Two']['id']}/", {"enabled": False})
    ok("profile member", c == 200, (c, r))
    ok("profile m3u", call("GET", "/output/m3u/Living%20Room", tok=None, raw=True)[1].count(b"#EXTINF") == 2)
    c, l = call("GET", "/hdhr/Living%20Room/lineup.json", tok=None)
    ok("hdhr lineup", c == 200 and len(l) == 2 and {"GuideNumber", "GuideName", "URL"} <= set(l[0]), l)
    c, d = call("GET", "/hdhr/discover.json", tok=None)
    ok("hdhr discover", c == 200 and d["LineupURL"].endswith("/hdhr/lineup.json") and d["TunerCount"] >= 1, d)
    ok("hdhr status", call("GET", "/hdhr/lineup_status.json", tok=None)[1]["ScanInProgress"] == 0)

    # Live streaming: shared upstream, switching, failover
    u = f"/proxy/ts/stream/{by['One HD']['uuid']}"
    s1, s2 = Stream(u, {"User-Agent": "player-1"}), Stream(u, {"User-Agent": "player-2"})
    ok("live plays", s1.status == 200 and s1.read()[:1] == b"\x47" and len(s2.read()) == 20000, s1.status)
    ok("one upstream for two viewers", live_open.get("a") == 1, live_open)
    c, st = call("GET", "/proxy/ts/status")
    ok("live status", c == 200 and st["count"] == 1 and st["channels"][0]["client_count"] == 2 and st["channels"][0]["stream_name"] == "One HD", st)
    ok("combined stats", set(call("GET", "/proxy/stats/")[1]) >= {"live", "vod", "catchup"})
    cl = [x["client_id"] for x in st["channels"][0]["clients"] if x["user_agent"] == "player-2"][0]
    ok("stop one viewer", call("POST", f"/proxy/ts/stop_client/{by['One HD']['uuid']}", {"client_id": cl})[0] == 200)
    ok("other viewer stays", wait(lambda: call("GET", "/proxy/ts/status")[1]["channels"][0]["client_count"] == 1) and len(s1.read()) == 20000)
    c, r = call("POST", f"/proxy/ts/change_stream/{by['One HD']['uuid']}", {"stream_id": ls["One HD backup"]["id"]})
    ok("change stream", c == 200, (c, r))
    def cur(): s1.read(60000); x = call("GET", "/proxy/ts/status")[1]["channels"]; return x and x[0]["stream_name"]
    ok("switched while playing", wait(lambda: cur() == "One HD backup") and live_open.get("a") == 0, (cur(), live_open))
    dead.add("d")
    ok("failover", wait(lambda: cur() == "One HD", 25), (cur(), live_open))
    dead.clear()
    ok("stop channel", call("POST", f"/proxy/ts/stop/{by['One HD']['uuid']}")[0] == 200 and wait(lambda: call("GET", "/proxy/ts/status")[1]["count"] == 0))
    s1.close(); s2.close()
    ok("upstream closed", wait(lambda: not any(live_open.values())), live_open)
    # Provider limit of one connection
    call("PATCH", f"/api/m3u/accounts/{a['id']}/", {"max_streams": 1})
    s1 = Stream(f"/proxy/ts/stream/{by['Two']['uuid']}"); s1.read(1000)
    s2 = Stream(f"/proxy/ts/stream/{by['World News UK']['uuid']}")
    ok("provider limit", s1.status == 200 and s2.status == 503, (s1.status, s2.status))
    s1.close(); s2.close()
    call("PATCH", f"/api/m3u/accounts/{a['id']}/", {"max_streams": 0})

    # Xtream account: archive, films, series
    c, xa = call("POST", "/api/m3u/accounts/", {"name": "XC", "server_url": PROV, "account_type": "XC", "username": "pu", "password": "pp", "enable_vod": True, "is_active": True, "max_streams": 1})
    ok("add xtream", c == 201, (c, xa))
    def st(): return call("GET", f"/api/m3u/accounts/{xa['id']}/")[1]["status"]
    if not wait(lambda: st() == "success", 6): call("POST", f"/api/m3u/refresh/{xa['id']}/")
    ok("xtream refreshed", wait(lambda: st() == "success"), call("GET", f"/api/m3u/accounts/{xa['id']}/"))
    ok("films synced", wait(lambda: call("GET", "/api/vod/movies/")[1]["count"] == 1 and call("GET", "/api/vod/series/")[1]["count"] == 1), call("GET", "/api/vod/movies/"))
    mv = call("GET", "/api/vod/movies/")[1]["results"][0]
    c, r = call("GET", f"/api/vod/movies/{mv['id']}/provider-info/")
    ok("film details", c == 200 and r["director"] == "Mann" and r["duration_secs"] == 10200 and r["year"] == 1995, (c, r))
    ok("no provider password in the API", "pp/" not in json.dumps([mv, r]))
    sr = call("GET", "/api/vod/series/")[1]["results"][0]
    c, r = call("GET", f"/api/vod/series/{sr['id']}/provider-info/")
    ok("episodes", c == 200 and r["episodes"]["1"][0]["title"] == "The Target", (c, r))
    ok("everything list", call("GET", "/api/vod/all/")[1]["count"] == 2)
    ok("film categories", {"Action", "Drama"} <= {x["name"] for x in call("GET", "/api/vod/categories/")[1]})
    c, b, h = call("GET", f"/proxy/vod/movie/{mv['uuid']}", raw=True, headers={"Range": "bytes=1000-1999"})
    ok("film range", c == 206 and b == FILM[1000:2000] and h["Content-Range"].endswith(str(len(FILM))), (c, len(b), dict(h)))
    c, b, h = call("GET", f"/proxy/vod/movie/{mv['uuid']}", raw=True, headers={"Range": "bytes=5000-"})
    ok("film seek within one connection", c == 206 and b == FILM[5000:], (c, len(b)))
    c, b, h = call("GET", f"/proxy/vod/episode/{r['episodes']['1'][0]['uuid']}", raw=True, headers={"User-Agent": "other"})
    ok("film counts against the limit", c == 503, c)
    v = call("GET", "/proxy/vod/stats/")[1]
    ok("film stats", v["total_connections"] == 1 and v["vod_connections"][0]["content_name"].startswith("Heat"), v)
    ok("stop film", call("POST", "/proxy/vod/stop_client/", {"client_id": v["vod_connections"][0]["connections"][0]["client_id"]})[0] == 200 and call("GET", "/proxy/vod/stats/")[1]["total_connections"] == 0)

    # Users and the Xtream output
    c, us = call("POST", "/api/accounts/users/", {"username": "kid", "password": "kid-" + PW, "user_level": 1, "custom_properties": {"xc_password": "kpw"}, "channel_profiles": [p["id"]], "stream_limit": 1})
    ok("add user", c == 201, (c, us))
    arch = [s for s in call("GET", "/api/channels/streams/?page_size=50")[1]["results"] if s["name"] == "Archive One"]
    c, ac = call("POST", "/api/channels/channels/from-stream/", {"stream_id": arch[0]["id"]})
    ok("archive channel", c in (200, 201), (c, ac))
    call("PATCH", f"/api/channels/profiles/{p['id']}/channels/{ac['id']}/", {"enabled": True})
    q = "username=kid&password=kpw"
    c, r = call("GET", "/player_api.php?" + q, tok=None)
    ok("xc login", c == 200 and r["user_info"]["auth"] == 1 and r["user_info"]["max_connections"] == "1", (c, r))
    ok("xc wrong password", call("GET", "/player_api.php?username=kid&password=x", tok=None)[0] == 401)
    c, r = call("GET", f"/player_api.php?{q}&action=get_live_streams", tok=None)
    ok("xc channels follow the profile", c == 200 and {x["name"] for x in r} == {"One HD", "World News UK", "Archive One"}, r)
    ok("xc archive flag", [x["tv_archive"] for x in r if x["name"] == "Archive One"] == [1], r)
    ok("xc categories", len(call("GET", f"/player_api.php?{q}&action=get_live_categories", tok=None)[1]) == 3)
    c, r = call("GET", f"/player_api.php?{q}&action=get_short_epg&stream_id={by['One HD']['id']}", tok=None)
    ok("xc short guide", c == 200 and len(r["epg_listings"]) == 4 and base64.b64decode(r["epg_listings"][0]["title"]), r)
    c, r = call("GET", f"/player_api.php?{q}&action=get_vod_streams", tok=None)
    ok("xc films", r and r[0]["name"] == "Heat (1995)", r)
    ok("xc film info", call("GET", f"/player_api.php?{q}&action=get_vod_info&vod_id={mv['id']}", tok=None)[1]["info"]["director"] == "Mann")
    ok("xc series info", "1" in call("GET", f"/player_api.php?{q}&action=get_series_info&series_id={sr['id']}", tok=None)[1]["episodes"])
    c, b, _ = call("GET", f"/movie/kid/kpw/{mv['id']}.mp4", tok=None, raw=True)
    ok("xc film plays", c == 200 and b == FILM, (c, len(b)))
    ok("xc m3u", b"/live/kid/kpw/" in call("GET", f"/get.php?{q}&type=m3u_plus", tok=None, raw=True)[1])
    ok("xc guide", call("GET", f"/xmltv.php?{q}", tok=None, raw=True)[1].startswith(b"<?xml"))
    s1 = Stream(f"/live/kid/kpw/{by['One HD']['id']}.ts"); s1.read(1000)
    ok("xc live plays", s1.status == 200, s1.status)
    c, b, _ = call("GET", f"/live/kid/kpw/{by['Two']['id']}.ts", tok=None, raw=True)
    ok("xc hidden channel refused", c == 403, c)
    s1.close()
    for r_ in call("GET", "/proxy/vod/stats/")[1]["vod_connections"]:
        for x in r_["connections"]: call("POST", "/proxy/vod/stop_client/", {"client_id": x["client_id"]})
    seen.clear()
    s1 = Stream(f"/timeshift/kid/kpw/60/2026-12-24:20-30/{ac['id']}.ts"); s1.read(1000)
    ok("archive plays in provider time", s1.status == 200 and any(x[1] == "/timeshift/pu/pp/60/2026-12-24:21-30/501.ts" for x in seen), (s1.status, seen))
    ok("archive stats", call("GET", "/proxy/catchup/stats/")[1]["total_connections"] == 1)
    s1.close()
    kid = call("POST", "/api/accounts/token/", {"username": "kid", "password": "kid-" + PW}, tok=None)[1]["access"]
    ok("user cannot administrate", call("DELETE", f"/api/channels/channels/{ac['id']}/", tok=kid)[0] == 403 and call("GET", "/proxy/ts/status", tok=kid)[0] == 403)
    ok("user sees own channels", call("GET", "/api/channels/channels/?page=1&page_size=50", tok=kid)[1]["count"] == 3)

    # Settings, webhooks, backups, pages of the UI
    for path in ("/api/core/settings/", "/api/core/streamprofiles/", "/api/core/outputprofiles/", "/api/core/useragents/", "/api/core/notifications/", "/api/core/system-events/", "/api/core/timezones/", "/api/core/version/", "/api/core/settings/env/",
                 "/api/channels/groups/", "/api/channels/logos/", "/api/channels/recordings/", "/api/channels/recurring-rules/", "/api/channels/series-rules/", "/api/channels/dvr/comskip-config/", "/api/channels/channels/summary/", "/api/channels/streams/filter-options/",
                 "/api/m3u/server-groups/", "/api/vod/vodlogos/", "/api/backups/", "/api/backups/schedule/", "/api/connect/integrations/", "/api/connect/logs/", "/api/plugins/plugins/", "/api/plugins/repos/", "/api/hdhr/devices/", "/api/accounts/users/", "/api/accounts/users/me/", "/api/core/logs/"):
        c, r = call("GET", path)
        ok("page " + path, c == 200, (c, r))
    lg = call("GET", "/api/core/logs/")[1]
    ok("log file listed", "dispatcharr.log" in json.dumps(lg), lg)
    c, g = call("POST", "/api/connect/integrations/", {"name": "Hook", "type": "webhook", "enabled": True, "config": {"url": PROV + "/hook"}})
    ok("add webhook", c == 201, (c, g))
    seen.clear()
    c, r = call("POST", f"/api/connect/integrations/{g['id']}/test/")
    ok("webhook delivered", c == 200 and any(x[:2] == ("POST", "/hook") for x in seen), (c, r))
    c, r = call("POST", "/api/backups/create/", {})
    ok("backup", c in (200, 202) and wait(lambda: len(call("GET", "/api/backups/")[1]) >= 1), (c, r))
    c, r = call("PUT", "/api/backups/schedule/update/", {"enabled": True, "frequency": "weekly", "time": "04:30", "day_of_week": 2, "retention_count": 5, "cron_expression": ""})
    ok("backup schedule", c == 200 and call("GET", "/api/backups/schedule/")[1]["enabled"] is True and r["time"] == "04:30" and r["day_of_week"] == 2, (c, r))
    c, r = call("POST", "/api/channels/logos/upload/", files=[("file", "x.png", b"\x89PNG\r\n\x1a\n" + b"0" * 50), ("name", None, b"Mine")])
    ok("logo upload", c in (200, 201), (c, r))
    ok("unknown api is json 404", call("GET", "/api/nope/")[0] == 404)
    ok("web page", b"<div id=\"root\"" in call("GET", "/channels", tok=None, raw=True)[1])

    # Recordings
    c, r = call("POST", "/api/channels/series-rules/", {"tvg_id": by["One HD"]["tvg_id"], "title": "Match & Goals", "mode": "all", "title_mode": "exact"})
    ok("series rule", c == 200, (c, r))
    call("POST", "/api/channels/series-rules/evaluate/", {})
    ok("series rule books recordings", wait(lambda: len([x for x in call("GET", "/api/channels/recordings/")[1]]) >= 3), call("GET", "/api/channels/recordings/"))
    call("POST", "/api/channels/recordings/bulk-delete-upcoming/", {})
    if FF:
        s = datetime.now(timezone.utc)
        c, r = call("POST", "/api/channels/recordings/", {"channel": by["Two"]["id"], "start_time": s.isoformat(), "end_time": (s + timedelta(seconds=22)).isoformat(), "custom_properties": {"program": {"title": "E2E Show"}}})
        ok("record", c == 201, (c, r))
        rid = r["id"]
        def rec(): return call("GET", f"/api/channels/recordings/{rid}/")[1]["custom_properties"].get("status")
        h = Stream(f"/proxy/hls/live/{by['World News UK']['uuid']}/index.m3u8")
        t = h.read(4000)
        ok("hls playlist", h.status == 200 and b"#EXTM3U" in t, (h.status, t[:200]))
        h.close()
        m = Stream(f"/proxy/ts/stream/{by['One HD']['uuid']}?output_format=fmp4")
        ok("mp4 output", m.status == 200 and b"ftyp" in m.read(3000), m.status)
        m.close()
        ok("stream analysed", wait(lambda: any(x.get("video_codec") == "h264" for x in call("GET", "/proxy/ts/status")[1]["channels"]), 25), call("GET", "/proxy/ts/status"))
        ok("recording finished", wait(lambda: rec() == "completed", 60), call("GET", f"/api/channels/recordings/{rid}/"))
        c, b, h = call("GET", f"/api/channels/recordings/{rid}/file/?token={token}", tok=None, raw=True)
        ok("recording plays", c in (200, 206) and b[:4] == b"\x1aE\xdf\xa3" and len(b) > 100000, (c, len(b), b[:8]))
        ok("recording needs login", call("GET", f"/api/channels/recordings/{rid}/file/", tok=None, raw=True)[0] in (401, 403))


def up():
    try: return urllib.request.urlopen(BASE + "/api/core/version/", timeout=2).status == 200
    except OSError: return False


try: main()
except Exception as e:
    import traceback
    traceback.print_exc()
    bad.append("crashed: " + repr(e))
finally:
    if os.environ.get("KEEP"):
        print("The server stays up:", BASE, flush=True)
        time.sleep(int(os.environ["KEEP"]))
    if proc:
        proc.terminate(); proc.wait()
        if bad: print(open(tmp + "/out.log").read()[-2500:])
        shutil.rmtree(tmp)
print(f"{good} passed, {len(bad)} failed", bad)
sys.exit(bool(bad))

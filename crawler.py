#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
贴吧帖子/评论爬虫（API 版, SQLite 落地, 可断点续爬）

用法:
    python crawler.py init
    python crawler.py list  --max-pages 3
    python crawler.py thread 6134754341 --max-post-pages 2 --with-comments
    python crawler.py run   --max-threads 20 --with-comments
    python crawler.py stats

关键结论（探测得出, 详见 README 或对话记录）:
  * 列表 API : GET  /c/f/frs/page?kw=&pn=&rn=30&ie=utf-8&sign=
  * 帖子 API : POST /c/f/pb/page   kz(不是tid), pn, rn=30, ie, kw, sign
  * 楼中楼   : GET  /p/comment?tid=&pid=&pn=1  -> HTML, 解析 li.lzl_single_post
  * sign = md5(按key排序后 'k=v' 直接拼接 + "tiebaclient!!!")
  * 列表翻页最多到 pn≈3334（约 10 万主题）, 再往后返回重复的伪页
"""
import argparse
import gzip
import hashlib
import html as htmlmod
import json
import os
import random
import re
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

BASE = "https://tieba.baidu.com"
SALT = "tiebaclient!!!"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36 Edg/131.0.0.0")

DEFAULT_DB = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tieba.db")
DEFAULT_COOKIE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cookie.txt")

SCHEMA = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS forum(
  kw TEXT PRIMARY KEY, fid INTEGER, name TEXT, total_thread INTEGER, updated_at INTEGER);
CREATE TABLE IF NOT EXISTS thread(
  tid INTEGER PRIMARY KEY, kw TEXT, title TEXT, author_id TEXT, author_name TEXT,
  reply_num INTEGER, create_time INTEGER, last_time INTEGER, is_good INTEGER,
  post_count INTEGER DEFAULT 0, comment_count INTEGER DEFAULT 0,
  complete INTEGER DEFAULT 0, fetched_at INTEGER);
CREATE TABLE IF NOT EXISTS post(
  pid INTEGER PRIMARY KEY, tid INTEGER, floor INTEGER, author_id TEXT, author_name TEXT,
  time INTEGER, title TEXT, content TEXT, images TEXT, sub_post_number INTEGER,
  is_fold INTEGER, fetched_at INTEGER);
CREATE TABLE IF NOT EXISTS comment(
  spid INTEGER PRIMARY KEY, tid INTEGER, pid INTEGER, author_name TEXT, author_id TEXT,
  time INTEGER, content TEXT, images TEXT, fetched_at INTEGER);
CREATE TABLE IF NOT EXISTS state(k TEXT PRIMARY KEY, v TEXT);
CREATE INDEX IF NOT EXISTS idx_post_tid ON post(tid);
CREATE INDEX IF NOT EXISTS idx_comment_pid ON comment(pid);
CREATE INDEX IF NOT EXISTS idx_thread_kw ON thread(kw);
"""


# ---------------------------------------------------------------- HTTP / 签名
def _int(v, default=0):
    """字段可能是 '12-03' 这类非数字字符串，统一兜底为 0。"""
    try:
        return int(v)
    except (TypeError, ValueError):
        return default


def sign(params):
    raw = "".join("%s=%s" % (k, params[k]) for k in sorted(params))
    return hashlib.md5((raw + SALT).encode("utf-8")).hexdigest()


class Fetcher:
    def __init__(self, cookie, rate=1.0, jitter=0.3, retries=3, timeout=25):
        self.cookie = cookie
        self.rate = rate
        self.jitter = jitter
        self.retries = retries
        self.timeout = timeout
        self.last = 0.0
        self.requests = 0

    def _throttle(self):
        now = time.time()
        wait = self.last + self.rate + random.uniform(0, self.jitter) - now
        if wait > 0:
            time.sleep(wait)
        self.last = time.time()

    def raw(self, url, data=None, referer=None, timeout=None, retries=None):
        timeout = self.timeout if timeout is None else timeout
        retries = self.retries if retries is None else retries
        for attempt in range(max(1, retries)):
            self._throttle()
            headers = {
                "User-Agent": UA,
                "Accept": "application/json,text/html,*/*",
                "Accept-Language": "zh-CN,zh;q=0.9",
                "Accept-Encoding": "gzip",
                "Cookie": self.cookie,
                "Referer": referer or BASE + "/",
            }
            if data is not None:
                headers["Content-Type"] = "application/x-www-form-urlencoded"
            req = urllib.request.Request(url, data=data, headers=headers)
            try:
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    body = resp.read()
                    if "gzip" in (resp.headers.get("Content-Encoding") or ""):
                        body = gzip.decompress(body)
                    self.requests += 1
                    return body.decode("utf-8", "ignore")
            except urllib.error.HTTPError as e:
                code = e.code
                if code in (403, 412, 429):
                    time.sleep(5 * (attempt + 1))
                    continue
                if code >= 500:
                    time.sleep(2 * (attempt + 1))
                    continue
                return ""
            except Exception:
                time.sleep(2 * (attempt + 1))
        return ""

    def api(self, method, path, params, referer=None):
        params = dict(params)
        params["sign"] = sign(params)
        qs = urllib.parse.urlencode(params)
        if method == "POST":
            body = self.raw(BASE + path, data=qs.encode("utf-8"), referer=referer)
        else:
            body = self.raw(BASE + path + "?" + qs, referer=referer)
        try:
            return json.loads(body)
        except Exception:
            return {"error_code": -1, "error_msg": "bad json", "raw": body[:200]}


# ---------------------------------------------------------------- 解析
def parse_post_content(content):
    """content 是 [{type:0,text}, {src,big_cdn_src}] 数组 -> (文本, 图片url列表)"""
    if isinstance(content, str):
        try:
            content = json.loads(content)
        except Exception:
            return content, []
    texts, images = [], []
    for node in content or []:
        if not isinstance(node, dict):
            continue
        if node.get("src") or node.get("big_cdn_src"):
            url = node.get("big_cdn_src") or node.get("src")
            if url:
                images.append(url)
        elif node.get("text"):
            # type=2 是表情（text 形如 image_emoticon3），不是正文
            if node.get("type") == 2 or node["text"].startswith("image_emoticon"):
                continue
            t = CTRL_RE.sub("", node["text"]).strip()
            if t:
                texts.append(t)
    return "\n".join(texts).strip(), images


COMMENT_LI = re.compile(r'<li class="lzl_single_post[^"]*"\s+data-field=\'([^\']*)\'.*?</li>', re.S)
COMMENT_CONTENT = re.compile(r'<span class="lzl_content_main"[^>]*>(.*?)</span>', re.S)
COMMENT_TIME = re.compile(r'<span class="lzl_time"[^>]*>(.*?)</span>', re.S)
IMG_SRC = re.compile(r'<img[^>]+src="([^"]+)"')
CTRL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")


def parse_comments(body):
    items = []
    for block, field in [(m.group(0), m.group(1)) for m in COMMENT_LI.finditer(body)]:
        try:
            meta = json.loads(htmlmod.unescape(field))
        except Exception:
            continue
        cm = COMMENT_CONTENT.search(block)
        text = ""
        images = []
        if cm:
            inner = cm.group(1)
            images = [u for u in IMG_SRC.findall(inner)
                      if "image_emoticon" not in u and "editor/images" not in u]
            text = re.sub(r"<br\s*/?>", "\n", inner)
            text = re.sub(r"<[^>]+>", "", text)
            text = htmlmod.unescape(text).strip()
        tm = COMMENT_TIME.search(block)
        ts = 0
        if tm:
            try:
                ts = int(time.mktime(time.strptime(tm.group(1).strip(), "%Y-%m-%d %H:%M")))
            except Exception:
                ts = 0
        items.append({
            "spid": int(meta.get("spid") or 0),
            "author_name": meta.get("showname") or meta.get("user_name") or "",
            "author_id": meta.get("portrait") or "",
            "time": ts,
            "content": text,
            "images": images,
        })
    m = re.search(r'data-field=\'\{&quot;total_num&quot;:(\d+),&quot;total_page&quot;:(\d+)\}', body)
    total_page = int(m.group(2)) if m else 1
    return items, total_page


# ---------------------------------------------------------------- 存储
class Store:
    def __init__(self, path):
        self.conn = sqlite3.connect(path, timeout=30)
        self.conn.executescript(SCHEMA)
        self.conn.commit()

    def close(self):
        self.conn.close()

    def forum(self, kw, fid, name, total):
        self.conn.execute(
            "INSERT INTO forum(kw,fid,name,total_thread,updated_at) VALUES(?,?,?,?,?) "
            "ON CONFLICT(kw) DO UPDATE SET fid=excluded.fid,name=excluded.name,"
            "total_thread=excluded.total_thread,updated_at=excluded.updated_at",
            (kw, fid, name, total, int(time.time())))
        self.conn.commit()

    def upsert_thread(self, t, kw):
        self.conn.execute(
            "INSERT INTO thread(tid,kw,title,author_id,author_name,reply_num,create_time,"
            "last_time,is_good,fetched_at) VALUES(?,?,?,?,?,?,?,?,?,?) "
            "ON CONFLICT(tid) DO UPDATE SET title=excluded.title,reply_num=excluded.reply_num,"
            "last_time=excluded.last_time,is_good=excluded.is_good,fetched_at=excluded.fetched_at",
            (int(t["tid"]), kw, t.get("title", ""),
             str((t.get("author") or {}).get("id", "")), (t.get("author") or {}).get("name", ""),
             _int(t.get("reply_num")), _int(t.get("create_time")),
             _int(t.get("last_time")), 1 if t.get("is_good") else 0, int(time.time())))
        self.conn.commit()

    def upsert_post(self, tid, p):
        text, images = parse_post_content(p.get("content"))
        self.conn.execute(
            "INSERT INTO post(pid,tid,floor,author_id,author_name,time,title,content,images,"
            "sub_post_number,is_fold,fetched_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?) "
            "ON CONFLICT(pid) DO UPDATE SET content=excluded.content,images=excluded.images,"
            "sub_post_number=excluded.sub_post_number,is_fold=excluded.is_fold,"
            "fetched_at=excluded.fetched_at",
            (int(p["id"]), tid, _int(p.get("floor")),
             str((p.get("author") or {}).get("id", "")), (p.get("author") or {}).get("name", ""),
             _int(p.get("time")), p.get("title") or "", text,
             json.dumps(images, ensure_ascii=False), _int(p.get("sub_post_number")),
             1 if p.get("is_fold") else 0, int(time.time())))
        self.conn.commit()

    def upsert_comments(self, tid, pid, items):
        for c in items:
            if not c["spid"]:
                continue
            self.conn.execute(
                "INSERT INTO comment(spid,tid,pid,author_name,author_id,time,content,images,fetched_at)"
                " VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(spid) DO UPDATE SET"
                " content=excluded.content,images=excluded.images,fetched_at=excluded.fetched_at",
                (c["spid"], tid, pid, c["author_name"], c["author_id"], c["time"],
                 c["content"], json.dumps(c["images"], ensure_ascii=False), int(time.time())))
        self.conn.commit()

    def mark_thread(self, tid, posts, comments, complete=True):
        self.conn.execute(
            "UPDATE thread SET complete=?,post_count=?,comment_count=?,fetched_at=? WHERE tid=?",
            (1 if complete else 0, posts, comments, int(time.time()), tid))
        self.conn.commit()

    def thread_done(self, tid):
        row = self.conn.execute("SELECT complete FROM thread WHERE tid=?", (tid,)).fetchone()
        return bool(row and row[0] != 0)

    def state(self, k, v=None):
        if v is None:
            row = self.conn.execute("SELECT v FROM state WHERE k=?", (k,)).fetchone()
            return row[0] if row else None
        self.conn.execute(
            "INSERT INTO state(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
            (k, str(v)))
        self.conn.commit()

    def stats(self):
        c = self.conn
        for label, sql in (
            ("threads", "SELECT COUNT(*) FROM thread"),
            ("threads complete", "SELECT COUNT(*) FROM thread WHERE complete=1"),
            ("posts", "SELECT COUNT(*) FROM post"),
            ("comments", "SELECT COUNT(*) FROM comment"),
            ("images", "SELECT COUNT(*) FROM post WHERE images!='[]'"),
        ):
            print("  %-16s %s" % (label + ":", c.execute(sql).fetchone()[0]))


# ---------------------------------------------------------------- 爬取
class Crawler:
    def __init__(self, store, fetcher, kw, good=False):
        self.store = store
        self.f = fetcher
        self.kw = kw
        self.good = good

    def check_login(self):
        """开跑前确认 cookie 还有效（/dc/common/tbs 返回 is_login=1）。"""
        body = self.f.raw(BASE + "/dc/common/tbs")
        try:
            j = json.loads(body)
        except Exception:
            print("  [警告] 登录态检查失败，接口返回非 JSON，先继续跑")
            return None
        ok = j.get("is_login")
        if ok == 1:
            print("  登录态有效 (tbs=%s)" % j.get("tbs", "")[:12])
        else:
            print("  [警告] cookie 可能已失效 is_login=%r，建议重新导出 BDUSS" % ok)
        return ok

    def _list_params(self, pn):
        p = {"kw": self.kw, "pn": pn, "rn": 30, "ie": "utf-8"}
        if self.good:
            p["is_good"] = "1"
        return p

    # ---- 列表
    def crawl_list(self, start_page=1, max_pages=3400):
        kw = self.kw
        seen = set()
        added = 0
        page1_first = None
        for pn in range(start_page, max_pages + 1):
            j = self.f.api("GET", "/c/f/frs/page", self._list_params(pn))
            if j.get("error_code") not in (0, None):
                print("  list pn=%d error %s" % (pn, j.get("error_code")))
                break
            tl = j.get("thread_list") or []
            if not tl:
                break
            if page1_first is None:
                page1_first = tl[0]["tid"]
                forum = j.get("forum") or {}
                self.store.forum(kw, forum.get("id"), forum.get("name") or kw,
                                 (j.get("page") or {}).get("total_count"))
            new = [t for t in tl if t["tid"] not in seen]
            if not new:
                print("  列表翻到伪页 pn=%d（重复内容），停止" % pn)
                break
            for t in new:
                seen.add(t["tid"])
                self.store.upsert_thread(t, kw)
            added += len(new)
            self.store.state("list_page", pn)
            print("  pn=%-5d +%-3d total=%d" % (pn, len(new), len(seen)))
        return seen

    # ---- 楼中楼（/p/comment 经常 30s 无响应，这里短超时 + 不重试，失败就跳过）
    def _status(self, text):
        sys.stdout.write("\r" + text.ljust(78))
        sys.stdout.flush()

    def crawl_comments(self, tid, pid, max_pages=50):
        n = 0
        pn = 1
        while pn <= max_pages:
            body = self.f.raw(BASE + "/p/comment?tid=%d&pid=%d&pn=%d" % (tid, pid, pn),
                              referer=BASE + "/p/%d" % tid, timeout=12, retries=1)
            if not body:
                self.cmt_fail = getattr(self, "cmt_fail", 0) + 1
                if self.cmt_fail >= 5 and not getattr(self, "cmt_off", False):
                    self.cmt_off = True
                    print("\n  [警告] 楼中楼接口连续无响应，本轮跳过楼中楼（稍后用 comments 命令补）")
                break
            items, total_page = parse_comments(body)
            if not items:
                break
            self.cmt_fail = 0
            self.store.upsert_comments(tid, pid, items)
            n += len(items)
            if pn >= total_page:
                break
            pn += 1
        return n

    # ---- 单帖
    def crawl_thread(self, tid, max_post_pages=200, with_comments=True):
        tid = int(tid)
        j = self.f.api("POST", "/c/f/pb/page",
                       {"kz": tid, "pn": 1, "rn": 30, "ie": "utf-8", "kw": self.kw},
                       referer=BASE + "/p/%d" % tid)
        if j.get("error_code") != 0:
            self.store.conn.execute("UPDATE thread SET complete=-1 WHERE tid=?", (tid,))
            self.store.conn.commit()
            return False, j.get("error_code"), 0, 0
        posts_total, comments_total = 0, 0
        total_page = int((j.get("page") or {}).get("total_page") or 1)
        pn = 1
        while pn <= min(total_page, max_post_pages):
            if pn > 1:
                j = self.f.api("POST", "/c/f/pb/page",
                               {"kz": tid, "pn": pn, "rn": 30, "ie": "utf-8", "kw": self.kw},
                               referer=BASE + "/p/%d" % tid)
                if j.get("error_code") != 0:
                    break
            for p in j.get("post_list") or []:
                self.store.upsert_post(tid, p)
                posts_total += 1
                if (with_comments and not getattr(self, "cmt_off", False)
                        and _int(p.get("sub_post_number")) > 0):
                    comments_total += self.crawl_comments(tid, int(p["id"]))
            self._status("     页 %d/%d  楼层 %d  楼中楼 %d" % (
                pn, min(total_page, max_post_pages), posts_total, comments_total))
            if (j.get("page") or {}).get("has_more") in (0, "0"):
                break
            pn += 1
        sys.stdout.write("\n")
        sys.stdout.flush()
        full = total_page <= max_post_pages
        self.store.mark_thread(tid, posts_total, comments_total, complete=full)
        return True, 0, posts_total, comments_total

    # ---- 只补楼中楼（正文已抓过、或上次楼中楼失败时用）
    def crawl_missing_comments(self, limit=None, max_pages=50):
        rows = self.store.conn.execute(
            "SELECT p.tid,p.pid FROM post p WHERE p.sub_post_number>0 "
            "AND NOT EXISTS (SELECT 1 FROM comment c WHERE c.pid=p.pid) "
            "ORDER BY p.tid DESC").fetchall()
        total = 0
        for i, (tid, pid) in enumerate(rows, 1):
            if limit and total >= limit:
                break
            if getattr(self, "cmt_off", False):
                print("  楼中楼接口仍被限流，先停；过一段时间再跑一次 comments")
                break
            got = self.crawl_comments(int(tid), int(pid), max_pages)
            total += got
            self._status("  %d/%d pid=%d +%d 总楼中楼 %d" % (i, len(rows), pid, got, total))
        sys.stdout.write("\n")
        print("  补楼中楼完成: %d 条" % total)
        return total

    # ---- 批量
    def run(self, max_threads=None, max_pages=3400, with_comments=True,
            max_post_pages=200):
        kw = self.kw
        state_key = "list_page_good" if self.good else "list_page"
        start = int(self.store.state(state_key) or 0) + 1
        seen = set()
        done = 0
        pn = start
        while pn <= max_pages:
            j = self.f.api("GET", "/c/f/frs/page", self._list_params(pn))
            if j.get("error_code") not in (0, None):
                break
            tl = j.get("thread_list") or []
            if not tl:
                break
            new = [t for t in tl if t["tid"] not in seen]
            if not new:
                print("  伪页 pn=%d，结束" % pn)
                break
            for t in new:
                seen.add(t["tid"])
                self.store.upsert_thread(t, kw)
            for t in new:
                tid = int(t["tid"])
                if self.store.thread_done(tid):
                    continue
                print("  [%d] tid=%d %s" % (done + 1, tid, (t.get("title") or "")[:40]))
                ok, ec, np_, nc = self.crawl_thread(tid, max_post_pages, with_comments)
                if ok:
                    done += 1
                    print("  [%d] tid=%d posts=%d comments=%d" % (done, tid, np_, nc))
                if max_threads and done >= max_threads:
                    self.store.state(state_key, pn)
                    print("  达到 --max-threads=%d，停止" % max_threads)
                    return done
            self.store.state(state_key, pn)
            pn += 1
        return done


# ---------------------------------------------------------------- 导出 Excel
def _ts(v):
    try:
        v = int(v)
    except Exception:
        return ""
    if v <= 0:
        return ""
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(v))


def _col_letter(n):
    s = ""
    while n:
        n, r = divmod(n - 1, 26)
        s = chr(65 + r) + s
    return s


def _xesc(s):
    s = "" if s is None else str(s)
    if len(s) > 32000:
        s = s[:32000] + "…(已截断)"
    out = []
    for ch in s:
        if ch == "&":
            out.append("&amp;")
        elif ch == "<":
            out.append("&lt;")
        elif ch == ">":
            out.append("&gt;")
        elif ch in "\t\n\r" or ord(ch) >= 32:
            out.append(ch)
    return "".join(out)


def _cell(ref, val, style=0):
    if val is None or val == "":
        return ""
    if isinstance(val, bool):
        val = int(val)
    if isinstance(val, (int, float)):
        return '<c r="%s" s="%d"><v>%s</v></c>' % (ref, style, val)
    return '<c r="%s" s="%d" t="inlineStr"><is><t xml:space="preserve">%s</t></is></c>' % (
        ref, style, _xesc(val))


def _row_xml(r, vals):
    cells = []
    for i, v in enumerate(vals, 1):
        c = _cell("%s%d" % (_col_letter(i), r), v, 1 if r == 1 else 0)
        if c:
            cells.append(c)
    return '<row r="%d">%s</row>' % (r, "".join(cells)) if cells else ""


SHEET_HEAD = ('<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
              '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
              '<sheetViews><sheetView workbookViewId="0">'
              '<pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/>'
              '</sheetView></sheetViews><cols>')

STYLES_XML = ('<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
              '<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
              '<fonts count="2"><font><sz val="11"/><name val="Calibri"/></font>'
              '<font><b/><sz val="11"/><name val="Calibri"/></font></fonts>'
              '<fills count="3"><fill><patternFill patternType="none"/></fill>'
              '<fill><patternFill patternType="gray125"/></fill>'
              '<fill><patternFill patternType="solid"><fgColor rgb="FFD9E1F2"/>'
              '<bgColor indexed="64"/></patternFill></fill></fills>'
              '<borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>'
              '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>'
              '<cellXfs count="2"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>'
              '<xf numFmtId="0" fontId="1" fillId="2" borderId="0" xfId="0" applyFont="1" applyFill="1"/>'
              '</cellXfs>'
              '<cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles>'
              '</styleSheet>')


def write_xlsx(path, sheets):
    """sheets: [(名称, 表头, 列宽列表, 行迭代器)]，边读边写，不占内存。"""
    import tempfile
    import zipfile
    tmpdir = os.path.dirname(os.path.abspath(path)) or "."
    parts = []
    for idx, (name, headers, widths, rows) in enumerate(sheets, 1):
        fd, tp = tempfile.mkstemp(suffix=".xml", dir=tmpdir)
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as f:
            f.write(SHEET_HEAD)
            for i, w in enumerate(widths, 1):
                f.write('<col min="%d" max="%d" width="%s" customWidth="1"/>' % (i, i, w))
            f.write("</cols><sheetData>")
            f.write(_row_xml(1, headers))
            r = 2
            for vals in rows:
                line = _row_xml(r, vals)
                if line:
                    f.write(line)
                r += 1
            f.write("</sheetData></worksheet>")
        parts.append(("xl/worksheets/sheet%d.xml" % idx, tp))
    n = len(sheets)
    ct = ['<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
          '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
          '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
          '<Default Extension="xml" ContentType="application/xml"/>'
          '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
          '<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>']
    for i in range(1, n + 1):
        ct.append('<Override PartName="/xl/worksheets/sheet%d.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>' % i)
    ct.append("</Types>")
    rels = ('<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
            '</Relationships>')
    wb = ['<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
          '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
          'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets>']
    wrels = ['<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
             '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">']
    for i, (name, _h, _w, _r) in enumerate(sheets, 1):
        wb.append('<sheet name="%s" sheetId="%d" r:id="rId%d"/>' % (_xesc(name), i, i))
        wrels.append('<Relationship Id="rId%d" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet%d.xml"/>' % (i, i))
    wb.append("</sheets></workbook>")
    wrels.append('<Relationship Id="rId%d" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>' % (n + 1))
    wrels.append("</Relationships>")
    try:
        with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
            z.writestr("[Content_Types].xml", "".join(ct))
            z.writestr("_rels/.rels", rels)
            z.writestr("xl/workbook.xml", "".join(wb))
            z.writestr("xl/_rels/workbook.xml.rels", "".join(wrels))
            z.writestr("xl/styles.xml", STYLES_XML)
            for arcname, tp in parts:
                z.write(tp, arcname)
    finally:
        for _a, tp in parts:
            try:
                os.remove(tp)
            except OSError:
                pass


def _img_info(raw):
    try:
        arr = json.loads(raw or "[]")
    except Exception:
        return 0, ""
    if not isinstance(arr, list):
        return 0, ""
    return len(arr), " | ".join(str(u) for u in arr)


def export_xlsx(db_path, out_path):
    """导出 4 个表：帖子 / 楼层 / 楼中楼 / 汇总。返回 (路径, (帖子数, 楼层数, 楼中楼数))。"""
    conn = sqlite3.connect(db_path)

    def thread_rows():
        cur = conn.execute(
            "SELECT tid,title,author_name,reply_num,post_count,comment_count,create_time,"
            "last_time,complete FROM thread ORDER BY last_time DESC")
        for tid, title, au, rn, pc, cc, ct, lt, done in cur:
            yield [tid, title, au, rn or 0, pc or 0, cc or 0, _ts(ct), _ts(lt),
                   "完整" if done == 1 else ("已删除" if done == -1 else "未完成"),
                   "https://tieba.baidu.com/p/%d" % tid]

    def post_rows():
        cur = conn.execute(
            "SELECT p.tid,t.title,p.floor,p.pid,p.author_name,p.time,p.content,p.images,"
            "p.sub_post_number FROM post p LEFT JOIN thread t ON t.tid=p.tid "
            "ORDER BY p.tid DESC,p.floor")
        for tid, title, floor, pid, au, tm, content, imgs, sub in cur:
            n_img, urls = _img_info(imgs)
            yield [tid, title or "", floor, pid, au, _ts(tm), content or "", n_img,
                   sub or 0, urls,
                   "https://tieba.baidu.com/p/%d?pid=%d" % (tid, pid)]

    def comment_rows():
        cur = conn.execute(
            "SELECT tid,pid,author_name,time,content,images FROM comment "
            "ORDER BY tid DESC,time")
        for tid, pid, au, tm, content, imgs in cur:
            n_img, urls = _img_info(imgs)
            yield [tid, pid, au, _ts(tm), content or "", n_img, urls]

    n_thread = conn.execute("SELECT COUNT(*) FROM thread").fetchone()[0]
    n_post = conn.execute("SELECT COUNT(*) FROM post").fetchone()[0]
    n_cm = conn.execute("SELECT COUNT(*) FROM comment").fetchone()[0]
    n_img = conn.execute("SELECT COUNT(*) FROM post WHERE images!='[]'").fetchone()[0]
    kw = ""
    row = conn.execute("SELECT kw FROM thread LIMIT 1").fetchone()
    if row:
        kw = row[0]

    def summary_rows():
        yield ["贴吧", kw or "-"]
        yield ["导出时间", time.strftime("%Y-%m-%d %H:%M:%S")]
        yield ["帖子数", n_thread]
        yield ["楼层数(含主楼)", n_post]
        yield ["楼中楼数", n_cm]
        yield ["带图楼层数", n_img]
        yield ["数据来源", "tieba.baidu.com 公开页面 + 客户端接口"]

    sheets = [
        ("帖子", ["tid", "标题", "楼主", "回复数", "已抓楼层", "已抓楼中楼", "发帖时间",
                  "最后回复", "状态", "链接"],
         [13, 46, 16, 9, 10, 11, 19, 19, 9, 40], thread_rows()),
        ("楼层", ["tid", "帖子标题", "楼层", "pid", "作者", "时间", "正文", "图片数",
                  "楼中楼数", "图片链接", "链接"],
         [13, 34, 7, 16, 16, 19, 60, 8, 10, 46, 38], post_rows()),
        ("楼中楼", ["tid", "楼层pid", "作者", "时间", "内容", "图片数", "图片链接"],
         [13, 16, 16, 19, 60, 8, 42], comment_rows()),
        ("汇总", ["项", "值"], [20, 46], summary_rows()),
    ]
    write_xlsx(out_path, sheets)
    conn.close()
    return out_path, (n_thread, n_post, n_cm)


def _default_out(db_path):
    return os.path.join(os.path.dirname(os.path.abspath(db_path)), "tieba.xlsx")


# ---------------------------------------------------------------- CLI
HELP_TEXT = """贴吧爬虫 - 常用命令（在脚本所在目录执行）

  python crawler.py run --good --max-threads 2000 --with-comments
      抓精品帖 2000 个，含楼中楼，跑完自动导出 tieba.xlsx

  python crawler.py stats        看已经抓了多少
  python crawler.py comments     只补楼中楼（正文已抓过、楼中楼没抓全时用）
  python crawler.py export       只重新导出 Excel（不重新抓）
  python crawler.py --help       全部参数

提示：数据库和 Excel 默认落在脚本同目录，跟你在哪个目录执行无关。"""


def main():
    if len(sys.argv) == 1:
        print(HELP_TEXT)
        return
    ap = argparse.ArgumentParser(description="贴吧帖子+评论爬虫")
    ap.add_argument("cmd", nargs="?", default="run",
                    choices=["init", "list", "thread", "run", "stats", "export", "comments"])
    ap.add_argument("tid", nargs="?", type=int)
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--cookie", default=DEFAULT_COOKIE)
    ap.add_argument("--forum", default="钓鱼")
    ap.add_argument("--rate", type=float, default=1.0, help="每次请求最小间隔秒数")
    ap.add_argument("--max-pages", type=int, default=3400, help="列表翻页上限")
    ap.add_argument("--max-threads", type=int, default=None)
    ap.add_argument("--max-post-pages", type=int, default=200)
    ap.add_argument("--good", action="store_true", help="只抓精品帖 (is_good=1)")
    ap.add_argument("--with-comments", action="store_true", default=False)
    ap.add_argument("--no-comments", dest="with_comments", action="store_false")
    ap.add_argument("--out", default=None, help="Excel 输出路径，默认与数据库同目录 tieba.xlsx")
    ap.add_argument("--no-export", action="store_true", help="跑完不自动导出 Excel")
    args = ap.parse_args()

    if not os.path.exists(args.cookie):
        sys.exit("cookie 文件不存在: %s" % args.cookie)
    cookie = open(args.cookie, encoding="utf-8").read().strip()
    store = Store(args.db)
    fetcher = Fetcher(cookie, rate=args.rate)
    crawler = Crawler(store, fetcher, args.forum, good=args.good)

    try:
        if args.cmd == "init":
            store.forum(args.forum, None, args.forum, None)
            print("初始化完成:", args.db)
        elif args.cmd == "stats":
            store.stats()
        elif args.cmd == "list":
            crawler.check_login()
            crawler.crawl_list(1, args.max_pages)
            store.stats()
        elif args.cmd == "thread":
            if not args.tid:
                sys.exit("需要 tid")
            ok, ec, np_, nc = crawler.crawl_thread(args.tid, args.max_post_pages,
                                                   args.with_comments)
            print("ok=%s ec=%s posts=%d comments=%d" % (ok, ec, np_, nc))
        elif args.cmd == "run":
            crawler.check_login()
            try:
                n = crawler.run(args.max_threads, args.max_pages, args.with_comments,
                                args.max_post_pages)
            except KeyboardInterrupt:
                print("\n  已中断，先把已抓到的数据导出")
                n = -1
            print("本次完成 %d 帖" % (-1 if n < 0 else n))
            store.stats()
            if not args.no_export:
                try:
                    print("  正在导出 Excel …")
                    out, cnt = export_xlsx(args.db, args.out or _default_out(args.db))
                    print("  已导出: %s" % out)
                    print("  帖子 %d / 楼层 %d / 楼中楼 %d" % cnt)
                except Exception as e:
                    print("  [导出失败] %r，数据仍在 %s，可稍后手动 export" % (e, args.db))
        elif args.cmd == "comments":
            crawler.check_login()
            crawler.crawl_missing_comments()
            store.stats()
        elif args.cmd == "export":
            out, cnt = export_xlsx(args.db, args.out or _default_out(args.db))
            print("已导出: %s" % out)
            print("帖子 %d / 楼层 %d / 楼中楼 %d" % cnt)
    finally:
        print("HTTP 请求数: %d" % fetcher.requests)
        store.close()


if __name__ == "__main__":
    main()
#!/usr/bin/env python3
"""MQTT Hub: dashboard realtime + rule engine cho cảm biến ESP32.
Flask + SQLite + paho-mqtt. Đẩy dữ liệu realtime xuống trình duyệt bằng SSE
(không cần thư viện JS ngoài, chạy được cả khi mạng LAN không có internet)."""
import json, os, queue, sqlite3, threading, time
from datetime import datetime

import paho.mqtt.client as mqtt
from flask import Flask, Response, jsonify, redirect, render_template, request, url_for

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.getenv("DB_PATH", os.path.join(BASE, "data.db"))
MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", 1883))
MQTT_USER, MQTT_PASS = os.getenv("MQTT_USER"), os.getenv("MQTT_PASS")
AUTH_USER, AUTH_PASS = os.getenv("APP_USER"), os.getenv("APP_PASS")

app = Flask(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS topics(
  id INTEGER PRIMARY KEY, topic TEXT UNIQUE NOT NULL, name TEXT NOT NULL,
  unit TEXT DEFAULT '', json_path TEXT DEFAULT '', stale_s INTEGER DEFAULT 600,
  enabled INTEGER DEFAULT 1, last_value TEXT, last_update REAL);
CREATE TABLE IF NOT EXISTS rules(
  id INTEGER PRIMARY KEY, name TEXT NOT NULL, enabled INTEGER DEFAULT 1,
  logic TEXT DEFAULT 'AND', out_topic TEXT NOT NULL, out_true TEXT DEFAULT 'ON',
  out_false TEXT DEFAULT 'OFF', retain INTEGER DEFAULT 1, hold_s INTEGER DEFAULT 0,
  time_start TEXT DEFAULT '', time_end TEXT DEFAULT '', days TEXT DEFAULT '',
  auto_off_s INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS conds(
  id INTEGER PRIMARY KEY, rule_id INTEGER NOT NULL, topic_id INTEGER NOT NULL,
  op TEXT NOT NULL, v1 TEXT, v2 TEXT);
CREATE TABLE IF NOT EXISTS log(
  id INTEGER PRIMARY KEY, ts REAL, rule_id INTEGER, rule_name TEXT,
  out_topic TEXT, payload TEXT, note TEXT);
"""


def init_db():
    c = sqlite3.connect(DB)
    c.executescript(SCHEMA)
    try:  # nâng cấp DB cũ
        c.execute("ALTER TABLE rules ADD COLUMN auto_off_s INTEGER DEFAULT 0")
    except sqlite3.OperationalError:
        pass
    c.commit()
    c.close()


def q(sql, args=()):
    """SELECT -> list[Row]; câu lệnh khác -> lastrowid."""
    c = sqlite3.connect(DB, timeout=10)
    c.row_factory = sqlite3.Row
    try:
        cur = c.execute(sql, args)
        rows = cur.fetchall()
        c.commit()
        return rows if sql.lstrip().upper().startswith("SELECT") else cur.lastrowid
    finally:
        c.close()


# ---------- SSE ----------
listeners, llock = [], threading.Lock()


def emit(event, data):
    msg = f"event: {event}\ndata: {json.dumps(data)}\n\n"
    with llock:
        for ql in list(listeners):
            try:
                ql.put_nowait(msg)
            except queue.Full:
                listeners.remove(ql)


@app.get("/stream")
def stream():
    def gen():
        ql = queue.Queue(maxsize=200)
        with llock:
            listeners.append(ql)
        try:
            yield "retry: 3000\n\n"  # gửi ngay để trình duyệt nhận header, không phải đợi 15 giây
            while True:
                try:
                    yield ql.get(timeout=15)
                except queue.Empty:
                    yield ": ping\n\n"
        finally:
            with llock:
                if ql in listeners:
                    listeners.remove(ql)
    return Response(gen(), mimetype="text/event-stream",
                    headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


# ---------- Rule engine ----------
def num(x):
    s = str(x).strip().lower()
    if s in ("on", "true"):
        return 1.0
    if s in ("off", "false"):
        return 0.0
    try:
        return float(s)
    except ValueError:
        return None


OPS = {
    ">": lambda a, b, b2: a > b,
    ">=": lambda a, b, b2: a >= b,
    "<": lambda a, b, b2: a < b,
    "<=": lambda a, b, b2: a <= b,
    "==": lambda a, b, b2: a == b,
    "!=": lambda a, b, b2: a != b,
    "between": lambda a, b, b2: min(b, b2) <= a <= max(b, b2),
    "outside": lambda a, b, b2: not (min(b, b2) <= a <= max(b, b2)),
}
OP_LABELS = {
    ">": "lớn hơn (>)", ">=": "lớn hơn hoặc bằng (≥)", "<": "nhỏ hơn (<)",
    "<=": "nhỏ hơn hoặc bằng (≤)", "==": "bằng (=)", "!=": "khác (≠)",
    "between": "nằm trong khoảng", "outside": "nằm ngoài khoảng",
}


def check(c, t, now):
    """True / False / None (không xác định: thiếu dữ liệu hoặc dữ liệu quá cũ)."""
    if not t or t["last_value"] is None or now - (t["last_update"] or 0) > t["stale_s"]:
        return None
    op = c["op"]
    a, b, b2 = num(t["last_value"]), num(c["v1"]), num(c["v2"])
    if a is not None and b is not None:
        if op in ("between", "outside") and b2 is None:
            return None
        return OPS[op](a, b, b2)
    if op in ("==", "!="):  # so sánh chuỗi (vd "OPEN", "CLOSED")
        eq = str(t["last_value"]).strip().lower() == str(c["v1"]).strip().lower()
        return eq if op == "==" else not eq
    return None


def in_window(r, dt):
    if r["days"] and str(dt.weekday()) not in r["days"].split(","):
        return False
    s, e = r["time_start"], r["time_end"]
    if not s or not e:
        return True
    cur = dt.strftime("%H:%M")
    return (s <= cur < e) if s <= e else (cur >= s or cur < e)


def evaluate(r, conds, topics, now):
    if not in_window(r, datetime.fromtimestamp(now)):
        return False
    res = [check(c, topics.get(c["topic_id"]), now) for c in conds]
    if not res:  # không có điều kiện: rule chạy thuần theo khung giờ
        return True
    if r["logic"] == "OR":
        return True if True in res else (None if None in res else False)
    return False if False in res else (None if None in res else True)


runtime = {}  # rule_id -> {"state": bool|None, "pend": bool|None, "since": float}
rlock = threading.RLock()


def fire(r, want, now, why=""):
    payload = r["out_true"] if want else r["out_false"]
    note = ("TRUE" if want else "FALSE") + why
    if payload not in (None, ""):
        client.publish(r["out_topic"], payload, qos=1, retain=bool(r["retain"]))
    else:
        note += " (không publish)"
    q("INSERT INTO log(ts,rule_id,rule_name,out_topic,payload,note) VALUES(?,?,?,?,?,?)",
      (now, r["id"], r["name"], r["out_topic"], payload, note))
    emit("rule", {"id": r["id"], "state": want, "ts": now, "rule_name": r["name"],
                  "out_topic": r["out_topic"], "payload": payload, "note": note})


def run_rules():
    now = time.time()
    with rlock:
        topics = {t["id"]: t for t in q("SELECT * FROM topics")}
        conds = q("SELECT * FROM conds")
        for r in q("SELECT * FROM rules WHERE enabled=1"):
            rc = [c for c in conds if c["rule_id"] == r["id"]]
            st = runtime.setdefault(r["id"], {"state": None, "pend": None, "since": now,
                                              "on_at": 0, "latch": False})
            auto = r["auto_off_s"] or 0
            if st["state"] is True and auto and now - st["on_at"] >= auto:
                fire(r, False, now, f" (tự đổi sau {auto}s)")
                st["state"], st["pend"], st["latch"] = False, None, True
                continue
            want = evaluate(r, rc, topics, now)
            if want is None:
                st["pend"] = None
                continue
            if want is False:
                st["latch"] = False
            if want == st["state"] or (want and st["latch"]):
                st["pend"] = None
                continue
            if st["pend"] != want:  # bắt đầu đếm thời gian giữ ổn định
                st["pend"], st["since"] = want, now
            if now - st["since"] >= (r["hold_s"] or 0):
                fire(r, want, now)
                st["state"], st["pend"] = want, None
                if want:
                    st["on_at"] = now


def ticker():  # kiểm tra mỗi giây để rule theo giờ / hold / dữ liệu quá cũ hoạt động
    while True:
        time.sleep(1)
        try:
            run_rules()
        except Exception as e:
            print("rule error:", e)


# ---------- MQTT ----------
client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
if MQTT_USER:
    client.username_pw_set(MQTT_USER, MQTT_PASS)
subscribed, connected = set(), False


def sync_subs():
    if not connected:
        return
    want = {t["topic"] for t in q("SELECT topic FROM topics WHERE enabled=1")}
    for t in want - subscribed:
        client.subscribe(t, 1)
    for t in subscribed - want:
        client.unsubscribe(t)
    subscribed.clear()
    subscribed.update(want)


def extract(payload, path):
    if not path:
        return payload.strip()
    try:
        d = json.loads(payload)
        for k in path.split("."):
            d = d[int(k)] if isinstance(d, list) else d[k]
        return str(d)
    except Exception:
        return None


def on_connect(cl, ud, flags, rc, props=None):
    global connected
    connected = True
    subscribed.clear()
    sync_subs()
    emit("mqtt", {"connected": True})


def on_disconnect(cl, ud, flags, rc, props=None):
    global connected
    connected = False
    emit("mqtt", {"connected": False})


def on_message(cl, ud, msg):
    try:
        payload = msg.payload.decode("utf-8", "ignore")
        now = time.time()
        for t in q("SELECT * FROM topics WHERE topic=? AND enabled=1", (msg.topic,)):
            v = extract(payload, t["json_path"])
            if v is None:
                continue
            q("UPDATE topics SET last_value=?, last_update=? WHERE id=?", (v, now, t["id"]))
            emit("value", {"id": t["id"], "value": v, "ts": now})
        run_rules()
    except Exception as e:
        print("message error:", e)


client.on_connect, client.on_disconnect, client.on_message = on_connect, on_disconnect, on_message


# ---------- Web ----------
@app.before_request
def auth():
    if not AUTH_USER:
        return None
    a = request.authorization
    if not a or a.username != AUTH_USER or a.password != AUTH_PASS:
        return Response("Cần đăng nhập", 401, {"WWW-Authenticate": 'Basic realm="MQTT Hub"'})


@app.get("/")
def index():
    return redirect(url_for("dashboard"))


@app.get("/dashboard")
def dashboard():
    return render_template("dashboard.html")


@app.get("/api/state")
def api_state():
    return jsonify(
        now=time.time(), mqtt=connected,
        topics=[dict(t) for t in q("SELECT * FROM topics ORDER BY id")],
        rules=[{"id": r["id"], "name": r["name"], "enabled": r["enabled"],
                "out_topic": r["out_topic"], "state": runtime.get(r["id"], {}).get("state")}
               for r in q("SELECT * FROM rules ORDER BY id")],
        log=[dict(x) for x in q("SELECT * FROM log ORDER BY id DESC LIMIT 15")])


@app.get("/topics")
def topics_page():
    return render_template("topics.html", topics=q("SELECT * FROM topics ORDER BY id"))


@app.post("/topics/add")
def topic_add():
    f = request.form
    topic = f.get("topic", "").strip()
    if topic and not any(ch in topic for ch in "+#"):
        try:
            q("INSERT INTO topics(topic,name,unit,json_path,stale_s) VALUES(?,?,?,?,?)",
              (topic, f.get("name", "").strip() or topic, f.get("unit", "").strip(),
               f.get("json_path", "").strip(), int(f.get("stale_s") or 600)))
        except sqlite3.IntegrityError:
            pass  # topic đã tồn tại
    sync_subs()
    return redirect(url_for("topics_page"))


@app.post("/topics/<int:i>/save")
def topic_save(i):
    f = request.form
    topic = f.get("topic", "").strip()
    old = q("SELECT topic FROM topics WHERE id=?", (i,))
    if old and topic and not any(ch in topic for ch in "+#"):
        try:
            q("UPDATE topics SET topic=?,name=?,unit=?,json_path=?,stale_s=?,enabled=? WHERE id=?",
              (topic, f.get("name", "").strip() or topic, f.get("unit", "").strip(),
               f.get("json_path", "").strip(), int(f.get("stale_s") or 600),
               1 if f.get("enabled") else 0, i))
            if old[0]["topic"] != topic:
                q("UPDATE topics SET last_value=NULL,last_update=NULL WHERE id=?", (i,))
        except sqlite3.IntegrityError:
            pass
    sync_subs()
    return redirect(url_for("topics_page"))


@app.post("/topics/<int:i>/delete")
def topic_delete(i):
    q("DELETE FROM conds WHERE topic_id=?", (i,))
    q("DELETE FROM topics WHERE id=?", (i,))
    sync_subs()
    return redirect(url_for("topics_page"))


@app.get("/rules")
def rules_page():
    rs, cs = q("SELECT * FROM rules ORDER BY id"), q("SELECT * FROM conds ORDER BY id")
    return render_template(
        "rules.html", ops=OP_LABELS,
        rules=[(r, [c for c in cs if c["rule_id"] == r["id"]]) for r in rs],
        topics=q("SELECT id,name,topic FROM topics ORDER BY name"))


@app.post("/rules/save")
def rule_save():
    f = request.form
    rid = f.get("id")
    vals = (f.get("name", "").strip() or "Rule", 1 if f.get("enabled") else 0,
            "OR" if f.get("logic") == "OR" else "AND", f.get("out_topic", "").strip(),
            f.get("out_true", ""), f.get("out_false", ""), 1 if f.get("retain") else 0,
            int(f.get("hold_s") or 0), f.get("time_start", ""), f.get("time_end", ""),
            ",".join(f.getlist("days")), int(f.get("auto_off_s") or 0))
    if not vals[3]:
        return redirect(url_for("rules_page"))
    cols = "name=?,enabled=?,logic=?,out_topic=?,out_true=?,out_false=?,retain=?,hold_s=?,time_start=?,time_end=?,days=?,auto_off_s=?"
    if rid:
        q(f"UPDATE rules SET {cols} WHERE id=?", vals + (int(rid),))
        q("DELETE FROM conds WHERE rule_id=?", (int(rid),))
    else:
        rid = q("INSERT INTO rules(name,enabled,logic,out_topic,out_true,out_false,retain,hold_s,"
                "time_start,time_end,days,auto_off_s) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", vals)
    for tid, op, v1, v2 in zip(f.getlist("c_topic"), f.getlist("c_op"),
                               f.getlist("c_v1"), f.getlist("c_v2")):
        if tid and op in OPS:
            q("INSERT INTO conds(rule_id,topic_id,op,v1,v2) VALUES(?,?,?,?,?)",
              (int(rid), int(tid), op, v1.strip(), v2.strip()))
    with rlock:
        runtime.pop(int(rid), None)  # rule đã sửa -> đánh giá và đồng bộ lại từ đầu
    return redirect(url_for("rules_page"))


@app.post("/rules/<int:i>/delete")
def rule_delete(i):
    q("DELETE FROM conds WHERE rule_id=?", (i,))
    q("DELETE FROM rules WHERE id=?", (i,))
    with rlock:
        runtime.pop(i, None)
    return redirect(url_for("rules_page"))


def start():
    init_db()
    client.connect_async(MQTT_HOST, MQTT_PORT, 60)
    client.loop_start()
    threading.Thread(target=ticker, daemon=True).start()


if __name__ == "__main__":
    start()
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", 5055)), threaded=True)

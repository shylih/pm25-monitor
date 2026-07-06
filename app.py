from flask import Flask, request, jsonify, render_template_string, Response, stream_with_context, g
import sqlite3
import json
import queue
from datetime import datetime
import random
import os

app = Flask(__name__)
DB_NAME = os.path.join(os.path.dirname(os.path.abspath(__file__)), "air.db")

# SSE 客户端队列
clients = []

# -----------------------------
# 数据库工具
# -----------------------------
def get_db():
    if "db" not in g:
        g.db = sqlite3.connect(DB_NAME, check_same_thread=False)
        g.db.row_factory = sqlite3.Row
        g.db.execute("PRAGMA journal_mode=WAL;")
        g.db.execute("PRAGMA synchronous=NORMAL;")
    return g.db

@app.teardown_appcontext
def close_db(exception=None):
    db = g.pop("db", None)
    if db is not None:
        db.close()

def init_db():
    conn = sqlite3.connect(DB_NAME)
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS air_data (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            device_id TEXT NOT NULL,
            pm25 REAL NOT NULL,
            lat REAL NOT NULL,
            lng REAL NOT NULL,
            device_timestamp TEXT,
            created_at TEXT NOT NULL
        )
    """)
    cur.execute("CREATE INDEX IF NOT EXISTS idx_air_data_created_at ON air_data(created_at)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_air_data_device_id ON air_data(device_id)")
    conn.commit()
    conn.close()

# -----------------------------
# 工具函数
# -----------------------------
def now_str():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

def broadcast_event(event_data):
    """向所有 SSE 客户端广播新数据"""
    dead_clients = []
    for q in clients:
        try:
            q.put_nowait(event_data)
        except Exception:
            dead_clients.append(q)
    for q in dead_clients:
        if q in clients:
            clients.remove(q)

def normalize_payload(data):
    """标准化 ESP32 上传数据"""
    if not isinstance(data, dict):
        raise ValueError("JSON body must be object")
    if "pm25" not in data:
        raise ValueError("missing: pm25")
    device_id = str(data.get("device_id", "unknown")).strip() or "unknown"
    pm25 = float(data["pm25"])
    lat = float(data.get("lat", 30.9067))
    lng = float(data.get("lng", 121.9029))
    device_timestamp = str(data.get("timestamp", "")).strip()
    if not (-90 <= lat <= 90):
        raise ValueError("lat out of range")
    if not (-180 <= lng <= 180):
        raise ValueError("lng out of range")
    if pm25 < 0:
        raise ValueError("pm25 < 0")
    return {
        "device_id": device_id, "pm25": pm25, "lat": lat, "lng": lng,
        "device_timestamp": device_timestamp, "created_at": now_str()
    }

def row_to_dict(row):
    return {
        "id": row["id"], "device_id": row["device_id"], "pm25": row["pm25"],
        "lat": row["lat"], "lng": row["lng"],
        "timestamp": row["device_timestamp"], "created_at": row["created_at"]
    }

# -----------------------------
# 模拟设备（演示用）
# -----------------------------
MOCK_DEVICES = [
    {"device_id": "ESP32-001", "lat": 30.9067, "lng": 121.9029},
    {"device_id": "ESP32-002", "lat": 30.9075, "lng": 121.9035},
    {"device_id": "ESP32-003", "lat": 30.9058, "lng": 121.9018},
    {"device_id": "ESP32-004", "lat": 30.9082, "lng": 121.9045},
    {"device_id": "ESP32-005", "lat": 30.9060, "lng": 121.9050},
]

def seed_mock_data():
    """首次启动时插入模拟数据（云端文件系统重启会清空数据库）"""
    conn = sqlite3.connect(DB_NAME)
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM air_data")
    if cur.fetchone()[0] > 0:
        conn.close()
        return
    now = datetime.now()
    for i in range(60):
        t = now.strftime("%Y-%m-%d %H:%M:%S")
        for d in MOCK_DEVICES:
            pm25 = round(random.uniform(15, 90), 1)
            cur.execute(
                "INSERT INTO air_data (device_id, pm25, lat, lng, device_timestamp, created_at) VALUES (?,?,?,?,?,?)",
                (d["device_id"], pm25, d["lat"], d["lng"], t, t)
            )
    conn.commit()
    conn.close()
    print("[SEED] Inserted mock data for demo")

# -----------------------------
# API：上传数据
# -----------------------------
@app.route("/api/upload", methods=["POST"])
def upload():
    try:
        data = request.get_json(force=True, silent=False)
        item = normalize_payload(data)
        db = get_db()
        cur = db.cursor()
        cur.execute("""
            INSERT INTO air_data (device_id, pm25, lat, lng, device_timestamp, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
        """, (
            item["device_id"], item["pm25"], item["lat"],
            item["lng"], item["device_timestamp"], item["created_at"]
        ))
        db.commit()
        item["id"] = cur.lastrowid
        broadcast_event({"type": "new_data", "data": item})
        print(f"[UPLOAD] device_id={item['device_id']}, pm25={item['pm25']}")
        return jsonify({"status": "ok", "data": item}), 200
    except Exception as e:
        print("[ERROR]", e)
        return jsonify({"status": "error", "message": str(e)}), 400

# -----------------------------
# API：获取每台设备最新一条
# -----------------------------
@app.route("/api/latest", methods=["GET"])
def api_latest():
    db = get_db()
    cur = db.cursor()
    cur.execute("""
        SELECT a.* FROM air_data a
        INNER JOIN (SELECT device_id, MAX(id) AS max_id FROM air_data GROUP BY device_id) b
        ON a.device_id = b.device_id AND a.id = b.max_id
        ORDER BY a.id DESC
    """)
    return jsonify([row_to_dict(r) for r in cur.fetchall()])

# -----------------------------
# API：获取历史数据（热力图用）
# -----------------------------
@app.route("/api/history", methods=["GET"])
def api_history():
    limit = request.args.get("limit", default=300, type=int)
    limit = max(10, min(limit, 2000))
    db = get_db()
    cur = db.cursor()
    cur.execute("SELECT * FROM air_data ORDER BY id DESC LIMIT ?", (limit,))
    return jsonify([row_to_dict(r) for r in cur.fetchall()])

# -----------------------------
# API：SSE 实时推送
# -----------------------------
@app.route("/api/stream")
def stream():
    def event_stream():
        q = queue.Queue()
        clients.append(q)
        yield f"data: {json.dumps({'type': 'connected', 'message': 'SSE connected'}, ensure_ascii=False)}\n\n"
        try:
            while True:
                event = q.get()
                yield f"data: {json.dumps(event, ensure_ascii=False)}\n\n"
        except GeneratorExit:
            if q in clients:
                clients.remove(q)
    return Response(
        stream_with_context(event_stream()),
        mimetype="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no"
        }
    )

# -----------------------------
# API：模拟上传（演示测试用）
# -----------------------------
@app.route("/api/simulate", methods=["POST"])
def simulate():
    d = random.choice(MOCK_DEVICES)
    item = normalize_payload({
        "device_id": d["device_id"],
        "pm25": round(random.uniform(10, 95), 1),
        "lat": d["lat"],
        "lng": d["lng"],
        "timestamp": now_str()
    })
    db = get_db()
    cur = db.cursor()
    cur.execute(
        "INSERT INTO air_data (device_id, pm25, lat, lng, device_timestamp, created_at) VALUES (?,?,?,?,?,?)",
        (item["device_id"], item["pm25"], item["lat"], item["lng"],
         item["device_timestamp"], item["created_at"])
    )
    db.commit()
    item["id"] = cur.lastrowid
    broadcast_event({"type": "new_data", "data": item})
    return jsonify({"status": "ok", "data": item}), 200

# -----------------------------
# 主页
# -----------------------------
_TEMPLATE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "template.html")
with open(_TEMPLATE_PATH, "r", encoding="utf-8") as _f:
    INDEX_HTML = _f.read()

@app.route("/")
def index():
    return render_template_string(INDEX_HTML)

# -----------------------------
# 启动初始化（gunicorn import 时也会执行）
# -----------------------------
init_db()
seed_mock_data()
print("[INIT] Database initialized")

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)), debug=False, threaded=True)

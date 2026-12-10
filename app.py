import os
import json
import sqlite3
import threading
from datetime import datetime, timedelta, timezone

import math
import random
import requests
from apscheduler.schedulers.background import BackgroundScheduler
from dotenv import load_dotenv
from flask import Flask, jsonify, render_template, request

load_dotenv()
DB_PATH = os.getenv("DB_PATH", "lorawan.db")
DEMO_MODE = os.getenv("DEMO_MODE", "true").lower() == "true"

app = Flask(__name__)


def db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    conn = db()
    conn.executescript("""
    CREATE TABLE IF NOT EXISTS uplinks (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        received_at TEXT NOT NULL,
        device_id TEXT NOT NULL,
        measurement REAL,
        battery_voltage REAL,
        f_cnt INTEGER,
        sf INTEGER,
        gateway_id TEXT,
        rssi REAL,
        snr REAL
    );
    CREATE TABLE IF NOT EXISTS reference_data (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        measured_at TEXT NOT NULL,
        station_id TEXT,
        parameter TEXT NOT NULL,
        value REAL NOT NULL,
        UNIQUE(measured_at, station_id, parameter)
    );
    CREATE INDEX IF NOT EXISTS idx_uplinks_device_time ON uplinks(device_id, received_at);
    CREATE INDEX IF NOT EXISTS idx_reference_time ON reference_data(measured_at, parameter);
    """)
    conn.commit()
    conn.close()


def to_iso(value):
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat()
    return str(value)


def insert_uplink(received_at, device_id, measurement=None, battery_voltage=None,
                 f_cnt=None, sf=None, gateway_id=None, rssi=None, snr=None):
    conn = db()
    conn.execute("""
        INSERT INTO uplinks
        (received_at, device_id, measurement, battery_voltage, f_cnt, sf, gateway_id, rssi, snr)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (to_iso(received_at), device_id, measurement, battery_voltage, f_cnt, sf,
          gateway_id, rssi, snr))
    conn.commit()
    conn.close()


def insert_reference(measured_at, value, station_id="GIOS", parameter="PM2.5"):
    conn = db()
    conn.execute("""
        INSERT OR REPLACE INTO reference_data (measured_at, station_id, parameter, value)
        VALUES (?, ?, ?, ?)
    """, (to_iso(measured_at), station_id, parameter, float(value)))
    conn.commit()
    conn.close()


def seed_demo_data():
    conn = db()
    count = conn.execute("SELECT COUNT(*) FROM uplinks").fetchone()[0]
    conn.close()
    if count:
        return

    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    random.seed(42)
    f_cnt = 1000
    for hours in range(14 * 24, -1, -1):
        timestamp = now - timedelta(hours=hours)
        hour = timestamp.hour
        daily = 12 + 8 * (1 if hour in (7, 8, 19, 20) else 0)
        reference = daily + 5 * math.sin(hours / 19) + random.gauss(0, 2)
        reference = max(reference, 3)
        measurement = 0.85 * reference + 0.08 * (hour - 12) + random.gauss(0, 3)
        measurement = max(measurement, 2)
        battery = 3.95 - ((14 * 24 - hours) * 0.00015) - random.gauss(0, 0.01)
        f_cnt += 1
        gateway = "gateway-demo-1" if hours % 3 else "gateway-demo-2"
        rssi = -75 - random.randint(0, 24)
        snr = random.gauss(8, 3)
        insert_uplink(timestamp, "eui-demo-1", measurement, battery, f_cnt,
                      sf=7 + (1 if hours % 5 == 0 else 0), gateway_id=gateway,
                      rssi=float(rssi), snr=snr)
        insert_reference(timestamp, reference, parameter="PM2.5")


def fetch_gios_once():
    sensor_id = os.getenv("GIOS_SENSOR_ID")
    if not sensor_id:
        print("GIOS_SENSOR_ID is missing; skipping hourly GIOS fetch")
        return
    url = f"https://api.gios.gov.pl/pjp-api/v1/rest/data/getData/{sensor_id}"
    try:
        response = requests.get(url, timeout=20)
        response.raise_for_status()
        values = response.json().get("values", [])
        for item in reversed(values):
            if item.get("value") is not None:
                timestamp = item.get("date")
                if timestamp:
                    insert_reference(timestamp, item["value"], station_id=sensor_id,
                                     parameter="PM2.5")
                break
    except Exception as exc:
        print(f"GIOS fetch failed: {exc}")


def start_ttn_mqtt():
    host = os.getenv("TTN_HOST")
    username = os.getenv("TTN_USERNAME")
    password = os.getenv("TTN_PASSWORD")
    topic = os.getenv("TTN_TOPIC")
    if not all((host, username, password, topic)):
        print("TTN MQTT not configured; demo/HTTP API mode remains available")
        return

    import paho.mqtt.client as mqtt

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.username_pw_set(username, password)
    port = int(os.getenv("TTN_PORT", "8883"))
    if port == 8883:
        client.tls_set()

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            client.subscribe(topic)

    def on_message(client, userdata, message):
        try:
            payload = json.loads(message.payload.decode("utf-8"))
            uplink = payload.get("uplink_message", payload)
            device_id = payload.get("end_device_ids", {}).get("device_id") or "unknown"
            received = uplink.get("received_at") or payload.get("received_at") or datetime.now(timezone.utc).isoformat()
            decoded = uplink.get("decoded_payload") or {}
            measurement = next((decoded[k] for k in ("pm25", "pm2_5", "PM25", "pm10", "measurement") if k in decoded), None)
            battery = next((decoded[k] for k in ("battery_voltage", "battery", "voltage") if k in decoded), None)
            settings = uplink.get("settings") or {}
            metadata = uplink.get("rx_metadata") or []
            gateway = metadata[0].get("gateway_ids", {}).get("gateway_id") if metadata else None
            rssi = metadata[0].get("rssi") if metadata else None
            snr = metadata[0].get("snr") if metadata else None
            sf = (uplink.get("settings") or {}).get("data_rate", {}).get("lora", {}).get("spreading_factor")
            f_cnt = uplink.get("f_cnt")
            insert_uplink(received, device_id, measurement, battery, f_cnt, sf,
                          gateway, rssi, snr)
        except Exception as exc:
            print(f"Invalid TTN uplink: {exc}")

    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(host, port)
    threading.Thread(target=client.loop_forever, daemon=True).start()


@app.route("/")
def dashboard():
    return render_template("dashboard.html")


@app.route("/api/devices")
def devices():
    conn = db()
    rows = conn.execute("SELECT DISTINCT device_id FROM uplinks ORDER BY device_id").fetchall()
    conn.close()
    return jsonify([{"device_id": row["device_id"]} for row in rows])


@app.route("/api/series")
def series():
    device_id = request.args.get("device_id")
    hours = int(request.args.get("hours", 24))
    since = datetime.now(timezone.utc) - timedelta(hours=hours)
    conn = db()
    sensor_rows = conn.execute("""
        SELECT strftime('%Y-%m-%dT%H:00:00', received_at) AS bucket,
               AVG(measurement) AS value
        FROM uplinks
        WHERE device_id=? AND received_at>=?
        GROUP BY bucket ORDER BY bucket
    """, (device_id, since.isoformat())).fetchall()
    ref_rows = conn.execute("""
        SELECT strftime('%Y-%m-%dT%H:00:00', measured_at) AS bucket,
               AVG(value) AS value
        FROM reference_data WHERE measured_at>=? AND parameter='PM2.5'
        GROUP BY bucket ORDER BY bucket
    """, (since.isoformat(),)).fetchall()
    conn.close()
    sensor = {row["bucket"]: row["value"] for row in sensor_rows}
    reference = {row["bucket"]: row["value"] for row in ref_rows}
    labels = sorted(set(sensor) | set(reference))
    return jsonify({
        "labels": labels,
        "sensor": [sensor.get(label) for label in labels],
        "reference": [reference.get(label) for label in labels],
    })


@app.route("/api/nodes")
def nodes():
    conn = db()
    devices = conn.execute("SELECT DISTINCT device_id FROM uplinks").fetchall()
    result = []
    since = datetime.now(timezone.utc) - timedelta(hours=24)
    for device_row in devices:
        device_id = device_row["device_id"]
        last = conn.execute("""
            SELECT received_at, battery_voltage FROM uplinks
            WHERE device_id=? ORDER BY received_at DESC LIMIT 1
        """, (device_id,)).fetchone()
        counts = conn.execute("""
            SELECT COUNT(DISTINCT f_cnt) AS received,
                   MIN(f_cnt) AS minimum,
                   MAX(f_cnt) AS maximum
            FROM uplinks WHERE device_id=? AND f_cnt IS NOT NULL
              AND received_at>=?
        """, (device_id, since.isoformat())).fetchone()
        pdr = None
        if counts["received"] and counts["minimum"] is not None:
            expected = counts["maximum"] - counts["minimum"] + 1
            pdr = round(100 * counts["received"] / expected, 1)
        result.append({
            "device_id": device_id,
            "last_uplink": last["received_at"] if last else None,
            "pdr": pdr,
            "battery_voltage": round(last["battery_voltage"], 3) if last and last["battery_voltage"] is not None else None,
        })
    conn.close()
    return jsonify(result)


@app.route("/api/radio")
def radio():
    conn = db()
    rows = conn.execute("""
        SELECT gateway_id, COUNT(*) AS uplinks,
               AVG(rssi) AS rssi, AVG(snr) AS snr
        FROM uplinks WHERE gateway_id IS NOT NULL
        GROUP BY gateway_id ORDER BY uplinks DESC
    """).fetchall()
    conn.close()
    return jsonify([{**dict(row),
                     "rssi": round(row["rssi"], 1) if row["rssi"] is not None else None,
                     "snr": round(row["snr"], 1) if row["snr"] is not None else None}
                    for row in rows])


@app.route("/api/ml/calibration")
def ml_calibration():
    conn = db()
    rows = conn.execute("""
        SELECT s.time, s.sensor_pm, r.reference_pm
        FROM (
            SELECT strftime('%Y-%m-%dT%H:00:00', received_at) AS time,
                   AVG(measurement) AS sensor_pm
            FROM uplinks GROUP BY time
        ) s JOIN (
            SELECT strftime('%Y-%m-%dT%H:00:00', measured_at) AS time,
                   AVG(value) AS reference_pm
            FROM reference_data WHERE parameter='PM2.5'
            GROUP BY time
        ) r ON s.time=r.time
        WHERE s.sensor_pm IS NOT NULL AND r.reference_pm IS NOT NULL
        ORDER BY s.time
    """).fetchall()
    conn.close()
    data = [(row["sensor_pm"], row["reference_pm"]) for row in rows]
    if len(data) < 10:
        return jsonify({"error": "Za mało danych do treningu (minimum 10 godzinnych obserwacji)."})

    split = int(len(data) * 0.7)
    train = data[:split]
    test = data[split:]
    x_train = [row[0] for row in train]
    y_train = [row[1] for row in train]
    x_test = [row[0] for row in test]
    y_test = [row[1] for row in test]

    x_mean = sum(x_train) / len(x_train)
    y_mean = sum(y_train) / len(y_train)
    denominator = sum((x - x_mean) ** 2 for x in x_train)
    slope = sum((x - x_mean) * (y - y_mean) for x, y in zip(x_train, y_train)) / denominator if denominator else 0
    intercept = y_mean - slope * x_mean

    ml_prediction = [slope * x + intercept for x in x_test]
    naive_prediction = [y_mean] * len(y_test)

    def mae(actual, predicted):
        return sum(abs(a - p) for a, p in zip(actual, predicted)) / len(actual)

    def rmse(actual, predicted):
        return math.sqrt(sum((a - p) ** 2 for a, p in zip(actual, predicted)) / len(actual))

    r2_mean = sum(y_test) / len(y_test)
    ss_res = sum((a - p) ** 2 for a, p in zip(y_test, ml_prediction))
    ss_tot = sum((a - r2_mean) ** 2 for a in y_test)
    r2 = 1 - ss_res / ss_tot if ss_tot else 0

    return jsonify({
        "train_rows": len(train),
        "test_rows": len(test),
        "ml": {"mae": round(mae(y_test, ml_prediction), 3),
                "rmse": round(rmse(y_test, ml_prediction), 3),
                "r2": round(r2, 3)},
        "naive": {"mae": round(mae(y_test, naive_prediction), 3),
                  "rmse": round(rmse(y_test, naive_prediction), 3)},
    })


init_db()
if DEMO_MODE:
    seed_demo_data()

scheduler = BackgroundScheduler()
scheduler.add_job(fetch_gios_once, "interval", hours=1, id="gios_hourly")
scheduler.start()
start_ttn_mqtt()


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000, debug=True)

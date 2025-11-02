from flask import Flask, request, render_template, Response
import paho.mqtt.client as mqtt
import threading
import queue
import json
import os
import time

app = Flask(__name__)
app.config['UPLOAD_FOLDER'] = "./certs"

message_queue = queue.Queue()
log_queue = queue.Queue()

MQTT_BROKER = "afpycodp5dxkh-ats.iot.us-east-1.amazonaws.com"
MQTT_PORT = 8883
TOPIC_SUB = "esp32/pub"

cert_files = {"root": None, "cert": None, "key": None}


def on_connect(client, userdata, flags, rc):
    log_queue.put("✅ MQTT Connected")
    client.subscribe(TOPIC_SUB)


def on_message(client, userdata, msg):
    try:
        payload = msg.payload.decode()
        data = json.loads(payload)
        log_queue.put(f"📨 Received: {data}")
        message_queue.put(json.dumps(data))
    except:
        log_queue.put("❌ Invalid JSON Received")


def mqtt_thread():
    while True:
        if not all(cert_files.values()):
            log_queue.put("⏳ Waiting for certificate upload...")
            time.sleep(3)
            continue

        try:
            client = mqtt.Client()

            client.tls_set(
                ca_certs=cert_files["root"],
                certfile=cert_files["cert"],
                keyfile=cert_files["key"]
            )

            client.on_connect = on_connect
            client.on_message = on_message

            log_queue.put("🔌 Connecting to AWS IoT MQTT...")
            client.connect(MQTT_BROKER, MQTT_PORT, 60)
            client.loop_forever()

        except Exception as e:
            log_queue.put(f"❌ MQTT connection failed: {e}")
            time.sleep(5)


# Start MQTT thread
threading.Thread(target=mqtt_thread, daemon=True).start()


@app.route("/")
def home():
    return render_template("upload.html")


@app.route("/upload", methods=["POST"])
def upload():
    try:
        root = request.files.get("root")
        crt = request.files.get("cert")
        key = request.files.get("key")

        if not os.path.exists(app.config['UPLOAD_FOLDER']):
            os.makedirs(app.config['UPLOAD_FOLDER'])

        root_path = os.path.join(app.config['UPLOAD_FOLDER'], root.filename)
        crt_path = os.path.join(app.config['UPLOAD_FOLDER'], crt.filename)
        key_path = os.path.join(app.config['UPLOAD_FOLDER'], key.filename)

        root.save(root_path)
        crt.save(crt_path)
        key.save(key_path)

        cert_files["root"] = root_path
        cert_files["cert"] = crt_path
        cert_files["key"] = key_path

        # ✅ Auto redirect to dashboard — No extra click!
        return """
            <script>
                alert("✅ Certificates Uploaded Successfully! Redirecting to Dashboard...");
                window.location.href = "/dashboard";
            </script>
        """

    except Exception as e:
        return f"<h2>❌ Upload Failed: {str(e)}</h2>"


@app.route("/dashboard")
def dashboard():
    return render_template("dashboard.html")


@app.route("/stream_data")
def stream_data():
    def stream():
        while True:
            data = message_queue.get()
            yield f"data: {data}\n\n"

    return Response(stream(), mimetype="text/event-stream")


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)

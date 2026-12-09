import sys, traceback
from flask import Flask, jsonify

info = {"py": sys.version.split()[0]}
try:
    from musicdl import musicdl  # noqa: F401
    info["musicdl"] = "ok"
except Exception:
    info["musicdl"] = "fail"
    info["tb"] = traceback.format_exc()[-1800:]

app = Flask(__name__)


@app.route("/api/ping")
@app.route("/")
def ping():
    return jsonify(ok=True, info=info)


handler = app
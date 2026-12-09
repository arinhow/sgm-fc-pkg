import json
import sys


def handler(environ, start_response):
    body = json.dumps({
        "ok": True,
        "path": environ.get("PATH_INFO"),
        "method": environ.get("REQUEST_METHOD"),
        "py": sys.version.split()[0],
        "wsgi": environ.get("wsgi.input") is not None,
    }).encode()
    start_response("200 OK", [("Content-Type", "application/json"),
                              ("Content-Length", str(len(body)))])
    return [body]
import os
import sys

from alibabacloud_tea_openapi import models as open_api_models
from alibabacloud_fc20230330.client import Client
from alibabacloud_fc20230330 import models as fc_models

ak = os.environ["ALIBABA_CLOUD_ACCESS_KEY_ID"].strip()
sk = os.environ["ALIBABA_CLOUD_ACCESS_KEY_SECRET"].strip()
cfg = open_api_models.Config(access_key_id=ak, access_key_secret=sk)
tok = (os.environ.get("ALIBABA_CLOUD_SECURITY_TOKEN") or "").strip()
if tok:
    cfg.security_token = tok
cfg.endpoint = "fcv3.cn-beijing.aliyuncs.com"
cfg.read_timeout = 300000
c = Client(cfg)

path = sys.argv[1] if len(sys.argv) > 1 else "/api/ping"
req = fc_models.InvokeFunctionRequest(
    body=b"",
    log_type="Tail",
    headers={"x-fc-invocation-type": "Sync"},
)
r = c.invoke_function("soundtrack", req)
print("=== body ===")
try:
    print(r.body.decode("utf-8", "replace")[:1500] if isinstance(r.body, bytes) else str(r.body)[:1500])
except Exception as e:
    print("body print err", e)
print("=== headers ===")
h = getattr(r, "headers", None)
if h:
    for k, v in dict(h).items():
        lk = str(k).lower()
        if lk.startswith("x-fc"):
            print(k, "=", str(v)[:2000])
else:
    print("no headers attr", [a for a in dir(r) if not a.startswith("_")])
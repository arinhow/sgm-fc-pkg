import json
import os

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

fields = [f["name"] for f in fc_models.InvokeFunctionRequest._attribute_map["fields"]]
print("REQ FIELDS:", fields, flush=True)

kw = {}
if "body" in fields:
    kw["body"] = b""
for cand in ("log_type", "x_fc_log_type"):
    if cand in fields:
        kw[cand] = "Tail"
if "qualifier" in fields:
    kw["qualifier"] = "LATEST"

r = c.invoke_function("soundtrack", fc_models.InvokeFunctionRequest(**kw))
print("--- resp attrs:", [a for a in dir(r) if not a.startswith("_")], flush=True)
body = getattr(r, "body", None)
if isinstance(body, bytes):
    print("BODY:", body.decode("utf-8", "replace")[:1200])
else:
    print("BODY:", str(body)[:1200])
h = getattr(r, "headers", None) or {}
for k, v in dict(h).items():
    lk = str(k).lower()
    if lk.startswith("x-fc"):
        print(str(k), "=", str(v)[:3000])
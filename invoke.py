import inspect
import os

from alibabacloud_tea_openapi import models as open_api_models
from alibabacloud_fc20230330.client import Client
from alibabacloud_fc20230330 import models as fc_models
from alibabacloud_tea_util import models as util_models

ak = os.environ["ALIBABA_CLOUD_ACCESS_KEY_ID"].strip()
sk = os.environ["ALIBABA_CLOUD_ACCESS_KEY_SECRET"].strip()
cfg = open_api_models.Config(access_key_id=ak, access_key_secret=sk)
tok = (os.environ.get("ALIBABA_CLOUD_SECURITY_TOKEN") or "").strip()
if tok:
    cfg.security_token = tok
cfg.endpoint = "fcv3.cn-beijing.aliyuncs.com"
cfg.read_timeout = 300000
c = Client(cfg)

print("SIG:", str(inspect.signature(fc_models.InvokeFunctionRequest.__init__))[:400], flush=True)

req = fc_models.InvokeFunctionRequest(body=b"")
opts = util_models.RuntimeOptions(headers={"x-fc-log-type": "Tail"})
try:
    r = c.invoke_function_with_options("soundtrack", req, opts)
except Exception as e:
    print("invoke err:", type(e).__name__, str(e)[:600])
    raise SystemExit

body = getattr(r, "body", None)
if isinstance(body, bytes):
    print("BODY:", body.decode("utf-8", "replace")[:2000])
else:
    print("BODY:", str(body)[:2000])

h = getattr(r, "headers", None) or {}
for k, v in dict(h).items():
    lk = str(k).lower()
    if "fc" in lk:
        print(str(k), "=", str(v)[:3000])
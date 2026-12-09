import base64
import os
import sys

from alibabacloud_tea_openapi import models as open_api_models
from alibabacloud_fc20230330.client import Client
from alibabacloud_fc20230330 import models as fc_models

zp = sys.argv[1]
ak = os.environ["ALIBABA_CLOUD_ACCESS_KEY_ID"].strip()
sk = os.environ["ALIBABA_CLOUD_ACCESS_KEY_SECRET"].strip()
cfg = open_api_models.Config(access_key_id=ak, access_key_secret=sk)
tok = (os.environ.get("ALIBABA_CLOUD_SECURITY_TOKEN") or "").strip()
if tok:
    cfg.security_token = tok
cfg.endpoint = "fcv3.cn-beijing.aliyuncs.com"
cfg.connect_timeout = 60000
cfg.read_timeout = 600000
cfg.autoretry = False
c = Client(cfg)

b64 = base64.b64encode(open(zp, "rb").read()).decode()
print(f"zip {os.path.getsize(zp)/1024:.1f} KB -> b64 {len(b64)/1024:.1f} KB", flush=True)
up = fc_models.UpdateFunctionInput(
    runtime="python3.12",
    handler="app.handler",
    memory_size=1024,
    cpu=0.5,
    timeout=120,
    instance_concurrency=10,
    code=fc_models.InputCodeLocation(zip_file=b64),
)
r = c.update_function("soundtrack", fc_models.UpdateFunctionRequest(body=up))
print("PUSHED", getattr(r.body, "function_name", ""), getattr(r.body, "last_update_status", ""))
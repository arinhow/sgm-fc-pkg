import base64
import json
import os
import sys
import time

from alibabacloud_tea_openapi import models as open_api_models
from alibabacloud_fc20230330.client import Client
from alibabacloud_fc20230330 import models as fc_models

ZIP = sys.argv[1]
FUNC = sys.argv[2] if len(sys.argv) > 2 else "sgt"

ak = os.environ["ALIBABA_CLOUD_ACCESS_KEY_ID"].strip()
sk = os.environ["ALIBABA_CLOUD_ACCESS_KEY_SECRET"].strip()
cfg = open_api_models.Config(access_key_id=ak, access_key_secret=sk)
tok = (os.environ.get("ALIBABA_CLOUD_SECURITY_TOKEN") or "").strip()
if tok:
    cfg.security_token = tok
cfg.endpoint = "fcv3." + (os.environ.get("SGM_REGION") or "cn-beijing") + ".aliyuncs.com"
cfg.connect_timeout = 60000
cfg.read_timeout = 600000
cfg.autoretry = False
c = Client(cfg)

b64 = base64.b64encode(open(ZIP, "rb").read()).decode()
code = fc_models.InputCodeLocation(zip_file=b64)
body = fc_models.CreateFunctionInput(
    function_name=FUNC,
    description="probe",
    runtime="python3.12",
    handler="app.handler",
    memory_size=512,
    cpu=0.5,
    disk_size=512,
    timeout=60,
    code=code,
    internet_access=True,
)
try:
    r = c.create_function(fc_models.CreateFunctionRequest(body=body))
    print("created", r.body.function_name)
except Exception as e:
    print("create err", type(e).__name__, str(e)[:300])

tcfg = json.dumps({"authType": "anonymous",
                   "methods": ["GET", "POST", "PUT", "DELETE", "HEAD", "OPTIONS"]})
tbody = fc_models.CreateTriggerInput(trigger_name="t1", trigger_type="http",
                                    trigger_config=tcfg, description="p")
try:
    c.create_trigger(FUNC, fc_models.CreateTriggerRequest(body=tbody))
    print("trigger ok")
except Exception as e:
    print("trigger err", str(e)[:300])

time.sleep(3)
t = c.get_trigger(FUNC, "t1")
ht = getattr(t.body, "http_trigger", None)
print("URL=" + str(getattr(ht, "url_internet", None)))
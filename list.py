import inspect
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
cfg.read_timeout = 60000
c = Client(cfg)

print("Function sig:", str(inspect.signature(fc_models.Function.__init__))[:700], flush=True)

r = c.list_functions(fc_models.ListFunctionsRequest(limit=50))
for f in r.body.functions:
    print("---", f.function_name, "|", f.runtime, "|", f.handler,
          "| type:", getattr(f, "function_type", None),
          "| state:", getattr(f, "state", None),
          "| upd:", getattr(f, "last_update_status", None),
          "| stateReason:", getattr(f, "state_reason", None),
          "| size:", getattr(f, "code_size", None))
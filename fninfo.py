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

b = c.get_function("soundtrack", fc_models.GetFunctionRequest()).body
for k in ("function_name", "runtime", "handler", "memory_size", "cpu", "timeout",
          "instance_concurrency", "disk_size", "code_size", "code_checksum",
          "last_update_status", "state", "state_reason", "state_reason_code",
          "internet_access", "custom_health_check_config"):
    print(k, "=", getattr(b, k, None))
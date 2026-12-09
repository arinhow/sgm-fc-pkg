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

for fn in ("alger-music", "soundtrack", "sgtest"):
    try:
        r = c.list_triggers(fn, fc_models.ListTriggersRequest(limit=20))
    except Exception as e:
        print(fn, "list err", str(e)[:150])
        continue
    for t in (r.body.triggers or []):
        ht = getattr(t, "http_trigger", None)
        print(fn, "|", t.trigger_name, "|", t.trigger_type, "|status:", getattr(t, "status", None),
              "|qual:", getattr(t, "qualifier", None),
              "|url:", getattr(ht, "url_internet", None) if ht else None,
              "|disable:", getattr(ht, "disable_url_internet", None) if ht else None)
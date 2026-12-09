"""检查 soundtrack 函数与触发器，缺触发器就补上，并打印公网地址。"""
import json
import os

from alibabacloud_tea_openapi import models as open_api_models
from alibabacloud_fc20230330.client import Client
from alibabacloud_fc20230330 import models as fc_models

FUNC = os.environ.get("SGM_FUNC", "soundtrack")
REGION = os.environ.get("SGM_REGION", "cn-beijing")

ak = (os.environ.get("ALI_AK") or os.environ.get("ALIBABA_CLOUD_ACCESS_KEY_ID") or "").strip()
sk = (os.environ.get("ALI_SK") or os.environ.get("ALIBABA_CLOUD_ACCESS_KEY_SECRET") or "").strip()
cfg = open_api_models.Config(access_key_id=ak, access_key_secret=sk)
cfg.endpoint = os.environ.get("SGM_EP") or f"fcv3.{REGION}.aliyuncs.com"
cfg.connect_timeout = 60000
cfg.read_timeout = 300000
client = Client(cfg)


def log(*a):
    print(*a, flush=True)


def show():
    r = client.get_function(FUNC, fc_models.GetFunctionRequest())
    b = r.body
    log("函数:", b.function_name, "| runtime:", b.runtime, "| handler:", b.handler,
        "| mem:", b.memory_size, "| cpu:", getattr(b, "cpu", None), "| timeout:", b.timeout)
    try:
        ts = client.list_triggers(FUNC, fc_models.ListTriggersRequest())
        items = getattr(ts.body, "triggers", []) or []
        log("触发器数量:", len(items))
        for t in items:
            log("  -", t.trigger_name, t.trigger_type, json.dumps(getattr(t, "trigger_config", ""), ensure_ascii=False)[:120])
            ht = getattr(t, "http_trigger", None)
            if ht:
                log("    url_internet =", ht.url_internet)
                log("    url_intranet =", getattr(ht, "url_intranet", None))
    except Exception as e:
        log("list_triggers 失败:", type(e).__name__, str(e)[:300])


def add_trigger():
    body = fc_models.CreateTriggerInput(
        trigger_name="defaultTrigger",
        trigger_type="http",
        trigger_config=json.dumps(
            {"authType": "anonymous",
             "methods": ["GET", "POST", "PUT", "DELETE", "HEAD", "OPTIONS"]}
        ),
        description="public http trigger",
        qualifier="LATEST",
    )
    try:
        client.create_trigger(FUNC, "defaultTrigger", fc_models.CreateTriggerRequest(body=body))
        log("触发器创建成功")
    except Exception as e:
        log("create_trigger 失败:", type(e).__name__, str(e)[:400])


if __name__ == "__main__":
    show()
    add_trigger()
    log("---- 复查 ----")
    show()
    log("DONE")
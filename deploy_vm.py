"""在阿里云 Cloud Shell 内把 声轨音乐 后端部署到 FC 3.0（Python 3.12 Web 函数）。

凭据复用 Cloud Shell 注入的 ALIBABA_CLOUD_ACCESS_KEY_ID / ALIBABA_CLOUD_ACCESS_KEY_SECRET。
"""
import base64
import json
import os
import sys
import time

from alibabacloud_tea_openapi import models as open_api_models
from alibabacloud_fc20230330.client import Client
from alibabacloud_fc20230330 import models as fc_models

ZIP = os.environ.get("SGM_ZIP", "/tmp/sc.zip")
FUNC = os.environ.get("SGM_FUNC", "soundtrack")
REGION = os.environ.get("SGM_REGION", "cn-beijing")

ak = (os.environ.get("ALI_AK") or os.environ.get("ALIBABA_CLOUD_ACCESS_KEY_ID") or "").strip()
sk = (os.environ.get("ALI_SK") or os.environ.get("ALIBABA_CLOUD_ACCESS_KEY_SECRET") or "").strip()
token = (os.environ.get("ALI_STS") or os.environ.get("ALIBABA_CLOUD_SECURITY_TOKEN") or "").strip()
if not ak or not sk:
    sys.exit("没有可用的 AccessKey 环境变量")

cfg = open_api_models.Config(access_key_id=ak, access_key_secret=sk)
if token:
    cfg.security_token = token
cfg.endpoint = os.environ.get("SGM_EP") or f"fcv3.{REGION}.aliyuncs.com"
cfg.connect_timeout = 60000
cfg.read_timeout = 600000
cfg.autoretry = False
client = Client(cfg)


def log(*a):
    print(*a, flush=True)


def retry(fn, name, times=2):
    last = None
    for i in range(times):
        try:
            return fn()
        except Exception as e:
            msg = str(e)
            log(f"      {name} 第 {i+1} 次失败：{type(e).__name__} {msg[:160]}")
            last = e
            if any(k in msg for k in ("InvalidArgument", "FunctionNotFound", "already exist", "EntityAlreadyExists")):
                raise
            time.sleep(3)
    raise last


def create_or_update():
    size = os.path.getsize(ZIP)
    log(f"[1/3] 代码包 {size/1024/1024:.1f} MB -> base64 …")
    b64 = base64.b64encode(open(ZIP, "rb").read()).decode()
    log(f"      base64 {len(b64)/1024/1024:.1f} MB")
    code = fc_models.InputCodeLocation(zip_file=b64)

    body = fc_models.CreateFunctionInput(
        function_name=FUNC,
        description="声轨音乐 musicdl 后端 (Flask WSGI)",
        runtime="python3.12",
        handler="app.handler",
        memory_size=1024,
        cpu=0.5,
        timeout=120,
        instance_concurrency=10,
        disk_size=512,
        code=code,
        environment_variables={"PYTHONUNBUFFERED": "1"},
        internet_access=True,
    )
    try:
        r = retry(lambda: client.create_function(fc_models.CreateFunctionRequest(body=body)), "create")
        log("[2/3] 已创建函数:", r.body.function_name)
    except Exception as e:
        log("[2/3] 创建失败，改走更新：", type(e).__name__, str(e)[:200])
        up = fc_models.UpdateFunctionInput(
            description="声轨音乐 musicdl 后端 (Flask WSGI)",
            runtime="python3.12",
            handler="app.handler",
            memory_size=1024,
            cpu=0.5,
            timeout=120,
            instance_concurrency=10,
            code=code,
        )
        retry(lambda: client.update_function(FUNC, fc_models.UpdateFunctionRequest(body=up)), "update")
        log("      已更新函数代码")


def ensure_trigger():
    cfg_json = json.dumps(
        {"authType": "anonymous",
         "methods": ["GET", "POST", "PUT", "DELETE", "HEAD", "OPTIONS"]}
    )
    try:
        tbody = fc_models.CreateTriggerInput(
            trigger_name="defaultTrigger",
            trigger_type="http",
            trigger_config=cfg_json,
            description="public http",
        )
        client.create_trigger(FUNC, "defaultTrigger", fc_models.CreateTriggerRequest(body=tbody))
        log("[3/3] 已创建 HTTP 触发器（无需认证）")
    except Exception as e:
        log("[3/3] 触发器已存在或创建失败：", str(e)[:250])

    time.sleep(2)
    t = client.get_trigger(FUNC, "defaultTrigger")
    http = getattr(t.body, "http_trigger", None)
    url = getattr(http, "url_internet", None)
    log("URL_INTERNET=" + str(url))
    return url


if __name__ == "__main__":
    create_or_update()
    ensure_trigger()
    log("DONE")
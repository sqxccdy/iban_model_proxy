"""Model provider, endpoint, and capability rules."""

import asyncio
import json
import re
import socket
import struct
from base64 import b64encode
from ipaddress import IPv6Address, ip_address, ip_network
from math import isfinite
from zlib import compress, crc32

import aiohttp
from aiohttp.resolver import ThreadedResolver
from yarl import URL


COMMON_MODEL_KINDS = ("LLM", "VLM", "Embedding")
SCENES = {
    "pipeline": (*COMMON_MODEL_KINDS, "MinerU"),
    "knowledge": COMMON_MODEL_KINDS,
    "agent": COMMON_MODEL_KINDS,
}

PROVIDERS = {
    "qwen": ("阿里云百炼", "cloud", "https://dashscope.aliyuncs.com/compatible-mode/v1"),
    "openai": ("OpenAI", "cloud", "https://api.openai.com/v1"),
    "deepseek": ("DeepSeek", "cloud", "https://api.deepseek.com"),
    "minimax": ("MiniMax", "cloud", "https://api.minimaxi.com/v1"),
    "stepfunplan": ("阶跃星辰 · Step Plan", "cloud", "https://api.stepfun.com/step_plan/v1"),
    "stepfun": ("阶跃星辰 · 按量调用", "cloud", "https://api.stepfun.com/v1"),
    "kimi": ("Kimi（月之暗面）", "cloud", "https://api.moonshot.cn/v1"),
    "ark": ("火山方舟", "cloud", "https://ark.cn-beijing.volces.com/api/v3"),
    "tencent": ("腾讯云 TokenHub", "cloud", "https://tokenhub.tencentmaas.com/v1"),
    "qianfan": ("百度千帆", "cloud", "https://qianfan.baidubce.com/v2"),
    "gemini": ("Google Gemini", "cloud", "https://generativelanguage.googleapis.com/v1beta/openai"),
    "siliconflow": ("硅基流动", "cloud", "https://api.siliconflow.cn/v1"),
    "zhipu": ("智谱 GLM", "cloud", "https://open.bigmodel.cn/api/paas/v4"),
    "openrouter": ("OpenRouter", "cloud", "https://openrouter.ai/api/v1"),
    "customcloud": ("其他 OpenAI 兼容云平台", "cloud", ""),
    "ollama": ("Ollama", "local", "http://localhost:11434/v1"),
    "lmstudio": ("LM Studio", "local", "http://localhost:1234/v1"),
    "custom": ("本地服务", "local", ""),
    "mineru": ("MinerU 服务", "local", ""),
}

ENDPOINTS = {
    "/v1/chat/completions": "/chat/completions",
    "/v1/embeddings": "/embeddings",
    "/v1/responses": "/responses",
    "/file_parse": "/file_parse",
}

PUBLIC_IPV6_UNICAST = ip_network("2000::/3")
PUBLIC_ORIGIN_REQUIRED = "Use a public HTTP or HTTPS upstream, or an allowlisted origin"
UNSUPPORTED_CATALOG_STATUSES = {404, 405, 501}
DASHSCOPE_HOSTS = {
    "dashscope.aliyuncs.com", "dashscope-intl.aliyuncs.com", "dashscope-us.aliyuncs.com",
}
DASHSCOPE_CAPABILITIES = {"LLM": ("TG",), "VLM": ("VU",), "Embedding": ("TR", "ME")}
OPENROUTER_MODALITIES = {
    "LLM": {"output_modalities": "text"},
    "VLM": {"input_modalities": "image", "output_modalities": "text"},
    "Embedding": {"output_modalities": "embeddings"},
}
MODEL_TEST_PAYMENT_CODES = {
    "402", "payment_required", "insufficient_balance", "insufficient_credits", "credit_balance_exhausted",
    "insufficient_user_quota", "balance_not_enough", "balancenotenough",
    "billing_hard_limit_reached", "organization_spend_limit_exceeded", "project_spend_limit_exceeded",
    "organization_usage_limit_exceeded", "arrearage", "isv.out_of_service", "accountoverdueerror",
    "prepaidbilloverdue", "postpaidbilloverdue", "budgetlimitexceeded",
}
MODEL_TEST_PAYMENT_PREFIXES = (
    "insufficient balance", "insufficient credits", "this request requires more credits",
    "access denied, please make sure your account is in good standing", "余额不足", "账户余额不足",
    "账户欠费", "账号欠费", "用户额度不足",
)
MODEL_TEST_PAYMENT_MESSAGE = "模型服务余额不足或已达到计费上限。请充值、调整计费限额，或更换余额充足的 API Key 后重试。"
GENERATIVE_REQUEST_PATHS = ("/v1/chat/completions", "/v1/responses")
QWEN_COMPATIBLE_PROVIDERS = {"qwen", "custom", "customcloud"}
FIXED_QWEN_VARIANT = re.compile(r"[-:](?:thinking|instruct|ocr|tts|asr)(?:[-:]|$)")
GPT_OPTIONAL_REASONING = re.compile(
    r"gpt-5\.(?:1|2|4|5|6)(?:-(?:mini|nano|sol|terra|luna))?(?:-\d{4}-\d{2}-\d{2})?"
)


class ConfigError(Exception):
    def __init__(self, message, *, status=422, code="invalid_config", field=None, **details):
        super().__init__(message)
        self.status = status
        self.body = {"error": str(self), "code": code, **details}
        if field:
            self.body["field"] = field


def parse_http_url(value):
    if not isinstance(value, str) or not value.strip() or any(ord(char) < 33 for char in value):
        raise ValueError("invalid URL")
    url = URL(value)
    if (
        url.scheme not in {"http", "https"} or not url.host or url.user is not None
        or url.query_string or url.fragment or "?" in value or "#" in value or "\\" in value
    ):
        raise ValueError("invalid URL")
    url.origin()  # Validate the port and authority too.
    return url


def allowed_origins(value):
    origins = set()
    for entry in filter(None, map(str.strip, value.split(","))):
        url = parse_http_url(entry)
        if url.path != "/":
            raise ValueError("allowed_origins must contain HTTP origins without paths")
        origins.add(url.origin())
    return origins


def uses_public_upstream(base_url, extra_origins):
    return False


def is_public_address(address):
    try:
        ip = ip_address(address)
    except ValueError:
        return False
    if isinstance(ip, IPv6Address):
        if ip.scope_id:
            return False
        if ip.ipv4_mapped:
            ip = ip.ipv4_mapped
        elif ip not in PUBLIC_IPV6_UNICAST or ip.sixtofour or ip.teredo:
            return False
    return ip.is_global and not (ip.is_multicast or ip.is_reserved)


def is_public_host_candidate(host):
    host = host.rstrip(".")
    try:
        ip_address(host)
    except ValueError:
        # Some HTTP clients or resolver versions treat noncanonical IPv4 as a literal.
        if ":" in host or host.replace(".", "").isdigit():
            return False
        try:
            socket.inet_aton(host)
        except OSError:
            return "." in host and not host.endswith((".localhost", ".local"))
        return False
    return is_public_address(host)


class NonPublicUpstreamAddress(OSError):
    pass


class PublicUpstreamResolver(ThreadedResolver):
    async def resolve(self, host, port=0, family=socket.AF_UNSPEC):
        addresses = await super().resolve(host, port, family)
        # Return the checked numeric addresses directly to the connector.
        if not addresses or any(not is_public_address(result["host"]) for result in addresses):
            raise NonPublicUpstreamAddress(PUBLIC_ORIGIN_REQUIRED)
        return addresses

    async def validate(self, base_url, field):
        url = URL(base_url)
        host = url.raw_host
        if is_public_address(host.rstrip(".")):
            return
        try:
            async with asyncio.timeout(5):
                await self.resolve(host, url.port)
        except NonPublicUpstreamAddress:
            raise ConfigError(PUBLIC_ORIGIN_REQUIRED, field=field) from None
        except TimeoutError:
            raise ConfigError(
                "Upstream DNS lookup timed out", status=504, code="upstream_timeout", field=field,
            ) from None
        except OSError:
            raise ConfigError("Could not resolve the upstream hostname", field=field) from None


def normalize_base_url(value, extra_origins, field):
    try:
        url = parse_http_url(value)
    except (ValueError, UnicodeError):
        raise ConfigError("Enter a valid HTTP API root", field=field) from None
    if any(url.path.rstrip("/").lower().endswith(path) for path in (*ENDPOINTS.values(), "/models")):
        raise ConfigError("Enter an API root without a request endpoint", field=field)
    return str(url).rstrip("/")


def managed_endpoint(base_url, request_path):
    return base_url + ENDPOINTS[request_path]


def auth_headers(api_key):
    return {"Authorization": f"Bearer {api_key}"} if api_key else {}


def thinking_params(provider, model_id, thinking, request_path="/v1/chat/completions"):
    if request_path not in GENERATIVE_REQUEST_PATHS:
        return {}
    # Compare the upstream model ID and leave the value sent to the upstream intact.
    model = model_id.rsplit("/", 1)[-1].casefold().replace("_", "-")
    if model.startswith(("qwen-3", "qwen-4")):
        model = "qwen" + model[5:]
    qwen_series = model == "qwen3" or model.startswith(("qwen3.", "qwen3-", "qwen3:", "qwen4-max"))
    qwen_alias = model in {"qwen-plus", "qwen-plus-latest", "qwen-flash"} or (
        model.startswith("qwen-plus-20") and model >= "qwen-plus-2025-04-28"
    ) or (model.startswith("qwen-flash-20") and model >= "qwen-flash-2025-07-28")
    if (
        provider in QWEN_COMPATIBLE_PROVIDERS and (qwen_series or qwen_alias)
        and not FIXED_QWEN_VARIANT.search(model) and not model.startswith("qwen3.8-2.4t-a95b")
    ):
        return {"enable_thinking": thinking}
    deepseek = model == "deepseek-flash" or model.startswith(("deepseek-v4-pro", "deepseek-v4-flash", "deepseek-v4.1-flash"))
    ark = provider == "ark" and (deepseek or model.startswith(("doubao-seed-2-", "doubao-seed-evolving")))
    if ark or (provider == "deepseek" and deepseek and request_path == GENERATIVE_REQUEST_PATHS[0]):
        return {"thinking": {"type": "enabled" if thinking else "disabled"}}
    if (provider == "deepseek" and deepseek) or (provider == "openai" and GPT_OPTIONAL_REASONING.fullmatch(model)):
        effort = "low" if thinking else "none"
        if request_path == "/v1/responses":
            return {"reasoning": {"effort": effort}}
        return {"reasoning_effort": effort}
    return {}


def semantic_thinking_params(model_id, thinking, request_path="/v1/chat/completions"):
    """Translate a base route's thinking switch for its upstream model family."""
    model = model_id.rsplit("/", 1)[-1].casefold().replace("_", "-")
    if model.startswith(("qwen", "qwen-")):
        provider = "customcloud"
    elif GPT_OPTIONAL_REASONING.fullmatch(model):
        provider = "openai"
    elif model.startswith("deepseek-"):
        provider = "deepseek"
    elif model.startswith(("doubao-seed-2-", "doubao-seed-evolving")):
        provider = "ark"
    else:
        return {}
    return thinking_params(provider, model_id, thinking, request_path)


def apply_thinking_params(payload, params):
    # A provider can accept an additional effort field as an on/off switch.
    # Drop contradictory effort settings when sending an explicit boolean or type.
    if "enable_thinking" in params or "thinking" in params:
        enabled = params.get("enable_thinking") if "enable_thinking" in params else params["thinking"]["type"] == "enabled"
        if not enabled or payload.get("reasoning_effort") == "none":
            payload.pop("reasoning_effort", None)
        reasoning = payload.get("reasoning")
        if isinstance(reasoning, dict) and "effort" in reasoning:
            disabled_efforts = ("none", "minimal") if "thinking" in params else ("none",)
            if not enabled or reasoning["effort"] in disabled_efforts:
                remaining = {key: value for key, value in reasoning.items() if key != "effort"}
                if remaining:
                    payload["reasoning"] = remaining
                else:
                    payload.pop("reasoning")
    for key, value in params.items():
        existing = payload.get(key)
        # Enabling the mode provides a default effort; keep a caller's positive effort.
        if key == "reasoning_effort" and value != "none" and isinstance(existing, str) and existing != "none":
            continue
        if key == "reasoning" and isinstance(existing, dict) and value["effort"] != "none":
            effort = existing.get("effort")
            if isinstance(effort, str) and effort != "none":
                continue
        payload[key] = existing | value if isinstance(existing, dict) and isinstance(value, dict) else value


def probe_image():
    def chunk(kind, data):
        return struct.pack("!I", len(data)) + kind + data + struct.pack("!I", crc32(kind + data))

    size = 128
    pixels = (b"\x00" + b"\x55\x88\xbb" * size) * size
    png = b"\x89PNG\r\n\x1a\n"
    png += chunk(b"IHDR", struct.pack("!IIBBBBB", size, size, 8, 2, 0, 0, 0))
    png += chunk(b"IDAT", compress(pixels))
    png += chunk(b"IEND", b"")
    return "data:image/png;base64," + b64encode(png).decode("ascii")


def probe_pdf():
    page = b"BT /F1 18 Tf 30 90 Td (Model Proxy test) Tj ET"
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Count 1 /Kids [3 0 R] >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 220 140] "
        b"/Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
        b"<< /Length %d >>\nstream\n" % len(page) + page + b"\nendstream",
    ]
    data = bytearray(b"%PDF-1.4\n")
    offsets = []
    for index, item in enumerate(objects, 1):
        offsets.append(len(data))
        data.extend(b"%d 0 obj\n" % index + item + b"\nendobj\n")
    xref = len(data)
    data.extend(b"xref\n0 6\n0000000000 65535 f \n")
    for offset in offsets:
        data.extend(b"%010d 00000 n \n" % offset)
    data.extend(b"trailer\n<< /Root 1 0 R /Size 6 >>\nstartxref\n%d\n%%%%EOF\n" % xref)
    return bytes(data)


async def read_probe_json(response, limit=2 * 1024 * 1024):
    body = bytearray()
    async for chunk in response.content.iter_chunked(65536):
        if len(body) + len(chunk) > limit:
            raise ConfigError("Upstream response is too large", status=502, code="upstream_error")
        body.extend(chunk)
    try:
        return json.loads(body)
    except (ValueError, UnicodeError, RecursionError):
        raise ConfigError("Upstream returned invalid JSON", status=502, code="upstream_error") from None


def check_model_test_payment(status, payload, *, openai):
    document = payload if isinstance(payload, dict) else {}
    error = document.get("error")
    fields = error if isinstance(error, dict) else document
    metadata = fields.get("metadata")
    source = metadata.get("limit_source") if isinstance(metadata, dict) else None
    if source == "openrouter_in_flight_budget":
        raise ConfigError(
            "上游暂时达到并发计费限制，请稍后重试。", status=502, code="upstream_error",
            reason="rate_limited", upstream_status=status,
        )

    codes = {str(value).strip().casefold() for value in (fields.get("code"), fields.get("type"))
             if isinstance(value, (str, int))}
    message = error if isinstance(error, str) else fields.get("message")
    message_is_billing = isinstance(message, str) and message.strip().casefold().startswith(MODEL_TEST_PAYMENT_PREFIXES)
    if "model_ratio_not_config" in codes:
        raise ConfigError(
            "上游未配置该模型的计费比例，请在上游平台启用未配置模型或补充计费配置。",
            status=502, code="upstream_error", reason="model_ratio_not_config", upstream_status=status,
        )
    if (
        status == 402 or codes & MODEL_TEST_PAYMENT_CODES or (openai and "insufficient_quota" in codes)
        or source in ("openrouter_credits", "openrouter_key_limit") or message_is_billing
    ):
        raise ConfigError(
            MODEL_TEST_PAYMENT_MESSAGE, status=502, code="upstream_error",
            reason="payment_required", upstream_status=status,
        )


async def request_probe_json(session, method, url, headers, timeout, *, test_provider=None, **options):
    async with session.request(
        method, url, headers=headers, allow_redirects=False, timeout=timeout, **options,
    ) as response:
        test = test_provider is not None
        openai = test and (test_provider == "openai" or URL(url).host == "api.openai.com")
        if not 200 <= response.status < 300:
            if test and response.status >= 400:
                try:
                    async with asyncio.timeout(1):
                        failure = await read_probe_json(response, limit=64 * 1024)
                except (ConfigError, aiohttp.ClientError, TimeoutError):
                    failure = None
                check_model_test_payment(response.status, failure, openai=openai)
            raise ConfigError(
                f"Upstream returned HTTP {response.status}", status=502, code="upstream_error",
                upstream_status=response.status,
            )
        result = await read_probe_json(response)
        if test:
            check_model_test_payment(response.status, result, openai=openai)
        return result


def catalog_rows(payload, key):
    rows = payload.get(key) if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        raise ConfigError("Unsupported model listing format", status=502, code="upstream_error")
    return rows


def catalog_ids(rows, key):
    return {row[key] for row in rows if isinstance(row, dict) and isinstance(row.get(key), str) and row[key]}


def modality_names(values):
    if not isinstance(values, list):
        return set()
    return {name.casefold().split("/", 1)[0] for name in values if isinstance(name, str)}


def catalog_kinds(row):
    domain = row.get("domain")
    if isinstance(domain, str) and domain:
        return {domain.casefold()}
    architecture = row.get("architecture")
    fields = architecture if isinstance(architecture, dict) else row
    inputs, outputs = fields.get("input_modalities"), fields.get("output_modalities")
    modalities = row.get("modalities")
    if isinstance(modalities, dict):
        inputs = inputs if inputs is not None else modalities.get("input", modalities.get("input_modalities"))
        outputs = outputs if outputs is not None else modalities.get("output", modalities.get("output_modalities"))
    if isinstance(outputs, list) and outputs:
        output_names = modality_names(outputs)
        kinds = {"embedding"} if output_names & {"embedding", "embeddings"} else set()
        if "text" in output_names:
            kinds.add("llm")
            if "image" in modality_names(inputs):
                kinds.add("vlm")
        return kinds
    model_type = row.get("model_type", row.get("type"))
    if isinstance(model_type, str) and model_type.casefold() in {"llm", "vlm", "embedding"}:
        return {model_type.casefold()}
    return None


async def dashscope_catalog(session, url, headers, timeout, kind):
    capabilities = DASHSCOPE_CAPABILITIES[kind]
    models = set()
    received = 0
    for page in range(1, 21):
        try:
            payload = await request_probe_json(
                session, "GET", url, headers, timeout,
                params={"page_no": page, "page_size": 100, "capabilities": capabilities},
            )
        except ConfigError as error:
            if page == 1 and error.body.get("upstream_status") in UNSUPPORTED_CATALOG_STATUSES:
                return None
            raise
        output = payload.get("output") if isinstance(payload, dict) else None
        rows = catalog_rows(output, "models")
        total = output.get("total")
        if type(total) is not int or total < 0 or output.get("page_no", page) != page:
            raise ConfigError("Invalid model listing pagination", status=502, code="upstream_error")
        models.update(catalog_ids((
            row for row in rows if isinstance(row, dict) and isinstance(row.get("capabilities"), list)
            and any(capability in row["capabilities"] for capability in capabilities)
        ), "model"))
        received += len(rows)
        if received >= total:
            return models
        if not rows:
            break
    raise ConfigError("Upstream returned an incomplete model list", status=502, code="upstream_error")


async def dashscope_compatible_types(session, url, headers, timeout, kind):
    try:
        async with asyncio.timeout(5):
            return await dashscope_catalog(session, url.with_path("/api/v1/models"), headers, timeout, kind) or set()
    except (ConfigError, aiohttp.ClientError, TimeoutError):
        # Some compatible endpoints do not grant access to the native metadata API.
        return set()


async def discover_models(session, connection, headers, timeout, kind):
    base_url = connection["base_url"]
    url = URL(base_url)
    host = url.host.rstrip(".")
    dashscope = url.scheme == "https" and (host in DASHSCOPE_HOSTS or host.endswith(".maas.aliyuncs.com"))
    if dashscope and url.path == "/api/v1":
        models = await dashscope_catalog(session, url.with_path("/api/v1/models"), headers, timeout, kind)
        return {"supported": models is not None, "models": sorted(models or ())}
    openrouter = url.path == "/api/v1" and (host == "openrouter.ai" or host.endswith(".openrouter.ai"))
    options = {"params": OPENROUTER_MODALITIES[kind]} if openrouter else {}
    try:
        payload = await request_probe_json(session, "GET", base_url + "/models", headers, timeout, **options)
    except ConfigError as error:
        if error.body.get("upstream_status") in UNSUPPORTED_CATALOG_STATUSES:
            return {"supported": False, "models": []}
        raise
    rows = catalog_rows(payload, "data")
    if openrouter:
        models = catalog_ids(rows, "id")
    elif connection.get("provider_id") == "ark" or (host.startswith("ark.") and host.endswith(".volces.com")):
        models = catalog_ids((row for row in rows if isinstance(row, dict) and row.get("domain") == kind), "id")
    else:
        models = set()
        untyped = set()
        for row in rows:
            if not isinstance(row, dict) or not isinstance(row.get("id"), str) or not row["id"]:
                continue
            kinds = catalog_kinds(row)
            if kinds is None:
                untyped.add(row["id"])
            elif kind.casefold() in kinds:
                models.add(row["id"])
        if dashscope and url.path == "/compatible-mode/v1" and untyped:
            typed = await dashscope_compatible_types(session, url, headers, timeout, kind)
            models.update(untyped & typed)
    return {"supported": True, "models": sorted(models)}


def chat_has_output(choice):
    message = choice.get("message")
    content = message.get("content") if isinstance(message, dict) else None
    if isinstance(content, str):
        return bool(content.strip())
    return isinstance(content, list) and any(
        isinstance(part, dict) and isinstance(part.get("text"), str) and part["text"].strip()
        for part in content
    )


def model_test_failure(kind, payload):
    if not isinstance(payload, dict) or payload.get("error"):
        return "invalid_response"
    if kind == "Embedding":
        rows = payload.get("data")
        if not isinstance(rows, list) or not rows or not isinstance(rows[0], dict):
            return "no_output"
        vector = rows[0].get("embedding")
        if isinstance(vector, list) and vector and all(
            type(value) is int or (type(value) is float and isfinite(value)) for value in vector
        ):
            return None
    elif kind == "MinerU":
        if payload.get("results"):
            return None
    else:
        rows = payload.get("choices")
        choices = [row for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []
        if any(chat_has_output(choice) for choice in choices):
            return None
        if any(choice.get("finish_reason") == "length" for choice in choices):
            return "output_limit"
    return "no_output"


async def test_model(session, connection, headers, kind, model_id, backend, thinking, timeout):
    base_url = connection["base_url"]
    if kind == "MinerU":
        form = aiohttp.FormData()
        form.add_field("files", probe_pdf(), filename="model-proxy-test.pdf", content_type="application/pdf")
        form.add_field("backend", backend)
        method, url, options = "POST", managed_endpoint(base_url, "/file_parse"), {"data": form}
    elif kind == "Embedding":
        method, url = "POST", managed_endpoint(base_url, "/v1/embeddings")
        options = {"json": {"model": model_id, "input": "test"}}
    else:
        method, url = "POST", managed_endpoint(base_url, "/v1/chat/completions")
        token_parameter = "max_completion_tokens" if URL(base_url).host == "api.openai.com" else "max_tokens"
        content = "Reply OK."
        if kind == "VLM":
            content = [
                {"type": "text", "text": "Name the color in this image."},
                {"type": "image_url", "image_url": {"url": probe_image()}},
            ]
        options = {"json": {
            "model": model_id,
            "messages": [{"role": "user", "content": content}],
            "stream": False,
            token_parameter: 512 if thinking else 128,
            **thinking_params(connection["provider_id"], model_id, thinking),
        }}
    payload = await request_probe_json(
        session, method, url, headers, timeout, test_provider=connection["provider_id"], **options,
    )
    if reason := model_test_failure(kind, payload):
        raise ConfigError(
            "Upstream returned no usable model output", status=502, code="upstream_error", reason=reason,
        )
    return {"success": True}


async def probe(session, connection, api_key, kind, model_id, *, discover, backend, thinking, timeout):
    headers = auth_headers(api_key)
    try:
        if discover:
            async with asyncio.timeout(timeout.total):
                return await discover_models(session, connection, headers, timeout, kind)
        return await test_model(session, connection, headers, kind, model_id, backend, thinking, timeout)
    except asyncio.TimeoutError:
        activity = "model discovery" if discover else "test"
        raise ConfigError(f"Upstream {activity} timed out", status=504, code="upstream_timeout") from None
    except aiohttp.ClientConnectorError as error:
        if isinstance(error.os_error, NonPublicUpstreamAddress):
            raise ConfigError(PUBLIC_ORIGIN_REQUIRED, field="source.connection.base_url") from None
        raise ConfigError("Upstream connection failed", status=502, code="upstream_error") from None
    except aiohttp.ClientError:
        raise ConfigError("Upstream connection failed", status=502, code="upstream_error") from None

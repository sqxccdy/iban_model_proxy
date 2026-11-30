import json
import socket
import unittest
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import patch

import aiohttp
from aiohttp.resolver import ThreadedResolver

from src.model_config_upstream import (
    ConfigError, NonPublicUpstreamAddress, PublicUpstreamResolver, allowed_origins,
    apply_thinking_params, normalize_base_url, probe, thinking_params,
)


def dns_result(address, family=socket.AF_INET):
    return {
        "hostname": "example.com", "host": address, "port": 443, "family": family,
        "proto": socket.IPPROTO_TCP, "flags": socket.AI_NUMERICHOST,
    }


class UpstreamURLTests(unittest.TestCase):
    def test_public_http_and_https_do_not_require_an_allowlist_entry(self):
        for scheme in ("http", "https"):
            url = f"{scheme}://example.com/v1"
            self.assertEqual(normalize_base_url(url + "/", set(), "base_url"), url)

    def test_nonpublic_origins_require_an_exact_allowlist_entry(self):
        origins = allowed_origins("http://localhost:8000,https://10.0.0.2")
        for url in ("http://localhost:8000/v1", "https://10.0.0.2/v1"):
            self.assertEqual(normalize_base_url(url, origins, "base_url"), url)
        for url in (
            "http://127.0.0.1:8000/v1", "https://localhost:8000/v1",
            "https://10.0.0.2:8443/v1", "http://10.0.0.2/v1",
            "https://[::1]/v1", "https://[::ffff:10.0.0.2]/v1", "https://[64:ff9b::a00:2]/v1",
            "https://[2002:a00:2::1]/v1", "https://224.0.0.1/v1",
        ):
            with self.subTest(url=url), self.assertRaises(ConfigError):
                normalize_base_url(url, origins, "base_url")


class PublicResolverTests(unittest.IsolatedAsyncioTestCase):
    async def test_rejects_a_dns_answer_containing_a_nonpublic_address(self):
        resolver = PublicUpstreamResolver()
        public = [dns_result("8.8.8.8"), dns_result("2606:4700::1111", socket.AF_INET6)]
        with patch.object(ThreadedResolver, "resolve", return_value=public):
            self.assertEqual(await resolver.resolve("example.com", 443), public)
        with patch.object(ThreadedResolver, "resolve", return_value=public + [dns_result("10.0.0.2")]):
            with self.assertRaises(ConfigError) as raised:
                await resolver.validate("https://example.com/v1", "backup.connection.base_url")
            self.assertEqual(raised.exception.status, 422)
            self.assertEqual(raised.exception.body["field"], "backup.connection.base_url")

    async def test_connector_checks_dns_again_after_save(self):
        resolver = PublicUpstreamResolver()
        with patch.object(ThreadedResolver, "resolve", side_effect=[
            [dns_result("8.8.8.8")], [dns_result("10.0.0.2")],
        ]):
            await resolver.validate("http://example.com/v1", "base_url")
            async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(resolver=resolver)) as session:
                with self.assertRaises(aiohttp.ClientConnectorError) as raised:
                    await session.get("http://example.com/v1/models", allow_redirects=False)
                self.assertIsInstance(raised.exception.os_error, NonPublicUpstreamAddress)


class ModelDiscoveryTests(unittest.IsolatedAsyncioTestCase):
    async def discover(self, base_url, replies):
        self.requests = []
        replies = iter(replies)

        @asynccontextmanager
        async def request(method, url, **options):
            self.requests.append((method, str(url), options))
            status, payload = next(replies)

            async def chunks(_size):
                yield json.dumps(payload).encode()

            yield SimpleNamespace(status=status, content=SimpleNamespace(iter_chunked=chunks))

        return await probe(
            SimpleNamespace(request=request), {"base_url": base_url}, "test-key", "LLM", None,
            discover=True, backend=None, thinking=False, timeout=aiohttp.ClientTimeout(total=12),
        )

    async def test_dashscope_uses_same_origin_and_reads_all_pages(self):
        base = "https://workspace.cn-beijing.maas.aliyuncs.com"
        result = await self.discover(base + "/compatible-mode/v1", [
            (200, {"output": {"total": 3, "page_no": 1, "models": [{"model": "qwen"}]}}),
            (200, {"output": {"total": 3, "page_no": 2, "models": [
                {"model": "qwen"}, {"model": "embed-1", "name": "Display name"},
            ]}}),
        ])
        self.assertEqual(result, {"supported": True, "models": ["embed-1", "qwen"]})
        for page, (method, url, options) in enumerate(self.requests, 1):
            self.assertEqual((method, url), ("GET", base + "/api/v1/models"))
            self.assertEqual(options["params"]["page_no"], page)
            self.assertEqual(options["headers"], {"Authorization": "Bearer test-key"})
            self.assertFalse(options["allow_redirects"])

    async def test_dashscope_can_fall_back_to_compatible_listing(self):
        base = "https://dashscope.aliyuncs.com/compatible-mode/v1"
        result = await self.discover(base, [(404, {}), (200, {"data": [{"id": "qwen"}]})])
        self.assertEqual(result, {"supported": True, "models": ["qwen"]})
        self.assertEqual(self.requests[1][1], base + "/models")

    async def test_custom_roots_keep_their_path_and_report_auth_errors(self):
        base = "https://gateway.example.com/team/compatible-mode/v1"
        with self.assertRaises(ConfigError) as raised:
            await self.discover(base, [(401, {})])
        self.assertEqual(raised.exception.body["upstream_status"], 401)
        self.assertEqual([request[1] for request in self.requests], [base + "/models"])
        self.assertEqual(await self.discover(base, [(405, {})]), {"supported": False, "models": []})


class ModelAvailabilityTests(unittest.IsolatedAsyncioTestCase):
    async def attempt(self, payload, *, kind="LLM", base_url="https://example.com/v1", thinking=False):
        connection = {"base_url": base_url, "provider_id": "customcloud"}
        with patch("src.model_config_upstream.request_probe_json", return_value=payload) as request:
            self.request = request
            return await probe(
                None, connection, "test-key", kind, "qwen3.8", discover=False, backend=None,
                thinking=thinking, timeout=aiohttp.ClientTimeout(total=20),
            )

    async def test_chat_and_vision_probe_require_visible_output_and_send_selected_model(self):
        for kind, response in (("LLM", "OK"), ("VLM", [{"type": "text", "text": "Blue"}])):
            with self.subTest(kind=kind):
                result = await self.attempt({"choices": [{"message": {"content": response}}]}, kind=kind, thinking=True)
                self.assertEqual(result, {"success": True})
                args, kwargs = self.request.await_args
                self.assertEqual(args[1:3], ("POST", "https://example.com/v1/chat/completions"))
                body = kwargs["json"]
                self.assertEqual(body["model"], "qwen3.8")
                self.assertTrue(body["enable_thinking"])
                self.assertFalse(body["stream"])
                if kind == "VLM":
                    self.assertEqual(body["messages"][0]["content"][1]["type"], "image_url")

    async def test_chat_does_not_pass_with_an_empty_or_reasoning_only_response(self):
        for choice, reason in (
            ({"message": {"content": " "}, "finish_reason": "stop"}, "no_output"),
            ({"message": {"reasoning_content": "thinking"}, "finish_reason": "length"}, "output_limit"),
        ):
            with self.subTest(reason=reason), self.assertRaises(ConfigError) as raised:
                await self.attempt({"choices": [choice]})
            self.assertEqual(raised.exception.body["reason"], reason)

    async def test_embedding_requires_a_nonempty_finite_vector(self):
        result = await self.attempt({"data": [{"embedding": [0.0, 0.1]}]}, kind="Embedding")
        self.assertTrue(result["success"])
        self.assertEqual(self.request.await_args.args[2], "https://example.com/v1/embeddings")
        for vector in ([], [True], [float("nan")]):
            with self.subTest(vector=vector), self.assertRaises(ConfigError) as raised:
                await self.attempt({"data": [{"embedding": vector}]}, kind="Embedding")
            self.assertEqual(raised.exception.body["reason"], "no_output")

    async def test_openai_chat_probe_uses_max_completion_tokens(self):
        await self.attempt({"choices": [{"message": {"content": "OK"}}]}, base_url="https://api.openai.com/v1")
        request = self.request.await_args.kwargs["json"]
        self.assertIn("max_completion_tokens", request)
        self.assertNotIn("max_tokens", request)


class ThinkingParamsTests(unittest.TestCase):
    def test_qwen_uses_the_upstream_id_for_cloud_and_compatible_gateways(self):
        for provider, model_id in (
            ("custom", "qwen3.7-plus"),
            ("customcloud", "team/Qwen-3.8-max"),
            ("qwen", "qwen_plus"),
        ):
            for path in ("/v1/chat/completions", "/v1/responses"):
                with self.subTest(provider=provider, path=path):
                    self.assertEqual(thinking_params(provider, model_id, True, path), {"enable_thinking": True})
                    self.assertEqual(thinking_params(provider, model_id, False, path), {"enable_thinking": False})

    def test_vendor_and_endpoint_select_the_parameter_shape(self):
        self.assertEqual(thinking_params("ark", "DeepSeek-flash", False), {"thinking": {"type": "disabled"}})
        self.assertEqual(thinking_params("openai", "gpt-5.6-sol", True), {"reasoning_effort": "low"})
        self.assertEqual(
            thinking_params("deepseek", "deepseek-flash", False, "/v1/responses"),
            {"reasoning": {"effort": "none"}},
        )
        self.assertEqual(thinking_params("openai", "gpt-4o", True), {})
        self.assertEqual(thinking_params("qwen", "qwen3-vl-32b-thinking", False), {})
        self.assertEqual(thinking_params("qwen", "qwen3.8", True, "/v1/embeddings"), {})

    def test_switch_overrides_the_mode_and_preserves_other_reasoning_options(self):
        request = {"reasoning": {"effort": "high", "summary": "auto"}}
        apply_thinking_params(request, {"reasoning": {"effort": "none"}})
        self.assertEqual(request, {"reasoning": {"effort": "none", "summary": "auto"}})
        request = {"enable_thinking": False, "reasoning_effort": "none"}
        apply_thinking_params(request, {"enable_thinking": True})
        self.assertEqual(request, {"enable_thinking": True})

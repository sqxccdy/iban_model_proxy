import socket
import unittest
from unittest.mock import patch

import aiohttp
from aiohttp.resolver import ThreadedResolver

from src.model_config_upstream import (
    ConfigError, NonPublicUpstreamAddress, PublicUpstreamResolver, allowed_origins,
    apply_thinking_params, normalize_base_url, thinking_params,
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

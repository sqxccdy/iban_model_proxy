import asyncio
import json
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import AsyncMock

from cryptography.fernet import Fernet
from yaml import safe_load

from src.model_config_api import ModelConfigAPI, update_model
from src.model_config_store import ModelConfigStore, legacy_model_entries, public_model
from src.model_config_upstream import ConfigError, allowed_origins


LOCAL_CONNECTION = {
    "provider_id": "custom",
    "name": "Local gateway",
    "base_url": "http://gateway:8000/v1",
}


def local_model(name, model_id="chat-1"):
    return {
        "scene": "pipeline",
        "kind": "LLM",
        "name": name,
        "primary": {
            "connection": {**LOCAL_CONNECTION, "api_key": "local-test-key"},
            "model_id": model_id,
        },
    }


class ModelConfigStoreTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "model.yaml"
        self.path.write_text("# keep this comment\nmodels: {}\n", encoding="utf-8")
        self.master_key = Fernet.generate_key().decode()
        self.store = self.new_store()

    def new_store(self):
        def parse_legacy(document, *, allow_empty):
            models = {
                name: {**entry, "name": name, "pool_id": "legacy-" + name, "upstream_model": name}
                for name, entry in legacy_model_entries(document).items()
            }
            return {"models": models}

        return ModelConfigStore(
            self.path, self.master_key, allowed_origins("http://gateway:8000"), parse_legacy,
        )

    def make_model(self, state, identifier, payload):
        model = self.store.model(state, payload)
        update_model(state, identifier, model, None)
        return model

    def write(self, operation):
        return self.store.transact(self.store.read().revision, operation)[0]

    def test_write_preserves_comments_and_only_returns_secret_presence(self):
        model = self.write(lambda state: self.make_model(state, "one", local_model("Chat one")))
        text = self.path.read_text()
        self.assertIn("# keep this comment", text)
        self.assertNotIn("local-test-key", text)
        self.assertNotIn("name", safe_load(text)["Chat one"])
        self.assertNotIn("route_name", safe_load(text)["Chat one"])
        connection = public_model("one", model)["primary"]["connection"]
        self.assertTrue(connection["has_key"])
        self.assertNotIn("encrypted_key", connection)
        self.assertTrue(model["is_default"])
        routes = self.store.refresh().routes
        self.assertNotIn("managed-one", routes)
        route = routes["Chat one"]
        self.assertEqual(route["api_key"], "local-test-key")
        self.assertEqual(route["stats_name"], "managed-one")

    def test_editing_the_thinking_switch_recompiles_a_custom_qwen_route(self):
        self.write(lambda state: self.make_model(state, "one", local_model("Team chat", "Qwen-3.8")))
        snapshot = self.store.refresh()
        for enabled in (True, False):
            def change(state):
                model = self.store.model(state, {"thinking": enabled}, state["models"]["one"])
                update_model(state, "one", model, None)

            self.write(change)
            snapshot = self.store.refresh(snapshot)
            route = snapshot.routes["Team chat"]
            self.assertEqual(route["upstream_model"], "Qwen-3.8")
            self.assertEqual(route["thinking_params"]["/v1/chat/completions"], {"enable_thinking": enabled})
            self.assertEqual(route["thinking_params"]["/v1/responses"], {"enable_thinking": enabled})

    def test_independent_writers_serialize_and_reject_stale_revisions(self):
        revision = self.store.read().revision
        contenders = Barrier(2, timeout=3)

        def write(identifier):
            store = self.new_store()
            contenders.wait()
            try:
                store.transact(revision, lambda state: self.make_model(state, identifier, local_model(identifier)))
            except ConfigError as error:
                return error.status
            return 200

        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertCountEqual(pool.map(write, ("one", "two")), [200, 412])
        self.assertEqual(len(self.store.read().state["models"]), 1)

    def test_default_replacement_is_atomic(self):
        self.write(lambda state: self.make_model(state, "one", local_model("One")))
        self.write(lambda state: self.make_model(state, "two", local_model("Two", "chat-2")))

        def disable_default(state, replacement):
            model = self.store.model(state, {"enabled": False}, state["models"]["one"])
            update_model(state, "one", model, replacement)

        revision = self.store.read().revision
        with self.assertRaisesRegex(ConfigError, "replacement"):
            self.write(lambda state: disable_default(state, None))
        self.assertEqual(self.store.read().revision, revision)
        self.write(lambda state: disable_default(state, "two"))
        snapshot = self.store.refresh()
        routes = snapshot.routes
        self.assertNotIn("One", routes)
        self.assertIn("Two", routes)
        self.assertEqual(snapshot.model_labels["managed-one"], "One")
        self.assertTrue(self.store.read().state["models"]["two"]["is_default"])

    def test_inline_credential_and_model_roll_back_on_invalid_write(self):
        self.write(lambda state: self.make_model(state, "one", local_model("One")))
        inline = local_model("One") | {"primary": {
            "connection": {
                "provider_id": "openai", "name": "New credential",
                "base_url": "https://api.openai.com/v1", "api_key": "inline-test-key",
            },
            "model_id": "example",
        }}
        with self.assertRaisesRegex(ConfigError, "already in use"):
            self.write(lambda state: self.make_model(state, "two", inline))
        self.assertEqual(self.store.read().state["credentials"], {})

    def test_model_count_is_enforced_per_scene_and_kind(self):
        for scene in ("pipeline", "agent", "knowledge"):
            for kind in ("LLM", "VLM", "Embedding"):
                with self.subTest(scene=scene, kind=kind):
                    identifier = f"{scene}-{kind}"
                    payload = local_model(identifier) | {"scene": scene, "kind": kind}
                    first = self.write(lambda state: self.make_model(state, identifier, payload))
                    self.assertTrue(first["is_default"])

                    another_id = f"{identifier}-extra"
                    another = local_model(another_id) | {"scene": scene, "kind": kind}
                    if scene == "pipeline":
                        second = self.write(lambda state: self.make_model(state, another_id, another))
                        self.assertFalse(second["is_default"])
                    else:
                        with self.assertRaises(ConfigError) as caught:
                            self.write(lambda state: self.make_model(state, another_id, another))
                        self.assertEqual(caught.exception.status, 409)
                        self.assertEqual(caught.exception.body["code"], "kind_occupied")

    def test_editing_an_agent_model_cannot_move_it_to_an_occupied_kind(self):
        for kind in ("VLM", "Embedding"):
            payload = local_model(kind) | {"scene": "agent", "kind": kind}
            self.write(lambda state: self.make_model(state, kind, payload))

        def edit_visual_model(state, changes):
            model = self.store.model(state, changes, state["models"]["VLM"])
            update_model(state, "VLM", model, None)
            return model

        model = self.write(lambda state: edit_visual_model(state, {"name": "Edited VLM"}))
        self.assertEqual(model["name"], "Edited VLM")
        with self.assertRaises(ConfigError) as caught:
            self.write(lambda state: edit_visual_model(state, {"kind": "Embedding"}))
        self.assertEqual(caught.exception.body["code"], "kind_occupied")
        self.assertEqual(self.store.read().state["models"]["VLM"]["kind"], "VLM")

    def test_saving_flattens_all_layouts_and_preserves_routes_and_credentials(self):
        legacy = {"base_url": "http://legacy:8000", "style": "chat", "concurrency": 2, "api_key": "old-key"}
        state = {"credentials": {}, "models": {}}
        identifier, credential = self.store.add_credential(state, {
            "provider_id": "openai", "name": "Platform",
            "base_url": "https://api.openai.com/v1", "api_key": "secret-value",
        })
        managed = local_model("Existing") | {
            "scene": "agent", "primary": {"credential_id": identifier, "model_id": "chat-1"},
        }
        self.make_model(state, "existing", managed)
        del state["models"]["existing"]["route_name"]
        with self.path.open("w", encoding="utf-8") as file:
            self.store.yaml_codec().dump({
                "redis_url": "redis://redis:6379",
                "direct": legacy.copy(),
                "models": {"nested": legacy.copy()},
                "model_config": {"schema_version": 1, "generation": 1, **state},
            }, file)
        self.assertEqual(set(self.store.refresh().routes), {"direct", "nested", "Existing"})

        self.write(lambda _: None)
        raw = safe_load(self.path.read_text())
        self.assertEqual(raw["redis_url"], "redis://redis:6379")
        self.assertEqual(raw["direct"], legacy)
        self.assertEqual(raw["nested"], legacy)
        self.assertNotIn("models", raw)
        self.assertNotIn("model_config", raw)
        self.assertEqual(raw["_schema_version"], 4)
        self.assertEqual(raw["_credentials"]["OpenAI--" + identifier], {**credential, "id": identifier})
        self.assertEqual(raw["Existing"]["config_type"], "managed")
        self.assertEqual(raw["Existing"]["id"], "existing")
        self.assertNotIn("route_name", raw["Existing"])
        self.assertEqual(self.store.refresh().routes["Existing"]["api_key"], "secret-value")

        self.write(lambda state: update_model(state, "existing", None, None))
        self.assertNotIn("Existing", safe_load(self.path.read_text()))
        self.assertEqual(set(self.store.refresh().routes), {"direct", "nested"})

    def test_readable_keys_keep_stable_ids_for_equal_names_and_model_rename(self):
        state = {"credentials": {}, "models": {}}
        for name in ("Team A", "Team B"):
            self.store.add_credential(state, {
                "provider_id": "openai", "name": name,
                "base_url": "https://api.openai.com/v1", "api_key": f"{name[-1]}-test-key",
            })
        credential_ids = list(state["credentials"])
        for scene, credential_id in zip(("pipeline", "agent"), credential_ids):
            self.make_model(state, scene, local_model("同名模型") | {
                "scene": scene, "primary": {"credential_id": credential_id, "model_id": "chat-1"},
            })
        with self.path.open("w", encoding="utf-8") as file:
            self.store.yaml_codec().dump({
                "model_config": {"schema_version": 2, "generation": 1, "credentials": state["credentials"]},
                **{"managed-" + key: {**entry, "config_type": "managed"} for key, entry in state["models"].items()},
            }, file)
        self.assertEqual(set(self.store.refresh().routes), {"同名模型", "agent/同名模型"})

        self.write(lambda _: None)
        raw = safe_load(self.path.read_text())
        self.assertEqual(raw["同名模型"]["id"], "pipeline")
        self.assertNotIn("name", raw["同名模型"])
        self.assertEqual(raw["agent/同名模型"]["name"], "同名模型")
        self.assertNotIn("route_name", raw["agent/同名模型"])
        self.assertEqual(set(raw["_credentials"]), {"OpenAI--" + identifier for identifier in credential_ids})

        def rename(state):
            record = self.store.model(state, {"name": "改名--模型"}, state["models"]["agent"])
            update_model(state, "agent", record, None)

        self.write(rename)
        raw = safe_load(self.path.read_text())
        self.assertNotIn("agent/同名模型", raw)
        self.assertEqual(raw["改名--模型"]["id"], "agent")
        self.assertEqual(raw["改名--模型"]["primary"]["credential_id"], credential_ids[1])
        self.assertEqual(
            set(self.store.refresh().routes), {"同名模型", "改名--模型"},
        )
        snapshot = self.store.refresh()
        self.assertEqual(snapshot.routes["改名--模型"]["api_key"], "B-test-key")
        self.assertEqual(snapshot.model_labels["managed-agent"], "改名--模型")

    def test_model_route_uses_scene_prefix_when_name_matches_legacy_route(self):
        self.path.write_text(
            "shared: {base_url: 'http://legacy', style: chat, concurrency: 2, api_key: old-key}\n",
            encoding="utf-8",
        )
        model = self.write(lambda state: self.make_model(state, "one", local_model("shared")))
        self.assertEqual(public_model("one", model)["route_name"], "pipeline/shared")
        self.assertEqual(set(self.store.refresh().routes), {"shared", "pipeline/shared"})

    def test_migration_from_schema_three_uses_the_saved_call_name(self):
        model = self.write(lambda state: self.make_model(state, "stable", local_model("Display name")))
        with self.path.open("w", encoding="utf-8") as file:
            self.store.yaml_codec().dump({
                "_schema_version": 3, "_generation": 1, "_credentials": {},
                "Display name--stable": {
                    **model, "route_name": "Original Alias", "id": "stable", "config_type": "managed",
                },
            }, file)
        before = self.store.refresh()
        self.write(lambda _: None)
        raw = safe_load(self.path.read_text())
        self.assertNotIn("Display name--stable", raw)
        self.assertEqual(raw["Original Alias"]["id"], "stable")
        self.assertEqual(raw["Original Alias"]["name"], "Display name")
        self.assertNotIn("route_name", raw["Original Alias"])
        self.assertEqual(self.store.refresh().model_labels, before.model_labels)

    def test_adding_same_name_uses_backup_only_inside_the_same_scene_and_kind(self):
        api = ModelConfigAPI(self.store)

        async def add(payload):
            body = json.dumps(payload).encode()

            async def chunks(_):
                yield body

            request = SimpleNamespace(
                method="POST", content_type="application/json", content_length=len(body),
                content=SimpleNamespace(iter_chunked=chunks),
                headers={"If-Match": f'"{self.store.read().revision}"'},
            )
            return await api.models(request)

        initial = local_model("Team Chat", "main-chat") | {"scene": "agent", "thinking": True}
        original = json.loads(asyncio.run(add(initial)).body)["data"]["model"]
        request = local_model(" team  chat ", "backup-chat") | {"scene": "agent"}
        response = asyncio.run(add(request))
        self.assertEqual(response.status, 200)
        payload = json.loads(response.body)["data"]
        self.assertTrue(payload["backup_added"])
        self.assertEqual(payload["model"], original | {"backup": {
            **original["primary"], "model_id": "backup-chat",
        }})
        self.assertEqual(self.store.refresh().routes["Team Chat"]["upstream_model"], "main-chat")

        revision = self.store.read().revision
        with self.assertRaises(ConfigError) as caught:
            asyncio.run(add(request | {"primary": local_model("Unused", "third-chat")["primary"]}))
        self.assertEqual(caught.exception.body["code"], "backup_exists")
        self.assertEqual(self.store.read().revision, revision)

        for patch, code in (({"kind": "VLM"}, "duplicate_name"), ({"name": "Another"}, "kind_occupied")):
            with self.subTest(code=code), self.assertRaises(ConfigError) as caught:
                asyncio.run(add(request | patch))
            self.assertEqual(caught.exception.body["code"], code)

        response = asyncio.run(add(initial | {"scene": "pipeline"}))
        self.assertEqual(response.status, 201)
        separate = json.loads(response.body)["data"]["model"]
        self.assertNotEqual(separate["id"], original["id"])
        self.assertEqual(separate["route_name"], "pipeline/Team Chat")
        self.assertIsNone(separate["backup"])

    def test_migrated_model_keeps_statistics_key_and_shares_original_pool(self):
        def migrate(state):
            self.make_model(state, "existing", local_model("Existing"))
            model = self.make_model(state, "migrated", local_model("old-alias"))
            model["legacy_route"] = {
                "name": "old-alias", "base_url": LOCAL_CONNECTION["base_url"],
                "model_id": "chat-1", "pool_id": "original-pool",
                "extra_params": {"temperature": 0.2},
            }

        self.write(migrate)
        routes = self.store.refresh().routes
        self.assertEqual(routes["Existing"]["pool_id"], "original-pool")
        self.assertTrue(routes["old-alias"]["legacy_transport"])
        self.assertFalse(routes["Existing"]["legacy_transport"])
        self.assertEqual(routes["old-alias"]["extra_params"], {"temperature": 0.2})

        def rename(state):
            model = self.store.model(state, {"name": "Renamed"}, state["models"]["migrated"])
            update_model(state, "migrated", model, None)
            self.assertNotIn("legacy_route", public_model("migrated", model))

        self.write(rename)
        snapshot = self.store.refresh()
        self.assertEqual(snapshot.routes["Renamed"]["stats_name"], "old-alias")
        self.assertEqual(snapshot.model_labels["old-alias"], "Renamed")
        self.assertEqual(snapshot.routes["Renamed"]["pool_id"], "original-pool")

    def test_migrated_mineru_preserves_selectorless_route(self):
        def add_mineru(state):
            model = self.make_model(state, "mineru", {
                "scene": "pipeline", "kind": "MinerU", "name": "mineru",
                "primary": {"connection": {
                    **LOCAL_CONNECTION, "provider_id": "mineru", "base_url": "http://gateway:8000",
                }},
                "settings": {"max_concurrency": 2, "backend": "pipeline"},
            })
            model["legacy_route"] = {
                "name": "mineru", "base_url": "http://gateway:8000",
                "model_id": "", "pool_id": "original-mineru",
            }

        self.write(add_mineru)
        snapshot = self.store.refresh()
        self.assertIs(snapshot.mineru, snapshot.routes["mineru"])
        self.assertEqual(snapshot.mineru["backend"], "pipeline")
        self.assertEqual(snapshot.mineru["stats_name"], "mineru")
        self.assertEqual(snapshot.mineru["pool_id"], "original-mineru")

    def test_model_delete_queues_cleanup_before_commit_and_uses_the_original_stats_name(self):
        def migrate(state):
            model = self.make_model(state, "imported", local_model("Renamed") | {"scene": "agent"})
            model["legacy_route"] = {
                "name": "old-alias", "base_url": LOCAL_CONNECTION["base_url"],
                "model_id": "chat-1", "pool_id": "original-pool",
            }

        self.write(migrate)
        api = ModelConfigAPI(self.store)

        async def queue(identifier, _):
            self.assertIn(identifier, self.store.read().state["models"])

        async def purge(identifier, _):
            self.assertNotIn(identifier, self.store.read().state["models"])

        stats = SimpleNamespace(
            queue_model_deletion=AsyncMock(side_effect=queue),
            delete_model_stats=AsyncMock(side_effect=purge),
        )
        request = SimpleNamespace(
            method="DELETE", match_info={"id": "imported"}, query={},
            headers={"If-Match": f'"{self.store.read().revision}"'}, app={"stats": stats},
        )
        response = asyncio.run(api.model(request))
        self.assertEqual(response.status, 200)
        self.assertTrue(json.loads(response.body)["data"]["deleted"])
        stats.queue_model_deletion.assert_awaited_once_with("imported", "old-alias")
        stats.delete_model_stats.assert_awaited_once_with("imported", "old-alias")

    def test_model_categories_keep_empty_groups_and_include_disabled_models(self):
        self.write(lambda state: self.make_model(state, "enabled", local_model("Chat enabled")))
        self.write(lambda state: self.make_model(
            state, "disabled", local_model("Chat disabled") | {"enabled": False},
        ))
        self.write(lambda state: self.make_model(
            state, "agent", local_model("Agent chat") | {"scene": "agent"},
        ))
        api = ModelConfigAPI(self.store)

        async def categories(query):
            response = await api.models_by_category(SimpleNamespace(query=query))
            return json.loads(response.body)["data"]

        all_models = asyncio.run(categories({}))
        self.assertEqual(all_models["revision"], self.store.read().revision)
        pipeline, knowledge, agent = all_models["scenes"]
        self.assertEqual([item["scene"] for item in (pipeline, knowledge, agent)], ["pipeline", "knowledge", "agent"])
        self.assertIn({"kind": "MinerU", "models": []}, pipeline["categories"])
        self.assertEqual({row["kind"] for row in knowledge["categories"]}, {"LLM", "VLM", "Embedding"})

        filtered = asyncio.run(categories({"scene": "pipeline", "kind": "LLM", "q": "chat"}))["scenes"]
        self.assertEqual(len(filtered), 1)
        (category,) = filtered[0]["categories"]
        self.assertEqual(category["kind"], "LLM")
        self.assertEqual(
            {model["id"]: model["enabled"] for model in category["models"]},
            {"enabled": True, "disabled": False},
        )

    def test_model_lookup_wraps_success_and_validation_errors(self):
        self.write(lambda state: self.make_model(state, "one", local_model("Chat one")))
        api = ModelConfigAPI(self.store)

        async def lookup():
            api.operations = asyncio.Semaphore(1)
            handle = api.handle_errors(api.model)
            found = await handle(SimpleNamespace(method="GET", match_info={"id": "one"}))
            missing = await handle(SimpleNamespace(method="GET", match_info={"id": "missing"}))
            invalid_catalog = await api.handle_errors(api.catalog)(SimpleNamespace(query={}))
            return found, missing, invalid_catalog

        found, missing, invalid_catalog = asyncio.run(lookup())
        payloads = [json.loads(response.body) for response in (found, missing, invalid_catalog)]
        request_ids = set()
        for payload in payloads:
            self.assertEqual(set(payload), {"code", "msg", "data", "request_id"})
            self.assertRegex(payload["request_id"], r"^\d{14}[0-9a-f]{8}$")
            request_ids.add(payload["request_id"])
        self.assertEqual(len(request_ids), 3)
        self.assertEqual(found.status, 200)
        self.assertEqual(payloads[0]["code"], 0)
        self.assertEqual(payloads[0]["data"]["model"]["id"], "one")
        self.assertEqual(payloads[0]["data"]["revision"], found.headers["ETag"].strip('"'))
        self.assertEqual((missing.status, payloads[1]["code"], payloads[1]["msg"]),
                         (404, "not_found", "Model was not found"))
        self.assertEqual(payloads[1]["data"], {})
        self.assertEqual((invalid_catalog.status, payloads[2]["code"], payloads[2]["data"]),
                         (422, "invalid_config", {"field": "scene"}))

    def test_conflicting_route_names_are_not_overwritten_during_migration(self):
        self.path.write_text(
            "same: {base_url: 'http://one', style: chat, concurrency: 2}\n"
            "models:\n  same: {base_url: 'http://two', style: chat, concurrency: 2}\n",
            encoding="utf-8",
        )
        before = self.path.read_bytes()
        with self.assertRaises(ConfigError) as caught:
            self.write(lambda _: None)
        self.assertEqual(caught.exception.status, 409)
        self.assertEqual(self.path.read_bytes(), before)

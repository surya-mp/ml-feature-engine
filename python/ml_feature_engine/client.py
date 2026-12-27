"""Small synchronous client suitable for notebooks and training pipelines."""
from __future__ import annotations
from typing import Any
import httpx

class FeatureEngineClient:
    def __init__(self, base_url: str = "http://localhost:8080", timeout: float = 5.0):
        self._client = httpx.Client(base_url=base_url.rstrip("/"), timeout=timeout)

    def register_entity(self, name: str, join_key: str, description: str = "") -> dict[str, Any]:
        return self._request("POST", "/v1/entities", {"name": name, "joinKey": join_key, "description": description})

    def register_feature(self, definition: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/v1/features", definition)

    def get_online_features(self, entity: str, entity_id: str, features: list[str] | None = None) -> dict[str, Any]:
        return self._client.get(f"/v1/online/{entity}/{entity_id}", params={"features": features}).raise_for_status().json()

    def materialize(self, features: list[str], start: str, end: str, backfill: bool = False) -> dict[str, Any]:
        return self._request("POST", "/v1/materializations", {"features": features, "start": start, "end": end, "backfill": backfill})

    def _request(self, method: str, path: str, body: dict[str, Any]) -> dict[str, Any]:
        return self._client.request(method, path, json=body).raise_for_status().json()

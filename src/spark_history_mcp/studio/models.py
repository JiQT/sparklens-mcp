"""Provider adapters limited to a fixed endpoint and numeric investigation evidence."""

import json
import logging
import os
import tomllib
from pathlib import Path

import httpx

PROVIDERS = {
    "deepseek": ("https://api.deepseek.com/chat/completions", "deepseek-flash"),
    "openai": ("https://api.openai.com/v1/chat/completions", "gpt-4.3-astra"),
}


CONFIG_PATH = Path.home() / ".config" / "sparklens" / "config.toml"


def _settings(provider):
    default = PROVIDERS[provider][1]
    try:
        section = tomllib.loads(CONFIG_PATH.read_text(encoding="utf-8-sig")).get(
            provider, {}
        )
        if not isinstance(section, dict) or not all(
            isinstance(section.get(k, ""), str) for k in ("api_key", "model")
        ):
            raise ValueError
    except FileNotFoundError:
        section = {}
    except (OSError, ValueError):
        logging.getLogger(__name__).warning(
            "Cannot read SparkLens settings for %s in %s. Check TOML syntax and file permissions.",
            provider,
            CONFIG_PATH,
        )
        section = {}
    prefix = provider.upper()
    key = os.getenv(prefix + "_API_KEY", section.get("api_key", "")).strip()
    model = os.getenv(prefix + "_MODEL", section.get("model", "")).strip() or default
    return key, model


def configured(provider):
    return bool(_settings(provider)[0])


async def ask(provider, instruction, evidence):
    url = PROVIDERS[provider][0]
    key, model = _settings(provider)
    if not key:
        raise ValueError("Missing model API key")
    payload = {
        "model": model,
        "messages": [
            {"role": "system", "content": instruction},
            {
                "role": "user",
                "content": json.dumps(evidence, ensure_ascii=False, allow_nan=False),
            },
        ],
    }
    if provider == "deepseek":
        payload["thinking"] = {"type": "disabled"}
    async with httpx.AsyncClient(timeout=25, follow_redirects=False) as client:
        res = await client.post(
            url, headers={"Authorization": "Bearer " + key}, json=payload
        )
        res.raise_for_status()
        content = res.json()["choices"][0]["message"]["content"]
        if not isinstance(content, str) or not content.strip():
            raise ValueError("Empty answer")
        return content.strip()[:1800]

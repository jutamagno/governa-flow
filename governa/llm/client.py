import json
import logging
import os
import re
from typing import Any

import httpx

logger = logging.getLogger(__name__)

OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "http://localhost:11434")
DEFAULT_MODEL = os.getenv("GOVERNA_LLM_MODEL", "llama3.2:3b")
DEFAULT_TIMEOUT = int(os.getenv("GOVERNA_LLM_TIMEOUT", "120"))

# Options tuned for deterministic, structured output
_GENERATE_OPTIONS = {
    "temperature": 0.1,
    "num_predict": 512,
    "top_p": 0.9,
    "repeat_penalty": 1.1,
}


def _extract_json_text(text: str) -> str:
    """Pull the first JSON object out of text that may contain prose or markdown."""
    # Markdown code block: ```json { ... } ```
    match = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", text, re.DOTALL)
    if match:
        return match.group(1)
    # Bare JSON object anywhere in the text
    match = re.search(r"\{[^{}]*\}", text, re.DOTALL)
    if match:
        return match.group(0)
    return text


class OllamaClient:
    """
    Thin wrapper around the Ollama /api/generate endpoint.
    Compatible with the Bedrock interface pattern: swap OLLAMA_BASE_URL
    and model name to migrate to AWS Bedrock without changing call sites.
    """

    def __init__(
        self,
        base_url: str = OLLAMA_BASE_URL,
        model: str = DEFAULT_MODEL,
        timeout: int = DEFAULT_TIMEOUT,
    ):
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.timeout = timeout

    def generate(self, prompt: str) -> str:
        """Return raw text from the model."""
        payload = {
            "model": self.model,
            "prompt": prompt,
            "stream": False,
            "options": _GENERATE_OPTIONS,
        }
        try:
            resp = httpx.post(
                f"{self.base_url}/api/generate",
                json=payload,
                timeout=self.timeout,
            )
            resp.raise_for_status()
            return resp.json()["response"].strip()
        except httpx.HTTPError as exc:
            logger.error("Ollama request failed: %s", exc)
            raise

    def generate_json(
        self,
        prompt: str,
        required_keys: list[str] | None = None,
        retries: int = 3,
    ) -> tuple[dict[str, Any] | None, float]:
        """
        Generate and parse a JSON response.

        Returns (parsed_dict, confidence) where confidence reflects how
        cleanly the model produced valid JSON with all required keys.
        Returns (None, 0.0) if all retries are exhausted.
        """
        required_keys = required_keys or []

        for attempt in range(retries):
            try:
                raw = self.generate(prompt)
                json_text = _extract_json_text(raw)
                parsed = json.loads(json_text)

                missing = [k for k in required_keys if k not in parsed]
                if missing:
                    logger.warning(
                        "Attempt %d: JSON missing keys %s", attempt + 1, missing
                    )
                    if attempt < retries - 1:
                        continue

                confidence = 1.0 - 0.15 * len(missing) - 0.1 * attempt
                return parsed, max(0.0, confidence)

            except json.JSONDecodeError as exc:
                logger.warning("Attempt %d: JSON parse error: %s", attempt + 1, exc)

        return None, 0.0

    # ── Convenience methods ───────────────────────────────────────────────────

    def describe_column(
        self,
        col_name: str,
        dtype: str,
        nullable: bool,
        sample_values: list,
        sibling_columns: list[str],
    ) -> str:
        from governa.llm.prompts import COLUMN_DESCRIPTION_COT

        prompt = COLUMN_DESCRIPTION_COT.format(
            col_name=col_name,
            dtype=dtype,
            nullable=nullable,
            sample_values=sample_values[:10],
            sibling_columns=sibling_columns[:15],
        )
        return self.generate(prompt)

    def assess_semantic_drift(
        self,
        col_name: str,
        previous_description: str,
        current_sample: list,
        sibling_columns: list[str],
        days_ago: int | str,
    ) -> tuple[dict | None, float]:
        from governa.llm.prompts import SEMANTIC_DRIFT_ASSESSMENT

        prompt = SEMANTIC_DRIFT_ASSESSMENT.format(
            col_name=col_name,
            previous_description=previous_description,
            current_sample=current_sample[:10],
            sibling_columns=sibling_columns[:15],
            days_ago=days_ago,
        )
        return self.generate_json(
            prompt,
            required_keys=["still_valid", "confidence", "drift_type", "reasoning"],
        )

    def detect_pii(
        self,
        col_name: str,
        dtype: str,
        sample_values: list,
    ) -> tuple[dict | None, float]:
        from governa.llm.prompts import PII_DETECTION_EXPERT

        prompt = PII_DETECTION_EXPERT.format(
            col_name=col_name,
            dtype=dtype,
            sample_values=sample_values[:10],
        )
        return self.generate_json(
            prompt,
            required_keys=["is_pii", "pii_category", "confidence"],
        )

    def select_tool(self, memory_snapshot: list, tools: dict[str, str]) -> str | None:
        from governa.llm.prompts import TOOL_SELECTION

        prompt = TOOL_SELECTION.format(
            memory_snapshot=memory_snapshot[-3:],
            tools="\n".join(f"  {k}: {v}" for k, v in tools.items()),
        )
        raw = self.generate(prompt).strip()
        cleaned = raw.split()[0] if raw else ""
        if cleaned == "DONE":
            return None
        if cleaned in tools:
            return cleaned
        # fuzzy fallback: find closest tool name in the response
        for tool_name in tools:
            if tool_name in raw:
                return tool_name
        logger.warning("Tool selection returned unrecognised value: %r", raw)
        return None

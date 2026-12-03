import os

import httpx
from pydantic import BaseModel


class ModelError(RuntimeError):
    pass


class ModelAPI:
    def __init__(self, client: httpx.AsyncClient) -> None:
        self.client = client
        self.model = os.environ["LLM_MODEL"]
        self.url = os.environ["LLM_BASE_URL"].rstrip("/") + "/chat/completions"
        self.api_key = os.environ["LLM_API_KEY"]

    async def complete[T: BaseModel](
        self, schema: type[T], system: str, user: str
    ) -> T:
        try:
            response = await self.client.post(
                self.url,
                headers={"Authorization": f"Bearer {self.api_key}"},
                json={
                    "model": self.model,
                    "messages": [
                        {"role": "system", "content": system},
                        {"role": "user", "content": user},
                    ],
                    "max_completion_tokens": 1024,
                    "reasoning_effort": "minimal",
                    "response_format": {
                        "type": "json_schema",
                        "json_schema": {
                            "name": schema.__name__,
                            "strict": True,
                            "schema": schema.model_json_schema(),
                        },
                    },
                },
            )
            response.raise_for_status()
        except httpx.HTTPStatusError as exc:
            raise ModelError(f"Model API HTTP {exc.response.status_code}") from None
        except httpx.RequestError:
            raise ModelError("Model API connection failed or timed out") from None

        try:
            content = response.json()["choices"][0]["message"]["content"]
            return schema.model_validate_json(content)
        except (KeyError, IndexError, TypeError, ValueError):
            raise ModelError("Model API returned an invalid structured response") from None
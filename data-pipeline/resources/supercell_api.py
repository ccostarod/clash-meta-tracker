import asyncio
from typing import Any, Dict, List

import aiohttp
from dagster import ConfigurableResource


class SupercellAPIResource(ConfigurableResource):
    """
    Classe para interagir com a API da supercell de forma assíncrona.
    Gerencia a autenticação, timeout e retry com backoff exponencial.
    """

    api_key: str
    base_url: str
    request_timeout: int = 30
    max_retries: int = 3

    def _get_headers(self) -> Dict[str, str]:
        return {"Authorization": f"Bearer {self.api_key}"}

    async def fetch_endpoint(
        self, session: aiohttp.ClientSession, endpoint: str
    ) -> Dict[str, Any]:
        """GET assíncrono com timeout e retry exponencial para erros transitórios."""
        url = f"{self.base_url}{endpoint}"
        timeout = aiohttp.ClientTimeout(total=self.request_timeout)
        last_exc: Exception = Exception(f"Falha ao acessar {url}")

        for attempt in range(1, self.max_retries + 1):
            try:
                async with session.get(
                    url, headers=self._get_headers(), timeout=timeout
                ) as response:
                    if response.status == 200:
                        return await response.json()
                    text = await response.text()
                    exc = Exception(f"Erro na API {response.status}: {text}")
                    # Erros transitórios: rate-limit ou servidor indisponível
                    if response.status not in (429, 500, 502, 503, 504):
                        raise exc
                    last_exc = exc
            except (aiohttp.ClientConnectionError, asyncio.TimeoutError) as e:
                last_exc = e

            if attempt < self.max_retries:
                await asyncio.sleep(2 ** attempt)

        raise last_exc

    async def fetch_all_battlelogs(
        self, player_tags: List[str], max_concurrency: int = 50
    ) -> List[Dict[str, Any]]:
        """
        Busca os battlelogs de múltiplos jogadores simultaneamente.
        Usa um Semaphore para não sermos banidos por excesso de requisições (429).
        """
        semaphore = asyncio.Semaphore(max_concurrency)
        session_timeout = aiohttp.ClientTimeout(total=self.request_timeout)

        async with aiohttp.ClientSession(timeout=session_timeout) as session:
            tasks = []

            async def fetch_with_semaphore(tag: str):
                clean_tag = tag.replace("#", "%23")
                endpoint = f"/players/{clean_tag}/battlelog"

                async with semaphore:
                    try:
                        data = await self.fetch_endpoint(session, endpoint)
                        return {"tag": tag, "data": data}
                    except Exception as e:
                        return {"tag": tag, "error": str(e)}

            for tag in player_tags:
                tasks.append(fetch_with_semaphore(tag))

            # O asyncio.gather executa todas as tarefas "ao mesmo tempo"
            return await asyncio.gather(*tasks)
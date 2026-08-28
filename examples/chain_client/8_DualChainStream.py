"""Use the official SDK and the quants extension with different Chain Streams.

The official SDK listens for derivative trades on its configured mainnet Chain
Stream. The quants client listens for funding updates on the endpoint provided
through ``QUANTS_CHAIN_STREAM_ENDPOINT``.

For a TLS endpoint:

    QUANTS_CHAIN_STREAM_ENDPOINT=quants.example.com:443 \
        poetry run python examples/chain_client/8_DualChainStream.py

For an insecure endpoint, also set ``QUANTS_CHAIN_STREAM_INSECURE=1``.
"""

import asyncio
import os
from typing import Any, Dict

from grpc import RpcError

from injective_quants import ChainStreamClient, chain_stream_pb
from pyinjective.async_client_v2 import AsyncClient
from pyinjective.core.network import Network

BTC_USDC_PERP = "0x0ee7ca44147bab6ec81ac293b5fe7915488e612af59964b2d663d6008d861dee"
INJ_USDC_PERP = "0x790aee464fbbd02cf4476444554c71d1225f7edfe15e6dc7f874c455fd883d31"
MARKET_IDS = [BTC_USDC_PERP, INJ_USDC_PERP]


async def process_official_stream(event: Dict[str, Any]) -> None:
    for trade in event["derivativeTrades"]:
        print("official stream trade", trade)


async def process_quants_stream(event: Dict[str, Any]) -> None:
    for funding in event["marketFundingUpdates"]:
        print("quants stream funding", funding)


def process_stream_error(stream_name: str):
    def process_error(exception: RpcError) -> None:
        print(f"{stream_name} failed: {exception}")

    return process_error


async def main() -> None:
    quants_endpoint = os.environ["QUANTS_CHAIN_STREAM_ENDPOINT"]

    official_network = Network.mainnet()
    quants_network = Network.mainnet()
    quants_network.chain_stream_endpoint = quants_endpoint

    if os.getenv("QUANTS_CHAIN_STREAM_INSECURE") == "1":
        quants_network.chain_stream_channel_credentials = None

    if official_network.chain_stream_endpoint == quants_network.chain_stream_endpoint:
        raise ValueError("The official and quants Chain Stream endpoints must be different")

    official_client = AsyncClient(official_network)
    quants_client = ChainStreamClient(quants_network)
    composer = await official_client.composer()

    official_task = asyncio.create_task(
        official_client.listen_chain_stream_updates(
            callback=process_official_stream,
            on_status_callback=process_stream_error("official stream"),
            derivative_trades_filter=composer.chain_stream_trades_filter(market_ids=MARKET_IDS),
        )
    )
    quants_task = asyncio.create_task(
        quants_client.listen(
            callback=process_quants_stream,
            on_status_callback=process_stream_error("quants stream"),
            market_funding_filter=chain_stream_pb.MarketFundingFilter(market_ids=MARKET_IDS),
        )
    )

    tasks = [official_task, quants_task]
    try:
        await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

        await quants_client.close()
        await official_client.close_chain_stream_channel()
        await official_client.close_chain_channel()
        await official_client.exchange_channel.close()
        await official_client.explorer_channel.close()


if __name__ == "__main__":
    asyncio.run(main())

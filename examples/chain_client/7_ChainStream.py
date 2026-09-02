import asyncio
from typing import Any, Dict

from grpc import RpcError

from injective_quants import ChainStreamClient, chain_stream_pb
from pyinjective.core.network import Network


async def chain_stream_event_processor(event: Dict[str, Any]):
    for trade in event["derivativeTrades"]:
        print("trade", trade)

    for funding_update in event["marketFundingUpdates"]:
        print("funding payment", funding_update["fundingPayment"])


def stream_error_processor(exception: RpcError):
    print(f"There was an error listening to chain stream updates ({exception})")


def stream_closed_processor():
    print("The chain stream updates stream has been closed")


async def main() -> None:
    network = Network.mainnet()

    client = ChainStreamClient(network)

    btc_usdc_perp_market = "0x0ee7ca44147bab6ec81ac293b5fe7915488e612af59964b2d663d6008d861dee"
    inj_usdc_perp_market = "0x790aee464fbbd02cf4476444554c71d1225f7edfe15e6dc7f874c455fd883d31"
    market_ids = [btc_usdc_perp_market, inj_usdc_perp_market]

    task = asyncio.create_task(
        client.listen(
            callback=chain_stream_event_processor,
            on_end_callback=stream_closed_processor,
            on_status_callback=stream_error_processor,
            derivative_trades_filter=chain_stream_pb.TradesFilter(market_ids=market_ids),
            market_funding_filter=chain_stream_pb.MarketFundingFilter(market_ids=market_ids),
        )
    )

    try:
        await asyncio.sleep(delay=60)
    finally:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        await client.close()


if __name__ == "__main__":
    asyncio.run(main())

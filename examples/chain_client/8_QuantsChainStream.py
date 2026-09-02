"""Listen to quant-relevant events from the quants Chain Stream.

The client listens for trades, funding, oracle prices, positions, bank balances,
and subaccount deposits on the endpoint provided through
``QUANTS_CHAIN_STREAM_ENDPOINT``.

For a TLS endpoint:

    QUANTS_CHAIN_STREAM_ENDPOINT=quants.example.com:443 \
        poetry run python examples/chain_client/8_QuantsChainStream.py

For an insecure endpoint, also set ``QUANTS_CHAIN_STREAM_INSECURE=1``.
"""

import asyncio
import os
from typing import Any, Dict

from grpc import RpcError

from injective_quants import ChainStreamClient, chain_stream_pb
from pyinjective.core.network import Network
from pyinjective.wallet import Address

BTC_USDC_PERP = "0x0ee7ca44147bab6ec81ac293b5fe7915488e612af59964b2d663d6008d861dee"
INJ_USDC_PERP = "0x790aee464fbbd02cf4476444554c71d1225f7edfe15e6dc7f874c455fd883d31"
MARKET_IDS = [BTC_USDC_PERP, INJ_USDC_PERP]

BTC_USDC_ORACLE_BASE = "0x00039d9e45394f473ab1f050a1b963e6b05351e52d71e507509ada0c95ed75b8"
INJ_USDC_ORACLE_BASE = "0x000344d7a7d81f051ee273a63f94f8bef7d44ca89aa03e0c5bf4d085df19adb6"
USDC_ORACLE_QUOTE = "0x00038f83323b6b08116d1614cf33a9bd71ab5e0abf0c9f1b783a74a43e7bd992"
ORACLE_SYMBOLS = [BTC_USDC_ORACLE_BASE, INJ_USDC_ORACLE_BASE, USDC_ORACLE_QUOTE]

WALLET_ADDRESSES = [
    "inj1qly5yg2lrck8nneuw8ut7ak0pcv8vq7dpuqtmr",
    "inj1xah26mtc37j3rt5rd3u8heg07rhvhjr64l9u5g",
]


async def process_quants_stream(event: Dict[str, Any]) -> None:
    for funding in event.get("marketFundingUpdates", []):
        print(
            "quants stream funding payment",
            funding["marketId"],
            funding.get("fundingPayment"),
            funding.get("markPrice"),
        )

    for oracle_price in event.get("oraclePrices", []):
        print("quants stream oracle", oracle_price)

    for trade in event.get("derivativeTrades", []):
        print("quants stream trade", trade)

    for position in event.get("positions", []):
        print("quants stream position", position)

    for balance in event.get("bankBalances", []):
        print("quants stream wallet balance", balance)

    for deposits in event.get("subaccountDeposits", []):
        print("quants stream subaccount deposits", deposits)


def process_stream_error(exception: RpcError) -> None:
    print(f"quants stream failed: {exception}")


async def main() -> None:
    quants_endpoint = os.environ["QUANTS_CHAIN_STREAM_ENDPOINT"]
    subaccount_ids = [Address.from_acc_bech32(wallet).get_subaccount_id(index=0) for wallet in WALLET_ADDRESSES]

    for wallet, subaccount_id in zip(WALLET_ADDRESSES, subaccount_ids):
        print(f"watching wallet {wallet}, subaccount 0: {subaccount_id}")

    quants_network = Network.mainnet()
    quants_network.chain_stream_endpoint = quants_endpoint

    if os.getenv("QUANTS_CHAIN_STREAM_INSECURE") == "1":
        quants_network.chain_stream_channel_credentials = None

    quants_client = ChainStreamClient(quants_network)

    try:
        await quants_client.listen(
            callback=process_quants_stream,
            on_status_callback=process_stream_error,
            bank_balances_filter=chain_stream_pb.BankBalancesFilter(accounts=WALLET_ADDRESSES),
            subaccount_deposits_filter=chain_stream_pb.SubaccountDepositsFilter(subaccount_ids=subaccount_ids),
            derivative_trades_filter=chain_stream_pb.TradesFilter(
                subaccount_ids=["*"],
                market_ids=MARKET_IDS,
            ),
            positions_filter=chain_stream_pb.PositionsFilter(
                subaccount_ids=subaccount_ids,
                market_ids=MARKET_IDS,
            ),
            oracle_price_filter=chain_stream_pb.OraclePriceFilter(symbol=ORACLE_SYMBOLS),
            market_funding_filter=chain_stream_pb.MarketFundingFilter(market_ids=MARKET_IDS),
        )
    finally:
        await quants_client.close()


if __name__ == "__main__":
    asyncio.run(main())

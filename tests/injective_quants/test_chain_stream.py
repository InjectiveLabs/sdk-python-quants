from google.protobuf import json_format

from injective_quants import MarketFundingFilter, PerpetualMarketFunding, StreamResponse, chain_stream_pb
from injective_quants.proto.injective.quants.chainstream.v1 import query_pb2 as quants_stream_pb
from pyinjective.proto.injective.stream.v2 import query_pb2 as official_stream_pb


def test_official_and_quants_protobuf_types_can_coexist():
    official_request = official_stream_pb.StreamRequest()
    quants_filter = MarketFundingFilter(market_ids=["btc-market", "inj-market"])

    assert official_request.DESCRIPTOR.file.name == "injective/stream/v2/query.proto"
    assert quants_filter.DESCRIPTOR.file.name.endswith("injective/quants/chainstream/v1/query.proto")


def test_market_funding_response_round_trip():
    response = StreamResponse(
        block_height=123,
        block_time=456,
        market_funding_updates=[
            quants_stream_pb.MarketFundingUpdate(
                market_id="btc-market",
                funding=PerpetualMarketFunding(
                    cumulative_funding="10",
                    cumulative_price="20",
                    last_timestamp=456,
                ),
                is_hourly_funding=True,
                funding_payment="0.0001",
                mark_price="60000",
            )
        ],
    )

    decoded = StreamResponse.FromString(response.SerializeToString())

    assert decoded.block_height == 123
    assert decoded.market_funding_updates[0].market_id == "btc-market"
    assert decoded.market_funding_updates[0].funding_payment == "0.0001"


def test_market_funding_payment_keeps_wire_field_four_and_json_name():
    field = quants_stream_pb.MarketFundingUpdate.DESCRIPTOR.fields_by_name["funding_payment"]
    # Field 4 was previously named funding_rate. Keeping the number makes
    # responses emitted by both sides of the network upgrade wire-compatible.
    decoded = quants_stream_pb.MarketFundingUpdate.FromString(b"\x22\x060.0001")

    assert field.number == 4
    assert decoded.funding_payment == "0.0001"
    assert json_format.MessageToDict(decoded) == {"fundingPayment": "0.0001"}


def test_stream_request_supports_all_chain_stream_filters():
    request = chain_stream_pb.StreamRequest(
        bank_balances_filter=chain_stream_pb.BankBalancesFilter(accounts=["inj1account"]),
        derivative_trades_filter=chain_stream_pb.TradesFilter(market_ids=["btc-market"]),
        positions_filter=chain_stream_pb.PositionsFilter(subaccount_ids=["subaccount"]),
        oracle_price_filter=chain_stream_pb.OraclePriceFilter(symbol=["BTC"]),
        market_funding_filter=chain_stream_pb.MarketFundingFilter(market_ids=["btc-market"]),
    )

    assert request.bank_balances_filter.accounts == ["inj1account"]
    assert request.derivative_trades_filter.market_ids == ["btc-market"]
    assert request.positions_filter.subaccount_ids == ["subaccount"]
    assert request.oracle_price_filter.symbol == ["BTC"]
    assert request.market_funding_filter.market_ids == ["btc-market"]

    assert set(chain_stream_pb.StreamRequest.DESCRIPTOR.fields_by_name) == {
        "bank_balances_filter",
        "subaccount_deposits_filter",
        "spot_trades_filter",
        "derivative_trades_filter",
        "spot_orders_filter",
        "derivative_orders_filter",
        "spot_orderbooks_filter",
        "derivative_orderbooks_filter",
        "positions_filter",
        "oracle_price_filter",
        "order_failures_filter",
        "conditional_order_trigger_failures_filter",
        "market_funding_filter",
    }

    assert set(chain_stream_pb.StreamResponse.DESCRIPTOR.fields_by_name) == {
        "block_height",
        "block_time",
        "bank_balances",
        "subaccount_deposits",
        "spot_trades",
        "derivative_trades",
        "spot_orders",
        "derivative_orders",
        "spot_orderbook_updates",
        "derivative_orderbook_updates",
        "positions",
        "oracle_prices",
        "gas_price",
        "order_failures",
        "conditional_order_trigger_failures",
        "market_funding_updates",
    }

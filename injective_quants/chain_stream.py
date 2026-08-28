import inspect
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from google.protobuf import json_format
from grpc import RpcError

from pyinjective.core.network import Network

from injective_quants.proto.injective.quants.chainstream.v1 import query_pb2

EventCallback = Callable[[dict[str, Any]], Awaitable[None] | None]
ErrorCallback = Callable[[RpcError], Awaitable[None] | None]
ClosedCallback = Callable[[], Awaitable[None] | None]


class ChainStreamClient:
    """Chain Stream client for extensions not yet available in injective-py."""

    STREAM_V2_METHOD = "/injective.stream.v2.Stream/StreamV2"

    def __init__(self, network: Network):
        self._network = network
        self._channel = network.create_chain_stream_grpc_channel()
        self._stream_v2 = self._channel.unary_stream(
            self.STREAM_V2_METHOD,
            request_serializer=query_pb2.StreamRequest.SerializeToString,
            response_deserializer=query_pb2.StreamResponse.FromString,
            _registered_method=True,
        )

    async def listen(
        self,
        callback: EventCallback,
        on_end_callback: ClosedCallback | None = None,
        on_status_callback: ErrorCallback | None = None,
        bank_balances_filter: query_pb2.BankBalancesFilter | None = None,
        subaccount_deposits_filter: query_pb2.SubaccountDepositsFilter | None = None,
        spot_trades_filter: query_pb2.TradesFilter | None = None,
        derivative_trades_filter: query_pb2.TradesFilter | None = None,
        spot_orders_filter: query_pb2.OrdersFilter | None = None,
        derivative_orders_filter: query_pb2.OrdersFilter | None = None,
        spot_orderbooks_filter: query_pb2.OrderbookFilter | None = None,
        derivative_orderbooks_filter: query_pb2.OrderbookFilter | None = None,
        positions_filter: query_pb2.PositionsFilter | None = None,
        oracle_price_filter: query_pb2.OraclePriceFilter | None = None,
        order_failures_filter: query_pb2.OrderFailuresFilter | None = None,
        conditional_order_trigger_failures_filter: query_pb2.ConditionalOrderTriggerFailuresFilter | None = None,
        market_funding_filter: query_pb2.MarketFundingFilter | None = None,
    ) -> None:
        """Listen for any combination of Chain Stream v2 events."""
        request = query_pb2.StreamRequest(
            bank_balances_filter=bank_balances_filter,
            subaccount_deposits_filter=subaccount_deposits_filter,
            spot_trades_filter=spot_trades_filter,
            derivative_trades_filter=derivative_trades_filter,
            spot_orders_filter=spot_orders_filter,
            derivative_orders_filter=derivative_orders_filter,
            spot_orderbooks_filter=spot_orderbooks_filter,
            derivative_orderbooks_filter=derivative_orderbooks_filter,
            positions_filter=positions_filter,
            oracle_price_filter=oracle_price_filter,
            order_failures_filter=order_failures_filter,
            conditional_order_trigger_failures_filter=conditional_order_trigger_failures_filter,
            market_funding_filter=market_funding_filter,
        )
        stream = self._stream_v2(request, metadata=self._network.chain_cookie_assistant.metadata())

        try:
            async for response in stream:
                event = json_format.MessageToDict(
                    response,
                    always_print_fields_with_no_presence=True,
                )
                await self._invoke(callback, event)
        except RpcError as exception:
            if on_status_callback is None:
                raise
            await self._invoke(on_status_callback, exception)
        finally:
            if on_end_callback is not None:
                await self._invoke(on_end_callback)

    async def listen_funding_updates(
        self,
        callback: EventCallback,
        market_ids: Sequence[str] | None = None,
        on_end_callback: ClosedCallback | None = None,
        on_status_callback: ErrorCallback | None = None,
    ) -> None:
        """Convenience method for perpetual funding updates only."""
        await self.listen(
            callback=callback,
            on_end_callback=on_end_callback,
            on_status_callback=on_status_callback,
            market_funding_filter=query_pb2.MarketFundingFilter(market_ids=list(market_ids or ["*"])),
        )

    async def close(self) -> None:
        await self._channel.close()

    @staticmethod
    async def _invoke(callback: Callable[..., Any], *args: Any) -> None:
        result = callback(*args)
        if inspect.isawaitable(result):
            await result

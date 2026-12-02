"""Public SDK integration against the unmodified EXI and retained Bybit bytes.

Authority: governance §§ Facts, Scope, The book, The rest; market_stream.proto,
services.proto, transport_facts.proto; docs/venues/bybit.md. Module: EXI.
Interface: the generated Python SDK over real loopback gRPC. Each case states
its observations below. These cases establish no live venue or private effect.
The Rust suite supplies evidence through its existing capture and fact readers.
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import unittest
import urllib.request
from collections.abc import AsyncGenerator, AsyncIterator
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

from exi import dto, enums
from exi.client import ExiClient, StreamDecodeFailure
from exi.errors import ContractValidationError
from exi.transport import create_transport

INPUT = json.loads(Path(os.environ["EXI_SUITE_INPUT"]).read_text())
FAMILY = enums.EventFamily
ORDINARY = enums.DemandClass.DEMAND_CLASS_ORDINARY
ADMITTED = enums.FeedAdmissionDisposition.FEED_ADMISSION_DISPOSITION_ADMITTED
CONNECTED = enums.FeedConnectionState.FEED_CONNECTION_STATE_CONNECTED


def decimal(value: dto.ExactDecimal) -> Decimal:
    return Decimal(int.from_bytes(value.unscaled, "big", signed=True)).scaleb(-value.scale)


def exact(value: int, scale: int) -> dto.ExactDecimal:
    """One exact decimal from a signed integer coefficient, canonical on the wire."""
    return dto.ExactDecimal(
        unscaled=value.to_bytes(max(1, (value.bit_length() + 8) // 8), "big", signed=True),
        scale=scale,
    )


class Surface(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.client = self.connect(INPUT["target"])
        self.feeds = [dto.FeedKey.from_bytes(base64.b64decode(feed)) for feed in INPUT["feeds"]]
        self.trade = next(feed for feed in self.feeds if feed.family == FAMILY.EVENT_FAMILY_TRADE)
        self.depth = next(
            feed for feed in self.feeds if feed.family == FAMILY.EVENT_FAMILY_DEPTH_DELTA
        )

    def connect(self, target: str) -> ExiClient:
        client = ExiClient(create_transport(target, client_id="exi-suite-sdk"))
        self.addAsyncCleanup(client.close)
        return client

    def stream(
        self, client: ExiClient, *feeds: dto.FeedKey
    ) -> AsyncGenerator[dto.MarketStreamItem | StreamDecodeFailure, None]:
        return client.market_data.stream_market_data(
            dto.MarketStreamRequest(
                consumer=self.id(),
                demand_class=ORDINARY,
                feeds=tuple(dto.FeedDemand(feed_key=feed, conflatable=False) for feed in feeds),
            )
        )

    async def item[T](self, stream: AsyncIterator[T | StreamDecodeFailure]) -> T:
        item = await asyncio.wait_for(anext(stream), INPUT["observation_seconds"])
        self.assertNotIsInstance(
            item, StreamDecodeFailure, "SDK could not decode a valid EXI stream item"
        )
        return item

    async def event(
        self, stream: AsyncIterator[dto.MarketStreamItem | StreamDecodeFailure]
    ) -> dto.NormalizedMarketEvent:
        while True:
            item = await self.item(stream)
            if item.event is not None:
                return item.event

    async def admission(
        self,
        stream: AsyncIterator[dto.MarketStreamItem | StreamDecodeFailure],
        expected: enums.FeedAdmissionDisposition = ADMITTED,
    ) -> dto.FeedAdmissionResult:
        item = await self.item(stream)
        self.assertIsNotNone(item.admission, "stream did not start with a per-feed admission")
        self.assertEqual(
            item.admission.disposition, expected, "feed admission disagreed with the contract"
        )
        return item.admission

    async def control(self, action: dict | None = None, venue: str | None = None) -> dict:
        origin = venue or INPUT["venue"]

        def request() -> dict:
            body = None if action is None else json.dumps(action).encode()
            path = "/__replay/state" if action is None else "/__replay"
            with urllib.request.urlopen(
                urllib.request.Request(origin + path, data=body)
            ) as response:
                return json.load(response)

        return await asyncio.to_thread(request)

    async def subscribed(self, venue: str | None = None) -> None:
        while (await self.control(venue=venue))["connections"] == 0:
            await asyncio.sleep(0.01)

    async def send(
        self, indices: list[int], *, delay_ms: int = 0, venue: str | None = None
    ) -> None:
        sent = await self.control(
            {"action": "frames", "indices": indices, "delay_ms": delay_ms}, venue
        )
        self.assertGreater(
            sent["connections"], 0, "no venue subscription received the retained input"
        )

    def depth_frames(self) -> list[dict]:
        topic = (
            f"orderbook.{self.depth.parameters.depth_levels}.{self.depth.instrument.venue_symbol}"
        )
        rows = [row for row in INPUT["frames"] if row["payload"].get("topic") == topic]
        snapshot = next(
            index for index, row in enumerate(rows) if row["payload"]["type"] == "snapshot"
        )
        chain = [rows[snapshot]]
        for row in rows[snapshot + 1 :]:
            if row["payload"]["type"] == "snapshot":
                break
            chain.append(row)
        self.assertGreaterEqual(
            len(chain), 3, "capture lacks a snapshot followed by two depth changes"
        )
        return chain

    async def catalog(self, symbol: str | None = None) -> dto.CatalogSnapshot:
        scope = dto.CatalogScope(
            venue=self.trade.instrument.venue, market_type=self.trade.instrument.market_type
        )
        while True:
            result = await self.client.catalog.list_catalog(
                dto.ListCatalogRequest(scope=scope, venue_symbol=symbol)
            )
            if result.snapshot is not None and result.snapshot.instruments:
                return result.snapshot
            await asyncio.sleep(0.01)

    async def test_catalog_and_identity(self) -> None:
        """GetIdentity and ListCatalog preserve the contract and retained instrument rules."""
        identity = (await self.client.discovery.get_identity(dto.IdentityRequest())).identity
        self.assertEqual(
            len(identity.source_git_sha), 40, "build identity omitted its source commit"
        )
        self.assertTrue(identity.target_triple, "build identity omitted its target")
        self.assertGreater(
            identity.contract_version.major, 0, "build identity omitted its contract version"
        )
        catalog = await self.catalog()
        symbol = self.trade.instrument.venue_symbol
        record = next(
            record for record in catalog.instruments if record.instrument.venue_symbol == symbol
        )
        raw = next(
            row
            for body in INPUT["catalogs"]
            for row in body["result"]["list"]
            if row["symbol"] == symbol
        )
        self.assertEqual(
            record.base_asset, raw["baseCoin"], "catalog changed the venue's base asset"
        )
        self.assertEqual(
            record.quote_asset, raw["quoteCoin"], "catalog changed the venue's quote asset"
        )
        self.assertEqual(
            decimal(record.filters.tick_size),
            Decimal(raw["priceFilter"]["tickSize"]),
            "catalog changed the venue's tick",
        )
        self.assertEqual(
            decimal(record.filters.step_size),
            Decimal(raw["lotSizeFilter"]["qtyStep"]),
            "catalog changed the venue's quantity step",
        )
        filtered = await self.catalog(symbol)
        self.assertEqual(
            tuple(row.instrument for row in filtered.instruments),
            (self.trade.instrument,),
            "symbol-filtered catalog returned another instrument",
        )
        self.assertGreater(
            catalog.observed_at.epoch_value, 0, "catalog omitted its observation time"
        )

    async def test_depth_lifecycle(self) -> None:
        """Raw relay: snapshot first, native and feed sequences, socket loss, new epoch, resubscription."""
        chain = self.depth_frames()
        stream = self.stream(self.client, self.depth)
        await self.admission(stream)
        await self.subscribed()
        previous = None
        first_epoch = None
        for row in chain[:3]:
            await self.send([row["index"]], delay_ms=10)
            event = await self.event(stream)
            expected_family = (
                FAMILY.EVENT_FAMILY_DEPTH_SNAPSHOT
                if row["payload"]["type"] == "snapshot"
                else FAMILY.EVENT_FAMILY_DEPTH_DELTA
            )
            self.assertEqual(
                event.feed_key.family,
                expected_family,
                "snapshot/delta order changed on the raw relay",
            )
            self.assertEqual(
                event.source_sequence_last,
                row["payload"]["data"]["u"],
                "raw relay changed the native update id",
            )
            if previous is not None and event.feed_key == previous.feed_key:
                self.assertEqual(
                    event.identity.feed_sequence,
                    previous.identity.feed_sequence + 1,
                    "EXI feed sequence skipped or repeated a delivered event",
                )
            previous = event
            first_epoch = event.connection_epoch
        await self.control({"action": "drop"})
        while True:
            item = await self.item(stream)
            if (
                item.connection is not None
                and item.connection.state == CONNECTED
                and item.connection.connection_epoch > first_epoch
            ):
                break
        await self.subscribed()
        await self.send([chain[0]["index"], chain[1]["index"]])
        snapshot = await self.event(stream)
        delta = await self.event(stream)
        self.assertEqual(
            snapshot.feed_key.family,
            FAMILY.EVENT_FAMILY_DEPTH_SNAPSHOT,
            "reconnected source did not deliver its fresh snapshot first",
        )
        self.assertGreater(
            snapshot.connection_epoch, first_epoch, "reconnected source reused the old epoch"
        )
        self.assertEqual(
            delta.connection_epoch,
            snapshot.connection_epoch,
            "one socket's snapshot and delta reported different epochs",
        )
        await self.client.close()
        client = self.connect(INPUT["target"])
        stream = self.stream(client, self.depth)
        await self.admission(stream)
        await self.subscribed()
        await self.send([chain[0]["index"], chain[1]["index"]])
        snapshot = await self.event(stream)
        self.assertEqual(
            snapshot.feed_key.family,
            FAMILY.EVENT_FAMILY_DEPTH_SNAPSHOT,
            "resubscribed consumer did not receive the new snapshot",
        )
        delta = await self.event(stream)
        self.assertEqual(
            delta.source_sequence_last,
            chain[1]["payload"]["data"]["u"],
            "resubscribed consumer received a replayed or different delta",
        )

    async def test_depth_reordered_frames(self) -> None:
        """Governance raw relay passes venue order, including an out-of-order update id."""
        chain = self.depth_frames()
        stream = self.stream(self.client, self.depth)
        await self.admission(stream)
        await self.subscribed()
        await self.send([chain[0]["index"], chain[2]["index"], chain[1]["index"]])
        for row in (chain[0], chain[2], chain[1]):
            event = await self.event(stream)
            self.assertEqual(
                event.source_sequence_last,
                row["payload"]["data"]["u"],
                "raw relay withheld or reordered a venue update",
            )

    async def test_undeclared_family_is_scoped(self) -> None:
        """One undeclared spot funding feed is refused beside an admitted futures trade."""
        instrument = replace(
            self.trade.instrument,
            market_type=enums.MarketType.MARKET_TYPE_SPOT,
            instrument_id=self.trade.instrument.instrument_id.replace("/futures/", "/spot/"),
        )
        undeclared = dto.FeedKey(
            instrument=instrument,
            family=FAMILY.EVENT_FAMILY_FUNDING_RATE,
            parameters=dto.FeedParameters(),
        )
        stream = self.stream(self.client, undeclared, self.trade)
        refusal = await self.admission(
            stream, enums.FeedAdmissionDisposition.FEED_ADMISSION_DISPOSITION_REJECTED_UNSUPPORTED
        )
        self.assertIsNotNone(refusal.problem, "undeclared family refusal omitted its reason")
        await self.admission(stream)
        await self.subscribed()
        row = next(
            row
            for row in INPUT["frames"]
            if row["payload"].get("topic", "").startswith("publicTrade.")
        )
        await self.send([row["index"]])
        self.assertEqual(
            (await self.event(stream)).feed_key,
            self.trade,
            "refused feed blocked the admitted feed",
        )

    async def test_unknown_instrument_is_refused(self) -> None:
        """A valid identity absent from the retained catalog must be refused on its feed."""
        await self.catalog()
        instrument = replace(
            self.trade.instrument,
            venue_symbol="EXISUITEABSENTUSDT",
            instrument_id="instrument://bybit/futures/EXISUITEABSENTUSDT",
        )
        stream = self.stream(self.client, replace(self.trade, instrument=instrument), self.trade)
        item = await self.item(stream)
        self.assertIsNotNone(item.admission, "unknown instrument got no admission answer")
        self.assertEqual(
            item.admission.disposition,
            enums.FeedAdmissionDisposition.FEED_ADMISSION_DISPOSITION_REJECTED_INVALID,
            "EXI admitted EXISUITEABSENTUSDT although the venue catalog contains no such instrument",
        )
        self.assertIsNotNone(
            item.admission.problem, "unknown instrument refusal omitted its reason"
        )
        self.assertEqual(item.admission.problem.error_id, 7619)
        self.assertEqual((await self.admission(stream)).feed_key, self.trade)

    async def test_transport_snapshot_and_lifecycle(self) -> None:
        """Administration sends current facts before its marker and observes stream open/close."""
        observer = self.connect(INPUT["target"])
        facts = observer.administration.stream_transport_facts(dto.StreamTransportFactsRequest())
        while True:
            fact = await self.item(facts)
            if fact.current_facts_sent is not None:
                self.assertTrue(
                    fact.current_facts_sent.producer.instance_id,
                    "transport snapshot omitted its producer",
                )
                break
        stream = self.stream(self.client, self.trade)
        await self.admission(stream)
        while True:
            fact = await self.item(facts)
            opened = fact.consumer_stream
            if opened is not None and opened.consumer == self.id() and opened.closed_at is None:
                break
        self.assertEqual(
            opened.demand_class, ORDINARY, "transport fact changed the consumer's demand class"
        )
        self.assertEqual(
            opened.admissions[0].feed_key, self.trade, "transport fact changed the stream's demand"
        )
        self.assertEqual(
            opened.admissions[0].disposition,
            ADMITTED,
            "transport fact changed the admission result",
        )

        # Consumers normally wait for the next item while their channel closes.
        async def consume() -> None:
            async for _ in stream:
                pass

        reading = asyncio.create_task(consume())
        await asyncio.sleep(0)
        reading.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await reading
        await stream.aclose()
        await self.client.close()
        while True:
            fact = await self.item(facts)
            if (
                fact.consumer_stream is not None
                and fact.consumer_stream.stream_id == opened.stream_id
                and fact.consumer_stream.closed_at is not None
            ):
                self.assertGreaterEqual(
                    fact.consumer_stream.closed_at.epoch_value,
                    opened.opened_at.epoch_value,
                    "stream closed before it opened",
                )
                break

    async def test_rollout_readiness_reports(self) -> None:
        """Deployment's report moves from blocked to ready after retained trade overlap, then back after socket loss."""
        successor = self.connect(INPUT["successor_target"])
        stream = self.stream(successor, self.trade)
        await self.admission(stream)
        await self.subscribed()
        await self.subscribed(INPUT["successor_venue"])
        log = Path(INPUT["successor_log"])

        async def report(ready: bool, after: int = 0) -> tuple[int, dict]:
            while True:
                lines = log.read_text().splitlines()
                for index, line in enumerate(lines[after:], after):
                    fields = json.loads(line).get("fields", {})
                    if (
                        fields.get("message") == "EXI rollout readiness changed"
                        and fields.get("ready") is ready
                    ):
                        return index + 1, fields
                await asyncio.sleep(0.01)

        before, blocked = await report(False)
        self.assertGreater(
            blocked["blocked_feeds"], 0, "readiness reported no blocked feed before own delivery"
        )
        row = next(
            row
            for row in INPUT["frames"]
            if row["payload"].get("topic", "").startswith("publicTrade.")
        )
        await self.send([row["index"]])
        await self.event(stream)
        await self.send([row["index"]], venue=INPUT["successor_venue"])
        after, ready = await report(True, before)
        self.assertEqual(ready["relays"], 1, "readiness did not count the demanded relay")
        self.assertEqual(ready["live_feeds"], 1, "readiness did not count the matching own stream")
        self.assertEqual(ready["blocked_feeds"], 0, "ready report still had a blocked feed")
        after = len(log.read_text().splitlines())
        await self.control({"action": "drop"}, INPUT["successor_venue"])
        _, blocked = await report(False, after)
        self.assertGreater(
            blocked["blocked_feeds"], 0, "rollout stayed ready after its own venue socket dropped"
        )

    async def test_conditional_forms_admit_an_unset_leg_trigger(self) -> None:
        """The SDK builds and decodes a conditional leg with no trigger of its own.

        The spot OCO's take-profit leg is a post-only limit and a USD-M leg
        takes its trigger from the envelope, so the contract admits that union
        unset and the SDK mirrors it instead of demanding a variant. The
        requests are valid contract messages, but the case judges only the
        SDK's handling of the union; the Rust validation is judged by the
        contract crate's tests.
        """
        account = dto.AccountIdentity(
            venue=enums.ExiVenue.EXI_VENUE_BINANCE, account_uid="account-1"
        )
        context = dto.ExecutionContext(account=account, namespace="test")
        spot = dto.InstrumentIdentity(
            instrument_id="instrument://binance/spot/BTCUSDT",
            venue=enums.ExiVenue.EXI_VENUE_BINANCE,
            market_type=enums.MarketType.MARKET_TYPE_SPOT,
            venue_symbol="BTCUSDT",
        )
        scope = dto.ExecutionAccountScope(account=account, wallet=enums.WalletKind.WALLET_KIND_SPOT)

        futures_scope = dto.ExecutionAccountScope(
            account=account, wallet=enums.WalletKind.WALLET_KIND_FUTURES
        )
        futures = dto.InstrumentIdentity(
            instrument_id="instrument://binance/futures/BTCUSDT",
            venue=enums.ExiVenue.EXI_VENUE_BINANCE,
            market_type=enums.MarketType.MARKET_TYPE_FUTURES,
            venue_symbol="BTCUSDT",
        )

        def leg(
            item_id: str,
            price: dto.ExactDecimal,
            trigger: dto.PriceTrigger | None,
            leg_scope: dto.ExecutionAccountScope = scope,
            instrument: dto.InstrumentIdentity = spot,
            constraint: enums.OrderExecutionConstraint = enums.OrderExecutionConstraint.ORDER_EXECUTION_CONSTRAINT_GTC,
        ) -> dto.ConditionalOrderLeg:
            return dto.ConditionalOrderLeg(
                client_item_id=item_id,
                order=dto.PlaceOrderRequest(
                    mutation=dto.MutationIdentity(
                        command_id=f"cmd-{item_id}", context=context, namespace="test"
                    ),
                    account_scope=leg_scope,
                    instrument=instrument,
                    side=enums.OrderSide.ORDER_SIDE_SELL,
                    order_type=enums.OrderType.ORDER_TYPE_LIMIT,
                    size=dto.OrderSize(base_quantity=exact(1, 3)),
                    price=price,
                    execution_constraint=constraint,
                    reduce_only=False,
                    position_side=enums.PositionSide.POSITION_SIDE_ONE_WAY,
                    margin_side_effect=enums.MarginSideEffect.MARGIN_SIDE_EFFECT_NONE,
                    client_order_id=f"bn_b1_BTCUSDT_{item_id}",
                    margin_mode=enums.MarginMode.MARGIN_MODE_UNSPECIFIED,
                    read_back=False,
                ),
                price_trigger=trigger,
                trailing_trigger=None,
            )

        stop = dto.PriceTrigger(
            reference=enums.TriggerReference.TRIGGER_REFERENCE_LAST,
            comparator=enums.TriggerComparator.TRIGGER_COMPARATOR_AT_OR_BELOW,
            price=exact(59000, 0),
        )
        oco = dto.PlaceConditionalOrderRequest(
            mutation=dto.MutationIdentity(command_id="cmd-oco", context=context, namespace="test"),
            account_scope=scope,
            instrument=spot,
            client_conditional_id="bn_cond_BTCUSDT_oco00001",
            specification=dto.ConditionalOrderSpecification(
                linked=dto.LinkedOrderGroup(
                    kind=enums.LinkedOrderKind.LINKED_ORDER_KIND_OCO,
                    legs=(
                        leg(
                            "takeprofit",
                            exact(61000, 0),
                            None,
                            constraint=enums.OrderExecutionConstraint.ORDER_EXECUTION_CONSTRAINT_POST_ONLY,
                        ),
                        leg("stoploss", exact(58800, 0), stop),
                    ),
                )
            ),
        )
        self.assertIsNone(
            oco.specification.linked.legs[0].price_trigger,
            "the SDK refused the OCO's post-only limit take-profit leg",
        )
        decoded = dto.PlaceConditionalOrderRequest.from_bytes(oco.to_bytes())
        self.assertIsNone(
            decoded.specification.linked.legs[0].price_trigger,
            "the SDK could not decode a leg without its own trigger",
        )
        self.assertIsNone(
            decoded.specification.linked.legs[0].trailing_trigger,
            "an unset union decoded a variant anyway",
        )

        usdm = dto.PlaceConditionalOrderRequest(
            mutation=dto.MutationIdentity(command_id="cmd-algo", context=context, namespace="test"),
            account_scope=futures_scope,
            instrument=futures,
            client_conditional_id="bn_cond_BTCUSDT_algo0001",
            specification=dto.ConditionalOrderSpecification(
                price_trigger=dto.PriceTrigger(
                    reference=enums.TriggerReference.TRIGGER_REFERENCE_MARK,
                    comparator=enums.TriggerComparator.TRIGGER_COMPARATOR_AT_OR_BELOW,
                    price=exact(59000, 0),
                ),
                triggered_legs=(leg("exit", exact(58800, 0), None, futures_scope, futures),),
            ),
        )
        decoded = dto.PlaceConditionalOrderRequest.from_bytes(usdm.to_bytes())
        self.assertIsNone(
            decoded.specification.triggered_legs[0].price_trigger,
            "the SDK could not decode a USD-M leg that takes its trigger from the envelope",
        )
        with self.assertRaises(ContractValidationError):
            replace(
                leg("both", exact(61000, 0), stop),
                trailing_trigger=dto.TrailingTrigger(
                    reference=enums.TriggerReference.TRIGGER_REFERENCE_LAST,
                    fraction=exact(1, 2),
                ),
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)

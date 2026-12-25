"""The US view's connector: a poller run (and restarted on failure) by the map's supervisor like any other, which
asks the service to do its next due job each round. Before first use it stands by and asks nothing; it never
counts as the map's feed (heard: None), never touches the map's REST helpers or flags, nor its own symbols' stream."""
from __future__ import annotations

from ..connectors.base import STANDBY, PollConnector


class UsMarketConnector(PollConnector):
    name = "us_market"
    title = "US stocks view (Alpaca REST)"
    interval = 10.0

    def __init__(self, ctx, service):
        super().__init__(ctx, {})
        self.service = service

    def available(self):
        return self.service.available()

    async def poll(self):
        worked = await self.service.round()
        self.health.detail = f"{self.service.state}: {self.service.detail}"
        return None if worked else STANDBY

    def heard(self, result, now: float):
        return None                          # (the map's coverage is its own feeds')

    def next_interval(self) -> float:
        return self.service.next_interval()

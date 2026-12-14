"""Engine-neutral storage contract for the self-hosted erg hub."""

from typing import Any, Dict, Optional, Protocol, Sequence, runtime_checkable


@runtime_checkable
class HubStore(Protocol):
    """Narrow storage boundary isolating hub HTTP and CLI code from the store engine."""

    def initialize(self, card: Optional[Any] = None) -> None: ...

    def accept_batch(
        self,
        raw: bytes,
        digest: str,
        *,
        enrollment: str,
        machine: str,
        generation: int,
        card: Optional[Any] = None,
    ) -> Dict[str, Any]: ...

    def accept_work(self, records: Sequence[Any]) -> Dict[str, int]: ...

    def delivery_status(self, machine: str, generation: int) -> int: ...

    def scorecard(self, start: int, end: int, card: Optional[Any] = None) -> Dict[str, Any]: ...

    def close_expired(
        self, now: int, card: Optional[Any] = None, *, stop: Optional[Any] = None
    ) -> int: ...

    def run_daily_closing(
        self,
        *,
        now: float,
        monotonic: float,
        start_wall: float,
        start_monotonic: float,
        card: Optional[Any] = None,
        stop: Optional[Any] = None,
    ) -> Dict[str, Any]: ...

    def status(self, now: Optional[int] = None) -> Dict[str, Any]: ...

    def health(self) -> Dict[str, Any]: ...

    def close(self) -> None: ...

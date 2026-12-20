from __future__ import annotations

from types import TracebackType

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments.application.errors import IdempotencyKeyAlreadyExistsError
from payments.application.ports import (
    OutboxRepository,
    PaymentRepository,
    UnitOfWorkFactory,
)
from payments.infrastructure.persistence.repositories import (
    SqlAlchemyOutboxRepository,
    SqlAlchemyPaymentRepository,
    is_idempotency_violation,
)


class SqlAlchemyUnitOfWork:
    """Unit of work backed by one async SQLAlchemy session per scope."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory
        self._session: AsyncSession | None = None
        self.payments: PaymentRepository
        self.outbox: OutboxRepository

    async def __aenter__(self) -> SqlAlchemyUnitOfWork:
        self._session = self._session_factory()
        self.payments = SqlAlchemyPaymentRepository(self._session)
        self.outbox = SqlAlchemyOutboxRepository(self._session)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        session = self._session
        if session is None:
            return
        try:
            if exc_type is not None:
                await session.rollback()
        finally:
            await session.close()
            self._session = None

    async def commit(self) -> None:
        session = self._require_session()
        try:
            await session.commit()
        except IntegrityError as exc:
            await session.rollback()
            if is_idempotency_violation(exc):
                raise IdempotencyKeyAlreadyExistsError() from exc
            raise

    async def rollback(self) -> None:
        if self._session is not None:
            await self._session.rollback()

    def _require_session(self) -> AsyncSession:
        if self._session is None:
            raise RuntimeError("UnitOfWork is used outside of its async context")
        return self._session


def make_uow_factory(
    session_factory: async_sessionmaker[AsyncSession],
) -> UnitOfWorkFactory:
    """Builds a callable returning a fresh unit of work per use-case call."""

    def factory() -> SqlAlchemyUnitOfWork:
        return SqlAlchemyUnitOfWork(session_factory)

    return factory

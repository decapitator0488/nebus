class DomainError(Exception):
    """Base class for payments domain errors."""


class InvalidPaymentError(DomainError):
    """A payment cannot be created with the given attributes."""


class InvalidStatusTransitionError(DomainError):
    """A payment status transition is not allowed."""

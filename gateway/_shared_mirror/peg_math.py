"""Use the provider's decimal price consistently across peg observations."""
from decimal import Decimal

SNAPSHOT_THRESHOLD = Decimal("1")
NEW_WATCH_THRESHOLD = 0.5


def deviation(price):
    return (Decimal(str(price)) - 1) * 100


def breaches(price, threshold):
    return abs(deviation(price)) >= Decimal(str(threshold))

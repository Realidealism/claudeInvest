"""db.price_availability.latest_closes drops U before it reads any price.

tests/test_price_availability_guards.py pins that the ETF scans call it and
that it calls unavailable_codes first; this pins what it does with the answer.
No database: a stand-in cursor answers the U query and records which codes the
price query asks for.
"""
from decimal import Decimal

from db.price_availability import latest_closes


class _Cursor:
    def __init__(self, u, closes):
        self.u, self.closes = u, closes
        self.asked = None
        self._rows = []

    def execute(self, sql, params=None):
        (codes,) = params
        if "DISTINCT ON" in sql:            # the price query
            self.asked = list(codes)
            self._rows = [{"stock_id": c, "close_price": self.closes[c]}
                          for c in codes if c in self.closes]
        else:                               # the U query
            self._rows = [{"stock_id": c} for c in codes if c in self.u]

    def fetchall(self):
        return self._rows


def test_u_codes_are_neither_asked_for_nor_returned():
    cur = _Cursor(u={"7777"}, closes={"2330": Decimal("1000.5"), "7777": Decimal("12"),
                                      "1101": Decimal("30")})
    got = latest_closes(cur, {"2330", "7777", "1101", "9999"})
    assert sorted(cur.asked) == ["1101", "2330", "9999"]
    assert got == {"2330": 1000.5, "1101": 30.0}


def test_no_code_or_only_u_codes_read_no_price():
    cur = _Cursor(u={"7777"}, closes={"7777": Decimal("12")})
    assert latest_closes(cur, set()) == {} and cur.asked is None
    assert latest_closes(cur, {"7777"}) == {} and cur.asked is None

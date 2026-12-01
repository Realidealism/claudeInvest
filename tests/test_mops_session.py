"""The TLS settings used for mopsov.twse.com.tw (utils.http_client.mops_session).

Some mopsov connections only agree on AES256-GCM-SHA384, which Python's default
cipher list leaves out. No network and no database: nothing is requested.
"""
import ssl

import pytest
import requests
from urllib3.util.ssl_ import create_urllib3_context

import scrapers.insider_holdings as ih
import scrapers.investor_conferences as ic
import scrapers.mops_affiliations as ma
import scrapers.treasury_stock as ts
import utils.http_client as hc

URL = "https://mopsov.twse.com.tw/server-java/FileDownLoad"


def _context(session, url):
    return session.get_adapter(url).poolmanager.connection_pool_kw.get("ssl_context")


def _names(context):
    return {c["name"] for c in context.get_ciphers()}


def test_one_cipher_is_added_and_none_is_lost():
    default = create_urllib3_context()
    assert "AES256-GCM-SHA384" not in _names(default)
    assert _names(_context(hc.mops_session(), URL)) - _names(default) == {"AES256-GCM-SHA384"}
    assert _names(default) <= _names(_context(hc.mops_session(), URL))


def test_the_checks_are_not_weakened():
    default = create_urllib3_context()
    context = _context(hc.mops_session(), URL)
    assert context.verify_mode == ssl.CERT_REQUIRED
    assert context.check_hostname is True
    assert context.security_level == default.security_level
    assert context.options == default.options
    assert context.minimum_version == default.minimum_version


def test_the_usual_ca_bundle_is_loaded():
    # A custom context gets no CA from requests: without this every mopsov
    # request failed with CERTIFICATE_VERIFY_FAILED.
    expected = create_urllib3_context()
    expected.load_verify_locations(requests.certs.where())
    loaded = _context(hc.mops_session(), URL).get_ca_certs(binary_form=True)
    assert loaded and sorted(loaded) == sorted(expected.get_ca_certs(binary_form=True))


@pytest.mark.parametrize("url", [
    "https://www.twse.com.tw/x",
    "https://mops.twse.com.tw/x",
    "https://mopsov.twse.com.tw.example.com/x",
])
def test_other_hosts_keep_the_plain_adapter(url):
    adapter = hc.mops_session().get_adapter(url)
    assert type(adapter) is requests.adapters.HTTPAdapter


def test_the_shared_session_is_untouched():
    assert type(hc.get_session().get_adapter(URL)) is requests.adapters.HTTPAdapter


@pytest.mark.parametrize("mod, getter, cache", [
    (ih, "_get_mops_session", "_mops_session"),
    (ic, "_get_session", "_session"),
    (ma, "_get_session", "_session"),
    (ts, "_get_session", "_session"),
], ids=["insider_holdings", "investor_conferences", "mops_affiliations", "treasury_stock"])
def test_every_mops_scraper_uses_it(monkeypatch, mod, getter, cache):
    monkeypatch.setattr(mod, cache, None)
    monkeypatch.setattr(requests.Session, "get", lambda self, url, **kw: None)  # treasury warms up
    session = getattr(mod, getter)()
    assert isinstance(session.get_adapter(URL), hc._MopsAdapter)
    assert session.headers["User-Agent"] == hc.DEFAULT_HEADERS["User-Agent"]
    assert getattr(mod, getter)() is session

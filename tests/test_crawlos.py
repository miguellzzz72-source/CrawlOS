from crawlos import CRAWLOS

from . import conftest


def test_crawlos():
    crawlos = CRAWLOS(conftest.defaultConfig)
    assert crawlos.example() == "postgres"

from crawlos import CRAWLOS


def test_crawlos(crawlos):
    assert crawlos.example() == "postgres"

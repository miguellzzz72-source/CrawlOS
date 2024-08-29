from crawlos import CRAWLOS


@CRAWLOS.workflow()
def my_function(foo: str) -> str:
    return foo

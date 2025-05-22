import json
from typing import List, Optional, TypedDict, cast

from crawlos import CRAWLOS, Queue


class Person(TypedDict):
    first: str
    last: str
    age: int


queue = Queue("test_queue")
inorder_queue = Queue("inorder_queue", 1, priority_enabled=True)
inorder_results: List[str] = []


@CRAWLOS.workflow()
def enqueue_test(numVal: int, strVal: str, person: Person) -> str:
    return f"{numVal}-{strVal}-{json.dumps(person)}"


@CRAWLOS.workflow()
def send_test(topic: Optional[str] = None) -> str:
    return cast(str, CRAWLOS.recv(topic, 60))


@CRAWLOS.workflow()
def retrieve_test(value: str) -> str:
    CRAWLOS.sleep(5)
    inorder_results.append(value)
    return value


@CRAWLOS.workflow()
def event_test(key: str, value: str, update: Optional[int] = None) -> str:
    CRAWLOS.set_event(key, value)
    if update is not None:
        CRAWLOS.sleep(update)
        CRAWLOS.set_event(key, f"updated-{value}")
    return f"{key}-{value}"


@CRAWLOS.workflow()
def blocked_workflow() -> None:
    while True:
        CRAWLOS.sleep(0.1)


@CRAWLOS.transaction()
def test_txn(x: int) -> int:
    return x


@CRAWLOS.step()
def test_step(x: int) -> int:
    return x


@CRAWLOS.workflow()
def fork_test(x: int) -> int:
    return test_txn(x) + test_step(x)

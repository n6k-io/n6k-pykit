from n6k_app import action
from n6k_fusion import PythonDatabase, session

sales = PythonDatabase()


@sales.table("orders")
def orders() -> dict[str, list]:
    return {"id": [1, 2, 3, 4], "item": ["apple", "pear", "plum", "fig"]}


@action
def order_count() -> dict[str, object]:
    """Number of orders, and how often this connection has asked."""
    session()["asked"] = session().get("asked", 0) + 1
    return {"count": len(orders()["id"]), "asked": session()["asked"]}


@action
def items_after(min_id: int) -> list:
    """Items of the orders whose id is above min_id."""
    rows = orders()
    return [item for id, item in zip(rows["id"], rows["item"]) if id > min_id]

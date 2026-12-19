import pytest
from n6k_fusion import PythonDatabase

from n6k_app.frontend import Components, page


def test_components_is_injected_and_builds_the_tree() -> None:
    @page
    def home(c: Components) -> None:
        c.h1("hello")

    tree = home.render({})
    assert tree["children"][0]["component"] == "h1"


def test_a_page_may_take_nothing() -> None:
    @page
    def bare() -> None:
        return None

    assert bare.render({})["children"] == []


def _rows() -> dict[str, list[int]]:
    return {"id": [1]}


def test_a_ref_names_the_database_as_the_rendering_page_does() -> None:
    db = PythonDatabase()
    rows = db.table("rows", _rows)

    @page
    def home(c: Components) -> None:
        c.Table(query=rows.ref())
        c.Metric(query=f"SELECT count(*) FROM ({rows.ref()})")
        c.Select(query=rows.ref(), key="k")

    for name in ("sales", "other"):
        sql = f'SELECT * FROM "{name}"."main"."rows"'
        given = [child["props"]["query"] for child in home.render({}, {name: db})["children"]]
        assert given == [sql, f"SELECT count(*) FROM ({sql})", sql]


def test_a_ref_to_a_database_the_page_does_not_serve_is_an_error() -> None:
    rows = PythonDatabase().table("rows", _rows)

    @page
    def home(c: Components) -> None:
        c.Table(query=rows.ref())

    with pytest.raises(RuntimeError, match="does not serve its database .it serves: db"):
        home.render({}, {"db": PythonDatabase()})
    with pytest.raises(RuntimeError, match="only works inside a page or an action"):
        rows.ref()


def test_an_unknown_parameter_names_the_import_to_use() -> None:
    @page
    def home(c: Components, revenue: object) -> None:
        return None

    with pytest.raises(TypeError, match="from .data import revenue"):
        home.render({})


def test_a_table_or_view_passed_as_a_prop_becomes_its_name() -> None:
    db = PythonDatabase()
    rows = db.table("rows", _rows)
    monthly = db.table("reporting.monthly", _rows)
    recent = db.view("recent")(lambda: "SELECT * FROM rows")

    @page
    def home(c: Components) -> None:
        for data in (rows, monthly, recent):
            c.Metric(label="n", data=data, value="count(*)")

    children = home.render({}, {"sales": db})["children"]
    assert [child["props"]["data"] for child in children] == ["sales.rows", "sales.reporting.monthly", "sales.recent"]


def test_a_filters_dict_becomes_filter_objects_and_none_drops_a_column() -> None:
    @page
    def home(c: Components) -> None:
        c.Metric(label="n", data="t", filters={"category": "Hardware", "region": None, "year": [2014, 2015]})

    assert home.render({})["children"][0]["props"]["filters"] == [
        {"column": "category", "operator": "=", "value": "Hardware"},
        {"column": "year", "operator": "in", "value": [2014, 2015]},
    ]


def test_a_filters_list_passes_through_unchanged() -> None:
    given = [{"column": "category", "operator": "!=", "value": "x"}]

    @page
    def home(c: Components) -> None:
        c.Metric(label="n", data="t", filters=given)

    assert home.render({})["children"][0]["props"]["filters"] == given


def test_data_source_is_what_a_page_passes_as_data() -> None:
    from typing import Any, get_args

    from n6k_fusion import Table, View

    from n6k_app.frontend import DataSource

    assert get_args(DataSource) == (Table[Any], View)

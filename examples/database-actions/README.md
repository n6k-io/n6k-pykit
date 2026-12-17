# `n6k database` with actions

`shop.py` defines one database (`sales`, table `orders`) and two actions: `order_count` and `items_after`.
Run everything from the root of this repo. `call.py` needs the `n6k[kernel]` extra, which `uv sync` installs here.

## HTTP

```sh
uv run n6k database examples/database-actions/shop.py --port 7833
```

```sh
uv run python examples/database-actions/call.py ws://127.0.0.1:7833/ws order_count
uv run python examples/database-actions/call.py ws://127.0.0.1:7833/ws items_after '{"min_id": 2}'
uv run python examples/database-actions/call.py ws://127.0.0.1:7833/ws tools/list
```

```sh
duckdb -unsigned -c "
INSTALL n6k_client FROM 'https://n6k-duckdb.t3.tigrisfiles.io';
LOAD n6k_client;
ATTACH 'n6k://127.0.0.1:7833' AS x (TYPE n6k, catalog 'sales');
SELECT * FROM x.main.orders;"
```

## Unix socket, through `n6k ws`

```sh
uv run n6k database --listen /tmp/shop.sock examples/database-actions/shop.py
uv run n6k ws /tmp/shop.sock --port 7834
```

Then the same `call.py` / `duckdb` commands against port `7834`.

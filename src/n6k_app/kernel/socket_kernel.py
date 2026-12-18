"""``n6k kernel``: listen on a path and serve the kernel to every client that connects.

Each connection carries the kernel's catalog (n6k binary frames) and the exec API
(JSON-RPC text frames)."""

import asyncio
import os
import sys

from n6k_fusion import Server, TextSession

from n6k_app.jsonrpc import JsonRpcApp
from n6k_app.kernel.capture import Capture
from n6k_app.kernel.catalog import CATALOG
from n6k_app.kernel.kernel import Kernel
from n6k_app.stream import serve_unix
from n6k_app.text_app import text_handler


def _start_kernel(catalog: str) -> Kernel:
    kernel = Kernel(catalog)
    seed = os.environ.get("N6K_SEED")
    if seed:
        kernel.apply_seed(seed)
    real_stdout = sys.stdout
    sys.stdout = Capture("stdout", real_stdout)
    sys.stderr = Capture("stderr", real_stdout)
    return kernel


async def listen(kernel: Kernel, path: str) -> None:
    server = Server()
    server.add(kernel.name, kernel.catalog.db)
    await server.wait_until_open()
    answer = text_handler(JsonRpcApp(kernel.rpc))

    async def handler(session: TextSession) -> None:
        await kernel.connect(session)
        try:
            await answer(session)
        finally:
            kernel.disconnect(session)

    await serve_unix(path, lambda ws: server.handle(ws, text={"jsonrpc": handler}))


def run_kernel_listen(path: str, catalog: str = CATALOG) -> None:
    try:
        asyncio.run(listen(_start_kernel(catalog), path))
    except KeyboardInterrupt:
        pass

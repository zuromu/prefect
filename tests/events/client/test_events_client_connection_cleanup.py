"""Cleanup of the event websocket when the client context cannot be entered.

These tests run their own websocket peer, so they need no server fixtures.
"""

import asyncio
from unittest.mock import AsyncMock, patch

import pytest
from websockets.asyncio.server import serve

from prefect.events.clients import PrefectEventsClient


async def test_a_failed_auth_handshake_closes_the_websocket():
    """If the websocket upgrade succeeds but the auth handshake is rejected,
    entering the context manager fails and the connection must be closed."""
    disconnected = asyncio.Event()

    async def peer(socket):
        await socket.recv()
        await socket.send('{"type":"auth_failure","reason":"denied"}')
        await socket.wait_closed()
        disconnected.set()

    async with serve(peer, "127.0.0.1", 0, subprotocols=["prefect"]) as server:
        port = server.sockets[0].getsockname()[1]
        with (
            patch("prefect.events.clients.check_server_version", new=AsyncMock()),
            pytest.raises(Exception, match="Unable to authenticate"),
        ):
            async with PrefectEventsClient(f"http://127.0.0.1:{port}/api"):
                pytest.fail("context unexpectedly entered")

        await asyncio.wait_for(disconnected.wait(), timeout=5)


async def test_a_cancelled_connection_attempt_closes_the_websocket():
    """A caller cancelled while waiting for the auth reply must not leave the
    upgraded websocket open."""
    disconnected = asyncio.Event()
    received = asyncio.Event()

    async def peer(socket):
        await socket.recv()
        received.set()
        await socket.wait_closed()
        disconnected.set()

    async with serve(peer, "127.0.0.1", 0, subprotocols=["prefect"]) as server:
        port = server.sockets[0].getsockname()[1]

        async def enter():
            with patch("prefect.events.clients.check_server_version", new=AsyncMock()):
                async with PrefectEventsClient(f"http://127.0.0.1:{port}/api"):
                    pass

        task = asyncio.create_task(enter())
        await asyncio.wait_for(received.wait(), timeout=5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        await asyncio.wait_for(disconnected.wait(), timeout=5)

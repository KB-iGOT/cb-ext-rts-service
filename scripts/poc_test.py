#!/usr/bin/env python3
"""Functional and small-load test client for websocket-room-poc."""
import argparse
import asyncio
import json
import statistics
import time
from contextlib import AsyncExitStack

import websockets

ROOM = "SESSION-101"


def url(port, client_id, role):
    return f"ws://127.0.0.1:{port}/ws?room={ROOM}&clientId={client_id}&role={role}"


async def connect(stack, port, client_id, role):
    ws = await stack.enter_async_context(
        websockets.connect(url(port, client_id, role), open_timeout=10)
    )
    print(f"CONNECTED client={client_id} port={port}")
    return ws


async def recv_event(ws):
    """Next frame, skipping the server's {"type":"CONNECTED","pod":...} hello."""
    while True:
        message = await ws.recv()
        if json.loads(message).get("type") != "CONNECTED":
            return message


async def receive_one(ws, timeout=2):
    try:
        return await asyncio.wait_for(recv_event(ws), timeout)
    except asyncio.TimeoutError:
        return None


async def functional_test(cross):
    async with AsyncExitStack() as stack:
        trainer = await connect(stack, 8081, "trainer", "trainer")
        learners = []
        for i in range(1, 5):
            port = 8082 if cross and i > 2 else 8081
            learners.append((i, await connect(
                stack, port, f"learner-{i}", "learner"
            )))

        await asyncio.sleep(0.3)
        receivers = [asyncio.create_task(receive_one(ws)) for _, ws in learners]
        await trainer.send(json.dumps({
            "type": "QUESTION",
            "eventId": "QUESTION-1",
            "payload": "What is WebSocket?"
        }))
        results = await asyncio.gather(*receivers)

        received = 0
        print("\nRESULTS")
        for (i, _), message in zip(learners, results):
            ok = message is not None
            received += int(ok)
            print(f"learner-{i}: {'RECEIVED ' + message if ok else 'TIMEOUT'}")
        print(f"\nDelivered: {received}/4")
        print("Mode:", "CROSS-INSTANCE" if cross else "SINGLE-INSTANCE")


async def load_test(n, message_count):
    latencies_ms = []
    total_received = 0

    async with AsyncExitStack() as stack:
        trainer = await connect(stack, 8081, "trainer", "trainer")
        learners = []
        for i in range(n):
            learners.append(await connect(stack, 8081, f"load-{i}", "learner"))

        await asyncio.sleep(0.5)
        print(f"\nConnected {n} learners. Starting load test.")

        for seq in range(message_count):
            event_id = f"LOAD-{seq}"
            receivers = [asyncio.create_task(recv_event(ws)) for ws in learners]
            start = time.perf_counter()
            await trainer.send(json.dumps({
                "type": "QUESTION", "eventId": event_id, "payload": "load-test"
            }))
            try:
                messages = await asyncio.wait_for(asyncio.gather(*receivers), timeout=15)
            except asyncio.TimeoutError:
                for task in receivers:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*receivers, return_exceptions=True)
                print(f"TIMEOUT on {event_id}")
                continue

            elapsed_ms = (time.perf_counter() - start) * 1000
            latencies_ms.append(elapsed_ms)
            total_received += sum(
                json.loads(message).get("eventId") == event_id for message in messages
            )
            print(f"{event_id}: all {n} learners received message in {elapsed_ms:.2f} ms")

    expected = n * message_count
    print("\nLOAD TEST SUMMARY")
    print(f"Learners: {n}")
    print(f"Messages published: {message_count}")
    print(f"Expected deliveries: {expected}")
    print(f"Actual deliveries: {total_received}")
    if latencies_ms:
        ordered = sorted(latencies_ms)
        p95 = ordered[min(len(ordered) - 1, int(0.95 * len(ordered)))]
        print(f"Broadcast latency average: {statistics.mean(latencies_ms):.2f} ms")
        print(f"Broadcast latency p95: {p95:.2f} ms")


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["single", "cross", "load"], default="single")
    parser.add_argument("--n", type=int, default=50)
    parser.add_argument("--messages", type=int, default=10)
    args = parser.parse_args()
    if args.mode == "single":
        await functional_test(cross=False)
    elif args.mode == "cross":
        await functional_test(cross=True)
    else:
        await load_test(args.n, args.messages)


if __name__ == "__main__":
    asyncio.run(main())

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence

from dst_say_pal.control_client import DEFAULT_BASE_URL, DEFAULT_TIMEOUT, ControlClient, ControlClientError


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    client = ControlClient(base_url=args.base_url, timeout=args.timeout)

    try:
        response = _run_command(client, args)
    except ControlClientError as exc:
        print(json.dumps(exc.to_dict(), ensure_ascii=False, indent=2))
        return 1

    print(json.dumps(response, ensure_ascii=False, indent=2))
    return 0


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="dst-say-pal-client", description="DST Say Pal HTTP control client")
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL)
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT)
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("status")
    sub.add_parser("start")
    sub.add_parser("clear-queue")

    job = sub.add_parser("job")
    job.add_argument("job_id")

    announce = sub.add_parser("announce")
    announce.add_argument("message")
    announce.add_argument("--interval", type=float)
    announce.add_argument("--category")
    announce.add_argument("--server-timeout", type=float, default=10.0)

    save = sub.add_parser("save")
    save.add_argument("--server-timeout", type=float, default=30.0)

    rollback = sub.add_parser("rollback")
    rollback.add_argument("--days", type=int, default=1)
    rollback.add_argument("--server-timeout", type=float, default=180.0)

    reset = sub.add_parser("reset")
    reset.add_argument("--server-timeout", type=float, default=180.0)

    regenerate = sub.add_parser("regenerate-world")
    regenerate.add_argument("--server-timeout", type=float, default=360.0)

    stop = sub.add_parser("stop")
    stop.add_argument("--grace-timeout", type=float, default=300.0)
    stop.add_argument("--kill-timeout", type=float, default=30.0)
    stop.add_argument("--save", action=argparse.BooleanOptionalAction, default=True)

    skip = sub.add_parser("skip")
    skip.add_argument("--days", type=float, default=1.0)
    skip.add_argument("--server-timeout", type=float, default=60.0)

    gather = sub.add_parser("gather-players")
    gather.add_argument("--server-timeout", type=float, default=15.0)

    count_prefabs = sub.add_parser("count-prefabs")
    count_prefabs.add_argument("prefab")
    count_prefabs.add_argument("--server-timeout", type=float, default=15.0)

    count_tagged = sub.add_parser("count-tagged")
    count_tagged.add_argument("tag")
    count_tagged.add_argument("--server-timeout", type=float, default=15.0)

    return parser.parse_args(argv)


def _run_command(client: ControlClient, args: argparse.Namespace) -> dict[str, object]:
    if args.command == "status":
        return client.status()
    if args.command == "start":
        return client.start()
    if args.command == "clear-queue":
        return client.clear_queue()
    if args.command == "job":
        return client.get_job(args.job_id)
    if args.command == "announce":
        return client.announce(
            args.message,
            interval=args.interval,
            category=args.category,
            timeout=args.server_timeout,
        )
    if args.command == "save":
        return client.save(timeout=args.server_timeout)
    if args.command == "rollback":
        return client.rollback(days=args.days, timeout=args.server_timeout)
    if args.command == "reset":
        return client.reset(timeout=args.server_timeout)
    if args.command == "regenerate-world":
        return client.regenerate_world(timeout=args.server_timeout)
    if args.command == "stop":
        return client.stop(grace_timeout=args.grace_timeout, kill_timeout=args.kill_timeout, save=args.save)
    if args.command == "skip":
        return client.skip(days=args.days, timeout=args.server_timeout)
    if args.command == "gather-players":
        return client.gather_players(timeout=args.server_timeout)
    if args.command == "count-prefabs":
        return client.count_prefabs(args.prefab, timeout=args.server_timeout)
    if args.command == "count-tagged":
        return client.count_tagged(args.tag, timeout=args.server_timeout)

    raise AssertionError(f"unhandled command: {args.command}")


if __name__ == "__main__":
    raise SystemExit(main())

"""Factory for standalone Redis or Redis Cluster async clients."""

from __future__ import annotations

from typing import TYPE_CHECKING
from urllib.parse import urlparse

from redis.asyncio import Redis
from redis.asyncio.cluster import ClusterNode, RedisCluster

if TYPE_CHECKING:
    from internal.config.settings import Settings


def _parse_cluster_nodes(addrs: str) -> list[ClusterNode]:
    """Parse comma-separated ``host:port`` endpoints into ``ClusterNode`` instances."""
    nodes: list[ClusterNode] = []
    for raw in addrs.split(","):
        entry = raw.strip()
        if not entry:
            continue
        if ":" in entry:
            host, port_str = entry.rsplit(":", 1)
            nodes.append(ClusterNode(host=host.strip(), port=int(port_str)))
        else:
            nodes.append(ClusterNode(host=entry, port=6379))
    if not nodes:
        raise ValueError("REDIS_CLUSTER_ADDRS did not contain any valid host:port entries")
    return nodes


def create_redis_client(cfg: Settings) -> Redis | RedisCluster:
    """Build an async Redis client, using RedisCluster when REDIS_CLUSTER_ADDRS is set."""
    if cfg.REDIS_CLUSTER_ADDRS:
        nodes = _parse_cluster_nodes(cfg.REDIS_CLUSTER_ADDRS)
        password = cfg.REDIS_PASSWORD
        if not password and cfg.REDIS_URL:
            password = urlparse(cfg.REDIS_URL).password
        return RedisCluster(
            startup_nodes=nodes,
            password=password,
            decode_responses=False,
        )
    return Redis.from_url(cfg.REDIS_URL, decode_responses=False)

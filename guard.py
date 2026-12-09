import asyncio
import ipaddress
import socket
import time
from urllib.parse import urlsplit, urlunsplit

import httpcore

from config import DNS_TIMEOUT

_NAT64_NETWORKS = (
    ipaddress.ip_network("64:ff9b::/96"),
    ipaddress.ip_network("64:ff9b:1::/48"),
)
_BLOCKED_NETWORKS = (
    ipaddress.ip_network("0.0.0.0/8"),
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("100.64.0.0/10"),
    ipaddress.ip_network("127.0.0.0/8"),
    ipaddress.ip_network("169.254.0.0/16"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.0.0.0/24"),
    ipaddress.ip_network("192.0.2.0/24"),
    ipaddress.ip_network("192.88.99.0/24"),
    ipaddress.ip_network("192.168.0.0/16"),
    ipaddress.ip_network("198.18.0.0/15"),
    ipaddress.ip_network("198.51.100.0/24"),
    ipaddress.ip_network("203.0.113.0/24"),
    ipaddress.ip_network("224.0.0.0/4"),
    ipaddress.ip_network("240.0.0.0/4"),
    ipaddress.ip_network("::/128"),
    ipaddress.ip_network("::1/128"),
    ipaddress.ip_network("100::/64"),
    ipaddress.ip_network("2001::/32"),
    ipaddress.ip_network("2001:db8::/32"),
    ipaddress.ip_network("2002::/16"),
    ipaddress.ip_network("fc00::/7"),
    ipaddress.ip_network("fe80::/10"),
    ipaddress.ip_network("ff00::/8"),
)
_DEFAULT_PORTS = {"http": 80, "https": 443}
_DNS_CACHE_TTL = 60.0
_DNS_CACHE_MAX = 256
_dns_cache: dict[tuple[str, int], tuple[float, tuple[str, ...]]] = {}
_dns_inflight: dict[tuple[str, int], asyncio.Task[tuple[str, ...]]] = {}
_dns_lock = asyncio.Lock()


class URLPolicyError(ValueError):
    pass


def normalize_url(value: str) -> str:
    if not isinstance(value, str):
        raise URLPolicyError("URL must be a string.")
    if any(ord(char) < 32 or ord(char) == 127 for char in value):
        raise URLPolicyError("URL contains control characters.")

    candidate = value.strip()
    try:
        parsed = urlsplit(candidate)
    except ValueError as exc:
        raise URLPolicyError("URL is malformed.") from exc

    scheme = parsed.scheme.lower()
    if scheme not in _DEFAULT_PORTS:
        raise URLPolicyError("Only http and https URLs are supported.")
    if parsed.username is not None or parsed.password is not None:
        raise URLPolicyError("URLs with embedded credentials are not supported.")
    if not parsed.hostname:
        raise URLPolicyError("URL must include a hostname.")

    try:
        port = parsed.port
    except ValueError as exc:
        raise URLPolicyError("URL has an invalid port.") from exc
    expected_port = _DEFAULT_PORTS[scheme]
    if port is not None and port != expected_port:
        raise URLPolicyError(f"Only the standard {scheme.upper()} port is allowed.")

    host = parsed.hostname.rstrip(".")
    if not host or "%" in host:
        raise URLPolicyError("URL hostname is invalid.")
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        try:
            host = host.encode("idna").decode("ascii").lower()
        except UnicodeError as exc:
            raise URLPolicyError("URL hostname is invalid.") from exc
        _validate_hostname(host)
    else:
        if not _is_public_address(address):
            raise URLPolicyError("URL must resolve to a public internet address.")

    netloc = f"[{host}]" if ":" in host else host
    if port is not None:
        netloc = f"{netloc}:{port}"
    return urlunsplit((scheme, netloc, parsed.path or "/", parsed.query, ""))


def valid_url(url: str) -> bool:
    try:
        normalize_url(url)
    except URLPolicyError:
        return False
    return True


def _validate_hostname(host: str) -> None:
    if len(host) > 253 or not host:
        raise URLPolicyError("URL hostname is invalid.")
    for label in host.split("."):
        if (
            not label
            or len(label) > 63
            or label.startswith("-")
            or label.endswith("-")
            or not all(char.isascii() and (char.isalnum() or char == "-") for char in label)
        ):
            raise URLPolicyError("URL hostname is invalid.")


def _is_public_address(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if isinstance(address, ipaddress.IPv6Address):
        if address.ipv4_mapped is not None:
            return _is_public_address(address.ipv4_mapped)
        if any(address in network for network in _NAT64_NETWORKS):
            return False
    return bool(
        address.is_global
        and not address.is_multicast
        and not address.is_unspecified
        and not any(address in network for network in _BLOCKED_NETWORKS)
    )


async def resolve_public_addresses(host: str, port: int, timeout: float | None) -> tuple[str, ...]:
    try:
        literal = ipaddress.ip_address(host)
    except ValueError:
        literal = None
    if literal is not None:
        if not _is_public_address(literal):
            raise URLPolicyError("URL must resolve to a public internet address.")
        return (str(literal),)

    key = (host, port)
    now = time.monotonic()
    async with _dns_lock:
        cached = _dns_cache.get(key)
        if cached is not None:
            expires_at, addresses = cached
            if expires_at > now:
                _dns_cache[key] = (expires_at, addresses)
                return addresses
            _dns_cache.pop(key, None)
        task = _dns_inflight.get(key)
        if task is None:
            task = asyncio.create_task(_resolve_and_validate(host, port, timeout))
            _dns_inflight[key] = task

            def _done(done: asyncio.Task[tuple[str, ...]], cache_key: tuple[str, int] = key) -> None:
                asyncio.create_task(_cleanup_dns(cache_key, done))

            task.add_done_callback(_done)

    try:
        return await asyncio.shield(task)
    except URLPolicyError:
        raise
    except httpcore.ConnectTimeout:
        raise
    except httpcore.ConnectError:
        raise


async def _cleanup_dns(key: tuple[str, int], task: asyncio.Task[tuple[str, ...]]) -> None:
    async with _dns_lock:
        if _dns_inflight.get(key) is not task:
            return
        _dns_inflight.pop(key, None)
        if task.cancelled() or task.exception() is not None:
            return
        addresses = task.result()
        _dns_cache[key] = (time.monotonic() + _DNS_CACHE_TTL, addresses)
        while len(_dns_cache) > _DNS_CACHE_MAX:
            oldest = next(iter(_dns_cache))
            _dns_cache.pop(oldest, None)
            if oldest == key:
                # just inserted key was evicted only in pathological case; stop
                break


async def _resolve_and_validate(host: str, port: int, timeout: float | None) -> tuple[str, ...]:
    resolve_timeout = DNS_TIMEOUT if timeout is None else min(DNS_TIMEOUT, timeout)
    loop = asyncio.get_running_loop()
    try:
        infos = await asyncio.wait_for(
            loop.getaddrinfo(host, port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP),
            timeout=resolve_timeout,
        )
    except asyncio.TimeoutError as exc:
        raise httpcore.ConnectTimeout("DNS resolution timed out.") from exc
    except OSError as exc:
        raise httpcore.ConnectError("DNS resolution failed.") from exc

    addresses = tuple(dict.fromkeys(info[4][0] for info in infos))
    if not addresses:
        raise httpcore.ConnectError("DNS resolution returned no addresses.")
    for value in addresses:
        try:
            address = ipaddress.ip_address(value)
        except ValueError as exc:
            raise URLPolicyError("DNS resolution returned an invalid address.") from exc
        if not _is_public_address(address):
            raise URLPolicyError("URL must resolve only to public internet addresses.")
    return addresses


class PublicNetworkBackend(httpcore.AsyncNetworkBackend):
    """Pins each outbound TCP connection to a DNS-validated public address."""

    def __init__(self) -> None:
        self._backend = httpcore.AnyIOBackend()

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: object = None,
    ) -> httpcore.AsyncNetworkStream:
        addresses = await resolve_public_addresses(host, port, timeout)
        deadline = None if timeout is None else time.monotonic() + timeout
        last_error: Exception | None = None
        for address in addresses:
            remaining = None if deadline is None else deadline - time.monotonic()
            if remaining is not None and remaining <= 0:
                break
            try:
                return await self._backend.connect_tcp(
                    address,
                    port,
                    timeout=remaining,
                    local_address=local_address,
                    socket_options=socket_options,
                )
            except (httpcore.ConnectError, httpcore.ConnectTimeout) as exc:
                last_error = exc
        if last_error is not None:
            raise last_error
        raise httpcore.ConnectTimeout("Connection timed out.")

    async def connect_unix_socket(
        self, path: str, timeout: float | None = None, socket_options: object = None
    ) -> httpcore.AsyncNetworkStream:
        raise httpcore.ConnectError("Unix sockets are disabled.")

    async def sleep(self, seconds: float) -> None:
        await self._backend.sleep(seconds)

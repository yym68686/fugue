"""Initialize the capacity observer namespace owned by the systemd unit."""
import ipaddress
import json
from pathlib import Path
import re
import subprocess
import sys


NAMESPACE = 'fugue-capacity'
HOST_LINK = 'fugue-cap0'
PEER_LINK = 'public0'


def ip(*args):
    subprocess.run(['/usr/sbin/ip', *args], check=True, timeout=5)


def select_network(routes):
    occupied = []
    for route in routes:
        destination = route.get('dst', 'default')
        if destination != 'default':
            occupied.append(ipaddress.IPv4Network(destination, strict=False))
    for subnet in ipaddress.IPv4Network('172.16.0.0/12').subnets(new_prefix=24):
        candidate = next(subnet.subnets(new_prefix=30))
        if not any(candidate.overlaps(other) for other in occupied):
            return candidate
    raise RuntimeError('no free observer link subnet')


def configure_link():
    routes = subprocess.check_output(
        ['/usr/sbin/ip', '-j', '-4', 'route', 'show', 'table', 'all'], timeout=5)
    routes = json.loads(routes)
    subnet = select_network(routes)
    gateway, peer = subnet.hosts()
    # Create both ends together. Deleting the namespace removes this pair.
    ip('link', 'add', HOST_LINK, 'type', 'veth', 'peer', 'name', PEER_LINK, 'netns', NAMESPACE)
    ip('addr', 'add', f'{gateway}/{subnet.prefixlen}', 'dev', HOST_LINK)
    ip('link', 'set', HOST_LINK, 'up')
    ip('-n', NAMESPACE, 'addr', 'add', f'{peer}/{subnet.prefixlen}', 'dev', PEER_LINK)
    ip('-n', NAMESPACE, 'link', 'set', PEER_LINK, 'up')
    ip('-n', NAMESPACE, 'route', 'add', 'default', 'via', str(gateway), 'dev', PEER_LINK)
    return routes, peer


def egress_rules(routes, peer):
    uplinks = {route.get('dev') for route in routes if route.get('dst') == 'default'
               and route.get('table', 'main') in ('main', 254)}
    if len(uplinks) != 1:
        raise RuntimeError('expected one observer uplink')
    uplink = uplinks.pop()
    if not uplink or not re.fullmatch(r'[a-zA-Z0-9_.-]{1,15}', uplink) or uplink in ('lo', HOST_LINK):
        raise RuntimeError('invalid observer uplink')
    # One atomic transaction. A conflicting table must fail exclusive creation.
    return f'''create table ip fugue_capacity
table ip fugue_capacity {{
    chain forward {{
        type filter hook forward priority filter; policy accept;
        iifname "{HOST_LINK}" ct status dnat drop
        iifname "{HOST_LINK}" oifname "{uplink}" ip saddr {peer} tcp dport {{ 53, 443 }} accept
        iifname "{HOST_LINK}" oifname "{uplink}" ip saddr {peer} udp dport 53 accept
        iifname "{HOST_LINK}" drop
    }}
    chain postrouting {{
        type nat hook postrouting priority srcnat; policy accept;
        iifname "{HOST_LINK}" oifname "{uplink}" ip saddr {peer} masquerade
    }}
}}
'''


def install_egress(routes, peer):
    if Path('/proc/sys/net/ipv4/ip_forward').read_text().strip() != '1':
        raise RuntimeError('host IPv4 forwarding unavailable')
    subprocess.run(['/usr/sbin/nft', '-f', '-'], input=egress_rules(routes, peer),
                   text=True, check=True, timeout=5)


def remove_namespace():
    # Linux can defer veth retirement after the last namespace reference drops.
    # Remove the owned peer first so an immediate restart can reuse the name.
    try:
        ip('-n', NAMESPACE, 'link', 'delete', PEER_LINK)
    finally:
        ip('netns', 'delete', NAMESPACE)


def teardown():
    try:
        subprocess.run(['/usr/sbin/nft', 'delete', 'table', 'ip', 'fugue_capacity'], check=True, timeout=5)
    finally:
        remove_namespace()


def setup():
    # A failed exclusive create confers no ownership of an existing namespace.
    ip('netns', 'add', NAMESPACE)
    try:
        ip('-n', NAMESPACE, 'link', 'set', 'lo', 'up')
        routes, peer = configure_link()
    except BaseException:
        ip('netns', 'delete', NAMESPACE)
        raise
    try:
        install_egress(routes, peer)
    except BaseException:
        remove_namespace()
        raise


if __name__ == '__main__':
    if sys.argv[1:] == ['stop']:
        teardown()
    elif not sys.argv[1:]:
        setup()
    else:
        raise SystemExit('expected no arguments or stop')

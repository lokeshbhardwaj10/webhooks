import { lookup } from 'node:dns';
import { isIP } from 'node:net';
import { config } from '../config.js';

function ipv4Number(address: string): number | undefined {
  const parts = address.split('.').map(Number);
  if (
    parts.length !== 4 ||
    parts.some((part) => !Number.isInteger(part) || part < 0 || part > 255)
  ) return undefined;
  return (((parts[0]! << 24) >>> 0)
    | ((parts[1]! << 16) >>> 0)
    | ((parts[2]! << 8) >>> 0)
    | parts[3]!)
    >>> 0;
}

function isBlockedIpv4(address: string): boolean {
  const value = ipv4Number(address);
  if (value === undefined) return true;
  const octets = address.split('.').map(Number);
  return (
    octets[0] === 0 ||
    octets[0] === 10 ||
    octets[0] === 127 ||
    (octets[0] === 169 && octets[1] === 254) ||
    (octets[0] === 172 && octets[1]! >= 16 && octets[1]! <= 31) ||
    (octets[0] === 192 && octets[1] === 168) ||
    octets[0] === 100 && octets[1]! >= 64 && octets[1]! <= 127 ||
    value >= ipv4Number('224.0.0.0')!
  );
}

function isBlockedIpv6(address: string): boolean {
  const normalized = address.toLowerCase().split('%')[0] ?? '';
  if (normalized === '::' || normalized === '::1') return true;
  if (normalized.startsWith('::ffff:')) {
    const mapped = normalized.slice('::ffff:'.length);
    if (isIP(mapped) === 4) return isBlockedIpv4(mapped);
    const parts = mapped.split(':');
    if (parts.length === 2) {
      const high = Number.parseInt(parts[0]!, 16);
      const low = Number.parseInt(parts[1]!, 16);
      if (Number.isFinite(high) && Number.isFinite(low)) {
        const dotted = `${high >> 8}.${high & 0xff}.${low >> 8}.${low & 0xff}`;
        return isBlockedIpv4(dotted);
      }
    }
  }
  const first = normalized.split(':')[0] ?? '';
  const firstHextet = Number.parseInt(first || '0', 16);
  return (
    (firstHextet & 0xfe00) === 0xfc00 ||
    (firstHextet & 0xffc0) === 0xfe80 ||
    firstHextet === 0x5f
  );
}

export function isBlockedAddress(address: string): boolean {
  if (isIP(address) === 4) return isBlockedIpv4(address);
  if (isIP(address) === 6) return isBlockedIpv6(address);
  return true;
}

export function localEndpointsAllowed(): boolean {
  return (
    config.ALLOW_LOCAL_ENDPOINTS &&
    (config.NODE_ENV === 'development' || config.NODE_ENV === 'test')
  );
}

export function isDeliveryAddressAllowed(address: string): boolean {
  return localEndpointsAllowed() || !isBlockedAddress(address);
}

export async function resolveDeliveryAddresses(
  hostname: string,
): Promise<string[]> {
  return new Promise((resolve, reject) => {
    lookup(hostname, { all: true, verbatim: true }, (error, addresses) => {
      if (error) {
        reject(error);
        return;
      }
      resolve(addresses.map((address) => address.address));
    });
  });
}

export function validateDeliveryHostname(hostname: string): Promise<void> {
  const normalizedHostname =
    hostname.startsWith('[') && hostname.endsWith(']')
      ? hostname.slice(1, -1)
      : hostname;
  return resolveDeliveryAddresses(normalizedHostname).then((addresses) => {
    if (addresses.length === 0) throw new Error('Endpoint hostname resolved to no addresses');
    const blocked = addresses.filter((address) =>
      isBlockedAddress(address) && !localEndpointsAllowed(),
    );
    if (blocked.length > 0) {
      throw new Error(`Endpoint resolves to blocked address ${blocked[0]}`);
    }
  });
}

import {
  isBlockedAddress,
  isDeliveryAddressAllowed,
} from '../src/lib/ssrf.js';

describe('SSRF address classification', () => {
  it.each([
    '127.0.0.1',
    '10.0.0.8',
    '172.16.0.1',
    '192.168.1.20',
    '169.254.169.254',
    '100.64.0.1',
    '0.0.0.0',
  ])('blocks IPv4 address %s', (address) => {
    expect(isBlockedAddress(address)).toBe(true);
  });

  it.each([
    '::1',
    '::',
    'fc00::1',
    'fd00::1',
    'fe80::1',
    '::ffff:127.0.0.1',
  ])('blocks IPv6 address %s', (address) => {
    expect(isBlockedAddress(address)).toBe(true);
  });

  it('allows public addresses and rejects local addresses by default', () => {
    expect(isBlockedAddress('93.184.216.34')).toBe(false);
    expect(isDeliveryAddressAllowed('93.184.216.34')).toBe(true);
    expect(isDeliveryAddressAllowed('127.0.0.1')).toBe(false);
  });
});

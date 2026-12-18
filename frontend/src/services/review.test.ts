import { consumeAuthFragment, getToken, setToken } from './review';

const KEY = 'd3.reviewToken';

describe('the sign-in token', () => {
  afterEach(() => {
    jest.restoreAllMocks();
    setToken(null);
    window.localStorage.clear();
  });

  it('is kept in the browser storage', () => {
    setToken('abc');
    expect(window.localStorage.getItem(KEY)).toBe('abc');
    expect(getToken()).toBe('abc');
    setToken(null);
    expect(window.localStorage.getItem(KEY)).toBeNull();
    expect(getToken()).toBeNull();
  });

  it('is kept for the page when storage is blocked', () => {
    const denied = () => {
      throw new DOMException('The operation is insecure.', 'SecurityError');
    };
    jest.spyOn(Storage.prototype, 'setItem').mockImplementation(denied);
    jest.spyOn(Storage.prototype, 'getItem').mockImplementation(denied);
    jest.spyOn(Storage.prototype, 'removeItem').mockImplementation(denied);

    expect(getToken()).toBeNull();
    setToken('abc');
    // Before: null here, so a successful sign-in went straight back to the sign-in card.
    expect(getToken()).toBe('abc');
    setToken(null);
    expect(getToken()).toBeNull();
  });

  it('prefers the new token over an old stored one when storage is full', () => {
    window.localStorage.setItem(KEY, 'old');
    jest.spyOn(Storage.prototype, 'setItem').mockImplementation(() => {
      throw new DOMException('Quota exceeded', 'QuotaExceededError');
    });
    setToken('new');
    expect(getToken()).toBe('new');
  });

  it('goes back to storage once it works again', () => {
    const spy = jest.spyOn(Storage.prototype, 'setItem').mockImplementation(() => {
      throw new DOMException('Quota exceeded', 'QuotaExceededError');
    });
    setToken('in-memory');
    spy.mockRestore();
    setToken('stored');
    expect(window.localStorage.getItem(KEY)).toBe('stored');
    window.localStorage.removeItem(KEY);
    expect(getToken()).toBeNull();
  });

  it('survives the redirect back from GitHub with storage blocked', () => {
    jest.spyOn(Storage.prototype, 'setItem').mockImplementation(() => {
      throw new DOMException('The operation is insecure.', 'SecurityError');
    });
    window.history.replaceState(null, '', '/paper-mapping?tab=review#auth_token=tok123');
    expect(consumeAuthFragment()).toEqual({ token: 'tok123', error: null, login: null });
    expect(window.location.hash).toBe('');
    expect(getToken()).toBe('tok123');
  });
});

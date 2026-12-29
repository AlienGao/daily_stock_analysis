import { cleanup, renderHook } from '@testing-library/react';
import { afterEach, describe, expect, it } from 'vitest';
import { isAbortedRequest, useRequestGuard } from '../useRequestGuard';

afterEach(cleanup);

describe('useRequestGuard', () => {
  it('start next request cancels and invalidates the previous one', () => {
    const { result } = renderHook(() => useRequestGuard());
    const first = result.current.begin();
    const second = result.current.begin();

    expect(first.signal.aborted).toBe(true);
    expect(result.current.isCurrent(first.seq)).toBe(false);
    expect(second.signal.aborted).toBe(false);
    expect(result.current.isCurrent(second.seq)).toBe(true);
  });

  it('cancels the active request when the owner becomes inactive', () => {
    const { result, rerender } = renderHook(
      ({ active }) => useRequestGuard(active),
      { initialProps: { active: true } },
    );
    const request = result.current.begin();
    expect(request.signal.aborted).toBe(false);

    rerender({ active: false });
    expect(request.signal.aborted).toBe(true);
    expect(isAbortedRequest({ code: 'ERR_CANCELED' })).toBe(true);
    expect(isAbortedRequest({ name: 'CanceledError' })).toBe(true);
    expect(isAbortedRequest(new Error('network'))).toBe(false);
  });

  it('cancels the active request on unmount', () => {
    const { result, unmount } = renderHook(() => useRequestGuard());
    const request = result.current.begin();
    unmount();
    expect(request.signal.aborted).toBe(true);
  });
});

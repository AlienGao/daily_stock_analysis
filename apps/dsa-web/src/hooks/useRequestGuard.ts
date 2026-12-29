import { useCallback, useEffect, useRef } from 'react';

export type RequestTicket = {
  signal: AbortSignal;
  seq: number;
};

export type RequestGuard = {
  begin: () => RequestTicket;
  isCurrent: (seq: number) => boolean;
};

/** Axios/fetch abort errors should not be written into UI error state. */
export function isAbortedRequest(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false;
  const candidate = error as { code?: string; name?: string };
  return candidate.code === 'ERR_CANCELED'
    || candidate.name === 'CanceledError'
    || candidate.name === 'AbortError';
}

/**
 * 页面级请求守卫：新请求会取消旧请求；没有 begin 的取消（如切换 tab）只 abort，
 * 让旧请求的 finally 仍能把该数据源 loading 复位。序号只在新请求开始时递增。
 */
export function useRequestGuard(active = true): RequestGuard {
  const controllerRef = useRef<AbortController | null>(null);
  const seqRef = useRef(0);

  const cancel = useCallback(() => {
    controllerRef.current?.abort();
    controllerRef.current = null;
  }, []);

  useEffect(() => {
    if (!active) cancel();
    return cancel;
  }, [active, cancel]);

  const begin = useCallback(() => {
    controllerRef.current?.abort();
    const controller = new AbortController();
    controllerRef.current = controller;
    seqRef.current += 1;
    return { signal: controller.signal, seq: seqRef.current };
  }, []);

  const isCurrent = useCallback((seq: number) => seq === seqRef.current, []);

  return { begin, isCurrent };
}

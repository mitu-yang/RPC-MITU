package com.mitu.rpc.common.timeout;

import java.util.concurrent.TimeUnit;

public final class RpcDeadline {

    // 本次RPC调用开始时间
    private final long startNanos;
    // 本次RPC调用允许使用的总时间
    private final long timeoutNanos;

    public RpcDeadline(long timeoutMillis) {
        if (timeoutMillis <= 0) {
            throw new IllegalArgumentException("RPC总超时时间必须大于0");
        }
        this.startNanos = System.nanoTime();
        this.timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
    }

    /**
     * 获取剩余时间，单位纳秒
     */
    public long remainingNanos() {
        // 已经消耗的时间
        long elapsed = System.nanoTime() - startNanos;
        // 剩余时间
        return Math.max(0L, timeoutNanos - elapsed);
    }

    /**
     * 检查是否已经超过总超时时间
     */
    public void check() {
        if (remainingNanos() <= 0) {
            throw new RpcDeadlineExceededException("RPC调用超过总超时时间");
        }
    }

    /**
     * 获取剩余时间，如果已经超时则抛出异常
     */
    public long requireRemainingNanos() {
        long remaining = remainingNanos();
        if (remaining <= 0) {
            throw new RpcDeadlineExceededException("RPC调用超过总超时时间");
        }
        return remaining;
    }
}
package com.mitu.rpc.client.retry;

import java.util.concurrent.ThreadLocalRandom;

public final class ExponentialBackoff {

    // 初始退避时间，单位毫秒
    private final long initialDelayMillis;//初始值100
    // 最大退避时间，单位毫秒
    private final long maxDelayMillis;

    public ExponentialBackoff(long initialDelayMillis, long maxDelayMillis) {
        if (initialDelayMillis <= 0
                || maxDelayMillis < initialDelayMillis
                || maxDelayMillis == Long.MAX_VALUE) {
            throw new IllegalArgumentException("退避时间配置不合法");
        }
        this.initialDelayMillis = initialDelayMillis;
        this.maxDelayMillis = maxDelayMillis;
    }

    /**
     * 计算本次重试需要等待的时间
     *
     * @param retryNumber 第几次重试，从1开始
     */
    public long nextDelayMillis(int retryNumber) {
        if (retryNumber <= 0) {
            throw new IllegalArgumentException("重试次数必须大于0");
        }
        // 1. 初始退避时间
        long upperBound = initialDelayMillis;
        // 2. 每次重试扩大两倍，直到达到最大退避时间
        for (int i = 1; i < retryNumber; i++) {
            // 防止超过最大退避时间，同时避免乘法溢出
            if (upperBound > maxDelayMillis / 2) {
                upperBound = maxDelayMillis;
                break;
            }
            upperBound *= 2;
        }
        // 3. Full Jitter，随机生成0到退避上限之间的等待时间nextLong(101);生成[0,101)
        return ThreadLocalRandom.current().nextLong(upperBound + 1);
    }
}
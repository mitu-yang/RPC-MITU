package com.mitu.rpc.server.ratelimit.impl;

import com.mitu.rpc.server.ratelimit.RateLimiter;

public class TokenBucketRateLimiter implements RateLimiter {

    // 令牌桶最大容量
    private final int capacity;

    // 每秒补充的令牌数量
    private final int refillRate;

    // 当前剩余令牌数量
    private double tokens;

    // 上一次计算补充令牌的时间，单位纳秒
    private long lastRefillTime;

    public TokenBucketRateLimiter(int capacity, int refillRate) {
        // 1. 参数校验
        if (capacity <= 0) {
            throw new IllegalArgumentException("令牌桶容量必须大于0");
        }
        if (refillRate <= 0) {
            throw new IllegalArgumentException("令牌补充速率必须大于0");
        }

        // 2. 初始化配置
        this.capacity = capacity;
        this.refillRate = refillRate;
        // 3. 初始化时令牌桶为满状态
        this.tokens = capacity;
        // 4. 记录初始时间
        //对比项	currentTimeMillis()	nanoTime()
        //单位	毫秒	纳秒
        //主要用途	获取当前日期时间对应的时间戳	计算经过的时间
        this.lastRefillTime = System.nanoTime();
    }

    /**
     * 根据经过的时间补充令牌
     */
    private void refill() {

        // 1. 获取当前时间
        long now = System.nanoTime();

        // 2. 计算距离上一次补充经过的纳秒数
        long elapsedNanos = now - lastRefillTime;
        if (elapsedNanos <= 0) {
            return;
        }

        // 3. 将纳秒转换为秒
        double elapsedSeconds = elapsedNanos / 1_000_000_000.0;

        // 4. 计算应该补充多少个令牌
        double newTokens = elapsedSeconds * refillRate;

        // 5. 补充令牌，不能超过最大容量
        tokens = Math.min(capacity, tokens + newTokens);
        // 6. 更新上一次补充令牌的时间
        lastRefillTime = now;
    }

    @Override
    public synchronized boolean tryAcquire() {
        // 1. 根据经过的时间补充令牌
        refill();
        // 2. 判断是否至少有一个完整令牌
        if (tokens >= 1.0) {
            // 3. 消耗一个令牌
            tokens -= 1.0;
            return true;
        }
        // 4. 没有令牌，立即拒绝请求
        return false;
    }

}
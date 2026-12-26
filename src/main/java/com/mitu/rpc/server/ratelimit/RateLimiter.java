package com.mitu.rpc.server.ratelimit;

/**
 * 服务端限流器接口
 */
@FunctionalInterface//表示这是一个函数式接口，只能有一个抽象方法。
public interface RateLimiter {

    /**
     * 尝试获取一个令牌
     *
     * @return true 允许请求通过
     *         false 拒绝当前请求
     */
    boolean tryAcquire();
}
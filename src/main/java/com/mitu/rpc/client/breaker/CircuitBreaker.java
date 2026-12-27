package com.mitu.rpc.client.breaker;

import java.util.concurrent.TimeUnit;

public final class CircuitBreaker {

    /**
     * 熔断器状态
     */
    public enum State {
        // 正常状态，允许访问
        CLOSED,
        // 熔断状态，暂停访问
        OPEN,
        // 半开状态，允许一次探测
        HALF_OPEN
    }

    /**
     * 一次请求的通信结果
     */
    public enum Result {

        // 正常收到RPC响应
        RESPONDED,
        // 通信故障
        TRANSPORT_FAILURE,
        // 本次结果不参与正常失败次数统计
        IGNORED
    }

    // 连续失败多少次后触发熔断
    private final int threshold;
    // 熔断持续时间，单位纳秒
    private final long cooldownNanos;
    // 当前熔断器状态
    private State state = State.CLOSED;
    // 当前连续通信失败次数
    private int failures = 0;
    // 开启熔断的时间
    private long openedAt;
    // 当前熔断周期的版本号
    private long generation = 0;

    public CircuitBreaker(int threshold, long cooldownMillis) {//这里的参数输入的单位是毫秒
        if (threshold <= 0 || cooldownMillis <= 0) {
            throw new IllegalArgumentException("熔断阈值和熔断时间必须大于0");
        }
        this.threshold = threshold;
        //我们使用 System.nanoTime() 计算经过的时间。因此将配置的毫秒提前转换为纳秒。
        this.cooldownNanos = TimeUnit.MILLISECONDS.toNanos(cooldownMillis);
    }

    /**
     * 判断当前服务实例是否可以参与负载均衡
     */
    public synchronized boolean canSelect(boolean idempotent) {
        // 关闭状态，正常允许访问
        if (state == State.CLOSED) {
            return true;
        }
        // 开启状态，冷却时间结束后允许幂等请求参与探测
        return state == State.OPEN && idempotent
                && System.nanoTime() - openedAt >= cooldownNanos;
    }

    /**
     * 本次请求获得的熔断器访问许可
     */
    public record Permit(long generation) {
    }

    /**
     * 尝试获得一次真正的访问许可
     */
    public synchronized Permit tryAcquire(boolean idempotent) {
        // 1. 再次检查当前状态
        if (!canSelect(idempotent)) {
            return null;
        }
        // 2. 冷却时间结束，进入半开状态
        if (state == State.OPEN) {
            state = State.HALF_OPEN;
        }
        // 3. 返回本次访问许可
        return new Permit(generation);
    }
    /**
     * 开启熔断
     * 由持有当前对象锁的方法调用
     */
    private void open() {

        // 1. 修改状态
        state = State.OPEN;
        // 2. 记录熔断开始时间
        openedAt = System.nanoTime();
        // 3. 进入新的熔断周期
        generation++;
    }

    /**
     * 一次RPC尝试结束后，更新熔断器状态
     */
    public synchronized void finish(Permit permit, Result result) {

        // 1. 忽略旧熔断周期的迟到结果
        if (permit.generation() != generation) {
            return;
        }

        // 2. 当前是半开探测状态
        if (state == State.HALF_OPEN) {
            if (result == Result.RESPONDED) {
                // 通信恢复，关闭熔断
                failures = 0;
                state = State.CLOSED;
                generation++;
            } else {
                // 探测失败或没有获得有效探测结果
                // 重新进入熔断状态
                open();
            }
            return;
        }
        // 3. 只有正常状态才继续统计普通请求
        if (state != State.CLOSED) {
            return;
        }
        // 4. 正常收到RPC响应
        if (result == Result.RESPONDED) {
            failures = 0;
        } else if (result == Result.TRANSPORT_FAILURE) {
            // 5. 连续通信失败次数增加
            failures++;
            // 6. 达到阈值，开启熔断
            if (failures >= threshold) {
                open();
            }
        }
    }


}
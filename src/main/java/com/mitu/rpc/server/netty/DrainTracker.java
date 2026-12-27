package com.mitu.rpc.server.netty;

import io.netty.channel.ChannelFuture;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.util.concurrent.GlobalEventExecutor;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

//统一管理所有客户端 Channel 和未完成的响应
public final class DrainTracker {

    // 当前服务端所有客户端连接
    //ChannelGroup 可以理解为一个 Channel 集合，类似于 Java 中的 List 或 Set。
    //它是 Netty 提供的一个全局事件执行器（单例）。
    //这里主要用于处理 ChannelGroup 内部的一些异步操作，例如管理已关闭 Channel 的清理任务。
    private final ChannelGroup clients = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE, true);

    // 已经提交给Netty，但是还没有完成的业务响应
    private final Set<ChannelFuture> pendingWrites = ConcurrentHashMap.newKeySet();

    public ChannelGroup clients() {
        return clients;
    }

    /**
     * 追踪一个尚未完成的响应写操作
     */
    public void track(ChannelFuture future) {

        // 1. 保存本次写操作
        pendingWrites.add(future);

        // 2. 写操作结束后从集合中删除
        future.addListener(done -> {
            pendingWrites.remove(future);
        });
    }

    /**
     * 最多等待1秒，让已经提交的业务响应写出
     */
    public boolean awaitWrites() throws InterruptedException {

        // 所有写操作共享一个截止时间
        long endNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);

        for (ChannelFuture future : pendingWrites) {
            // 计算剩余等待时间
            long remainingNanos = endNanos - System.nanoTime();
            // 已经没有剩余时间
            if (remainingNanos <= 0) {
                return false;
            }
            // 等待当前写操作完成
            boolean finished = future.await(remainingNanos, TimeUnit.NANOSECONDS);
            if (!finished) {
                return false;
            }
        }

        return true;
    }
}
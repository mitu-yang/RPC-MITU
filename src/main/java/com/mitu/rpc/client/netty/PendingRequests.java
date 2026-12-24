package com.mitu.rpc.client.netty;

import com.mitu.rpc.common.protocol.RpcMessage;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

public class PendingRequests {
    private final ConcurrentHashMap<
            Long, CompletableFuture<RpcMessage>
            > pending = new ConcurrentHashMap<>();
    public CompletableFuture<RpcMessage> register(long requestId) {

        // 创建当前请求对应的Future
        CompletableFuture<RpcMessage> future = new CompletableFuture<>();

        // 只有requestId不存在时才放入
        CompletableFuture<RpcMessage> old = pending.putIfAbsent(requestId, future);

        if (old != null) {
            throw new IllegalStateException(
                    "重复的requestId：" + requestId
            );
        }
        return future;
    }


    public boolean complete(RpcMessage response) {

        // 根据响应中的requestId，找到对应Future，既是获取，也是删除。 Map.remove(key) 返回被删掉的那个 value。
        CompletableFuture<RpcMessage> future =
                pending.remove(response.getRequestId());
        // 可能已经超时，或者收到重复响应
        if (future == null) {
            return false;
        }
        // 唤醒等待线程
        return future.complete(response);
    }

    public void remove(long requestId, CompletableFuture<RpcMessage> future) {
        pending.remove(requestId, future);
    }

    public void failAll(Throwable cause) {
        pending.forEach((requestId, future) -> {
            // 只有成功移除的线程负责完成Future，存在的才能唤醒
            if (pending.remove(requestId, future)) {
                //1. Future 被标记为异常完成。
                //2. 正在执行 future.get() 的线程被唤醒。
                //3. future.get() 抛出 ExecutionException。
                //4. 通过 e.getCause() 获取原始异常。
                future.completeExceptionally(cause);
            }
        });
    }

    public int size() {
        return pending.size();
    }
}
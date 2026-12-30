package com.mitu.rpc.client.netty;

import com.mitu.rpc.common.protocol.MessageType;
import com.mitu.rpc.common.protocol.RpcMessage;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

class PendingRequestsTest {

    @Test
    void completeBThenA() throws Exception {

        // 1. 创建请求等待表
        PendingRequests table = new PendingRequests();

        // 2. 模拟注册两个请求
        CompletableFuture<RpcMessage> a = table.register(101L);

        CompletableFuture<RpcMessage> b = table.register(102L);

        // 3. 此时应该有两个等待中的请求,断言.
        //方法	含义
        //assertEquals(a, b)	判断两个值是否相等
        //assertSame(a, b)	判断是否为同一个对象
        //assertTrue(condition)	判断条件是否为true
        //assertFalse(condition)	判断条件是否为false
        //assertNotNull(object)	判断对象是否非空
        assertEquals(2, table.size());

        // 4. 模拟B的响应先到达
        RpcMessage responseB = RpcMessage.builder()
                .messageType(MessageType.RESPONSE)
                .requestId(102L)
                .build();

        // 5. 完成B请求
        assertTrue(table.complete(responseB));

        // 6. A不应该被唤醒
        assertFalse(a.isDone());

        // 7. B应该获得正确的响应
        assertSame(responseB, b.get(1, SECONDS));

        // 8. 此时只剩A
        assertEquals(1, table.size());

        // 9. 模拟B的重复响应
        assertFalse(table.complete(responseB));

        // 10. 不能影响A
        assertFalse(a.isDone());

        assertEquals(1, table.size());

        // 11. 模拟A的响应到达
        RpcMessage responseA = RpcMessage.builder()
                .messageType(MessageType.RESPONSE)
                .requestId(101L)
                .build();

        // 12. 完成A请求
        assertTrue(table.complete(responseA));

        assertSame(responseA, a.get(1, SECONDS));

        // 13. 所有请求完成，等待表应该为空
        assertEquals(0, table.size());
    }

    @Test
    void duplicateIdCannotReplaceOriginalFuture() throws Exception {
        PendingRequests table = new PendingRequests();
        CompletableFuture<RpcMessage> original = table.register(101L);

        assertThrows(IllegalStateException.class, () -> table.register(101L));
        assertEquals(1, table.size());
        RpcMessage response = RpcMessage.builder()
                .messageType(MessageType.RESPONSE).requestId(101L).build();
        assertTrue(table.complete(response));
        assertSame(response, original.get(1, SECONDS), "原来等待的线程应该仍能收到结果");
        assertEquals(0, table.size());
    }

    @Test
    void cleanupOnlyRemovesTheMatchingFuture() {
        PendingRequests table = new PendingRequests();
        CompletableFuture<RpcMessage> original = table.register(101L);

        // 模拟 finally 中的清理。只有 requestId 和 Future 都匹配，才能移除记录。
        table.remove(101L, new CompletableFuture<>());
        assertEquals(1, table.size());
        table.remove(101L, original);
        assertEquals(0, table.size());
        RpcMessage late = RpcMessage.builder()
                .messageType(MessageType.RESPONSE).requestId(101L).build();
        assertFalse(table.complete(late), "超时后到达的响应应被忽略");
        assertFalse(original.isDone());
    }

    @Test
    void disconnectFailsAllWaitingRequests() {
        PendingRequests table = new PendingRequests();
        CompletableFuture<RpcMessage> a = table.register(101L);
        CompletableFuture<RpcMessage> b = table.register(102L);
        IllegalStateException cause = new IllegalStateException("模拟连接断开");

        table.failAll(cause);

        assertEquals(0, table.size());
        assertSame(cause, assertThrows(ExecutionException.class, () -> a.get(1, SECONDS)).getCause());
        assertSame(cause, assertThrows(ExecutionException.class, () -> b.get(1, SECONDS)).getCause());
    }
}

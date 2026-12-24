package com.mitu.rpc.common.protocol;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RpcMessage {

    // 消息类型
    private byte messageType;

    // 序列化器类型
    private byte serializerType;

    // 请求唯一编号
    private long requestId;

    // 实际业务数据
    private Object data;

    //创建心跳请求
    public static RpcMessage heartbeatRequest() {
        return RpcMessage.builder()
                .messageType(MessageType.HEARTBEAT_REQUEST)
                .serializerType((byte) 0)
                .requestId(0L)
                .data(null)
                .build();
    }

    // 创建心跳响应
    public static RpcMessage heartbeatResponse() {
        return RpcMessage.builder()
                .messageType(MessageType.HEARTBEAT_RESPONSE)
                .serializerType((byte) 0)
                .requestId(0L)
                .data(null)
                .build();
    }

    //判断是否是心跳消息
    public boolean isHeartbeat() {
        return messageType == MessageType.HEARTBEAT_REQUEST
                || messageType == MessageType.HEARTBEAT_RESPONSE;
    }
}
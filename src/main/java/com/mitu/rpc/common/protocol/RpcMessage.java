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
}
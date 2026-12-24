package com.mitu.rpc.common.codec;

import com.mitu.rpc.common.protocol.RpcMessage;
import com.mitu.rpc.common.protocol.RpcProtocol;
import com.mitu.rpc.common.serializer.Serializer;
import com.mitu.rpc.common.serializer.SerializerFactory;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

public class RpcEncoder
        extends MessageToByteEncoder<RpcMessage> {

    @Override
    protected void encode(
            ChannelHandlerContext ctx,
            RpcMessage msg,
            ByteBuf out) throws Exception {

        byte[] body;
        // 心跳消息不需要序列化
        if (msg.isHeartbeat()) {
            body = new byte[0];
        } else {
            // 普通RPC消息按照指定方式序列化
            Serializer serializer = SerializerFactory.getSerializer(msg.getSerializerType());
            // 将data字段序列化
            body = serializer.serialize(msg.getData());
        }

        // 3. 检查消息体长度
        if (body.length > RpcProtocol.MAX_BODY_LENGTH) {
            throw new IllegalArgumentException(
                    "消息体过大"
            );
        }

        // 4. 写入魔数
        out.writeShort(RpcProtocol.MAGIC);

        // 5. 写入协议版本
        out.writeByte(RpcProtocol.VERSION);

        // 6. 写入消息类型
        out.writeByte(msg.getMessageType());

        // 7. 写入序列化器类型
        out.writeByte(msg.getSerializerType());

        // 8. 写入请求ID
        out.writeLong(msg.getRequestId());

        // 9. 写入消息体长度
        out.writeInt(body.length);

        // 10. 写入实际消息体
        out.writeBytes(body);
    }
}
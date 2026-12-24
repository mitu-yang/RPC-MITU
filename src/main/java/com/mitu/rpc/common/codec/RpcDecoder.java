package com.mitu.rpc.common.codec;

import com.mitu.rpc.common.message.RpcRequest;
import com.mitu.rpc.common.message.RpcResponse;
import com.mitu.rpc.common.protocol.MessageType;
import com.mitu.rpc.common.protocol.RpcMessage;
import com.mitu.rpc.common.protocol.RpcProtocol;
import com.mitu.rpc.common.serializer.Serializer;
import com.mitu.rpc.common.serializer.SerializerFactory;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.codec.CorruptedFrameException;

import java.io.ByteArrayInputStream;
import java.io.ObjectInputStream;
import java.util.List;
public class RpcDecoder extends ByteToMessageDecoder {

    @Override
    protected void decode(
            ChannelHandlerContext ctx,
            ByteBuf in,
            List<Object> out) throws Exception {

        // 1. 消息头没有收完整
        if (in.readableBytes()
                < RpcProtocol.HEADER_LENGTH) {

            return;
        }

        // 2. 记录当前读指针位置
        in.markReaderIndex();

        // 3. 校验魔数
        short magic = in.readShort();
        if (magic != RpcProtocol.MAGIC) {
            throw new CorruptedFrameException(
                    "非法魔数"
            );
        }

        // 4. 校验版本号
        byte version = in.readByte();
        if (version != RpcProtocol.VERSION) {
            throw new CorruptedFrameException(
                    "不支持的协议版本"
            );
        }
        // 5. 读取消息类型
        byte messageType = in.readByte();

        // 6. 读取序列化器编号
        byte serializerType = in.readByte();

        // 7. 读取请求ID
        long requestId = in.readLong();

        // 8. 读取消息体长度
        int bodyLength = in.readInt();

        // 判断是否为心跳消息
        if (messageType == MessageType.HEARTBEAT_REQUEST || messageType == MessageType.HEARTBEAT_RESPONSE) {
            // 心跳消息必须没有消息体，并使用保留字段值
            if (bodyLength != 0 || requestId != 0L || serializerType != 0) {
                throw new CorruptedFrameException("非法心跳消息");
            }
            RpcMessage heartbeat;
            if (messageType == MessageType.HEARTBEAT_REQUEST) {
                heartbeat = RpcMessage.heartbeatRequest();
            } else {
                heartbeat = RpcMessage.heartbeatResponse();
            }
            // 交给后面的Handler处理
            out.add(heartbeat);
            // 心跳消息解析完成
            return;
        }
        // 9. 校验消息长度
        if (bodyLength <= 0 || bodyLength > RpcProtocol.MAX_BODY_LENGTH) {

            throw new CorruptedFrameException(
                    "非法消息长度"
            );
        }

        // 10. 判断消息体是否完整
        if (in.readableBytes() < bodyLength) {

            in.resetReaderIndex();

            return;
        }

        // 11. 读取完整消息体
        byte[] body = new byte[bodyLength];

        in.readBytes(body);

        // 12. 根据编号选择序列化器
        Serializer serializer =
                SerializerFactory.getSerializer(
                        serializerType
                );

        // 13. 根据消息类型进行反序列化
        Object data;

        if (messageType == MessageType.REQUEST) {

            data = serializer.deserialize(
                    body, RpcRequest.class
            );

        } else if (messageType == MessageType.RESPONSE) {

            data = serializer.deserialize(
                    body, RpcResponse.class
            );

        } else {

            throw new CorruptedFrameException(
                    "未知消息类型"
            );
        }

        // 14. 重新组装消息对象
        RpcMessage message = RpcMessage.builder()
                .messageType(messageType)
                .serializerType(serializerType)
                .requestId(requestId)
                .data(data)
                .build();

        // 15. 交给下一个Handler，交给下一个handler的是添加到里面的元素而不是out本身
        // 如果 Decoder 中执行多次 out.add()，那么 Netty 就会把这些元素依次传递给 Pipeline 中的下一个 Handler，每个元素都会触发一次 channelRead0()。
        out.add(message);
    }
}
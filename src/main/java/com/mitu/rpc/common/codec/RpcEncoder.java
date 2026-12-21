package com.mitu.rpc.common.codec;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;

/**
 * v2.1 出站编码器：把 Java 对象变成字节，写进 Netty 的 ByteBuf 发出去
 *
 * v2.1 的协议格式（临时简化版）：
 *   [4 字节 int：数据体长度][数据体：Java 原生序列化后的字节]
 *
 * 为什么要在前面加 4 字节长度？
 *  - TCP 是"字节流"，没有消息边界：你发两次，对方可能一次收到，也可能分好几次收到（粘包/拆包）
 *  - 先告诉对方"这一帧有多长"，对方就能先收满再解析，彻底解决粘包/拆包
 *
 * 注意：v2.1 仍然用 Java 原生序列化（ObjectOutputStream），
 *      所以 RpcRequest、RpcResponse、User 还是必须实现 Serializable。
 */
public class RpcEncoder extends MessageToByteEncoder<Object> {

    /**
     * @param msg 要发送的对象，可能是 RpcRequest（客户端发）或 RpcResponse（服务端发）
     * @param out Netty 提供的缓冲区，把最终字节写进去即可
     */
    @Override
    protected void encode(ChannelHandlerContext ctx, Object msg, ByteBuf out) throws Exception {
        // 1. 先把对象序列化成字节数组：对象 -> ByteArrayOutputStream -> byte[]
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            //依然使用 Java 原生序列化。
            oos.writeObject(msg);
            oos.flush();
        }
        byte[] body = bos.toByteArray();

        // 2. 按协议顺序写入：先写 4 字节长度，再写数据体
        out.writeInt(body.length);
        out.writeBytes(body);
    }
}

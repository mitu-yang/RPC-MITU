package com.mitu.rpc.common.codec;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.codec.CorruptedFrameException;

import java.io.ByteArrayInputStream;
import java.io.ObjectInputStream;
import java.util.List;

/**
 * v2.1 入站解码器：把收到的字节还原成 Java 对象
 *
 * 和 RpcEncoder 对应，协议格式：
 *   [4 字节 int：数据体长度][数据体：Java 原生序列化后的字节]
 *
 * ByteToMessageDecoder 的工作方式（重要）：
 *  - 它内部有一个"累积缓冲区"，收到的零散字节都会先攒着
 *  - 每次收到新数据就调用一次 decode()
 *  - 如果 decode() 判断"数据还没收全"就直接 return（且不往 out 里加东西），
 *    Netty 会把剩下的字节留着，下次数据到了再调用 decode()
 *  - 所以 decode() 里不需要写循环，也不需要自己 sleep 等数据
 */
public class RpcDecoder extends ByteToMessageDecoder {

    /** 协议头长度：4 字节（int length） */
    private static final int LENGTH_FIELD_SIZE = 4;

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) throws Exception {
        // 1. 连长度字段（4 字节）都没收全，直接 return，等下次数据
        if (in.readableBytes() < LENGTH_FIELD_SIZE) {
            return;
        }

        // 2. 先标记当前读指针位置，再"偷看"长度
        //    标记是为了后面发现"数据体没收全"时，能 reset 回去重新等
        in.markReaderIndex();
        int length = in.readInt();

        // 3. 长度非法（正常序列化不会 <= 0，出现说明数据坏了）
        if (length <= 0) {
            throw new CorruptedFrameException("非法的帧长度: " + length);
        }

        // 4. 数据体没收全（半包）：回退读指针，等后续字节到达后再解析
        if (in.readableBytes() < length) {
            in.resetReaderIndex();
            return;
        }

        // 5. 收全了：读出数据体字节，用 Java 原生反序列化还原成对象
        byte[] body = new byte[length];
        in.readBytes(body);

        try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(body))) {
            Object obj = ois.readObject();
            // 放进 out，Netty 会继续把这个对象传给后面的业务 Handler
            out.add(obj);
        }
    }
}

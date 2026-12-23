package com.mitu.rpc.common.protocol;

public final class RpcProtocol {

    // 魔数，用于识别RPC协议
    public static final short MAGIC = (short) 0x4D54;

    // 协议版本
    public static final byte VERSION = 1;

    // 固定消息头长度
    public static final int HEADER_LENGTH = 17;

    // 最大消息体长度，8MB
    public static final int MAX_BODY_LENGTH =
            8 * 1024 * 1024;

    private RpcProtocol() {
    }
}
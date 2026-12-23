package com.mitu.rpc.common.protocol;

public final class MessageType {

    // RPC请求
    public static final byte REQUEST = 1;

    // RPC响应
    public static final byte RESPONSE = 2;

    // 心跳请求，预留
    public static final byte HEARTBEAT_REQUEST = 3;

    // 心跳响应，预留
    public static final byte HEARTBEAT_RESPONSE = 4;

    private MessageType() {
    }
}
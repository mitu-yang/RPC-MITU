package com.mitu.rpc.common.protocol;

public final class HeartbeatConfig {

    // 客户端每5秒检测一次读空闲
    public static final int CLIENT_READER_IDLE_SECONDS = 5;

    // 客户端连续3次读空闲后关闭连接
    public static final int MAX_READER_IDLE_COUNT = 3;

    // 服务端20秒未收到任何有效消息则关闭连接
    public static final int SERVER_READER_IDLE_SECONDS = 20;

    private HeartbeatConfig() {
    }
}
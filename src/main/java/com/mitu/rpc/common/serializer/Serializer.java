package com.mitu.rpc.common.serializer;

import java.lang.reflect.Type;

public interface Serializer {

    // 序列化：Java对象 -> 字节数组
    byte[] serialize(Object obj) throws Exception;

    // 反序列化：字节数组 -> 指定类型的Java对象
    <T> T deserialize(byte[] bytes, Class<T> clazz) throws Exception;

    // 按业务声明的类型还原结果，主要给JSON使用
    Object convert(Object value, Type targetType);

    /**
     * 返回当前序列化器对应的协议编号
     */
    byte type();
}
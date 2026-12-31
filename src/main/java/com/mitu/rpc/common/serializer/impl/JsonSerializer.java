package com.mitu.rpc.common.serializer.impl;

import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.util.ClassUtil;
import com.mitu.rpc.common.serializer.Serializer;
import com.mitu.rpc.common.serializer.SerializerType;

import java.lang.reflect.Type;

public class JsonSerializer implements Serializer {

    private final ObjectMapper objectMapper =
            new ObjectMapper();

    @Override
    public byte[] serialize(Object obj) throws Exception {

        return objectMapper.writeValueAsBytes(obj);
    }

    @Override
    public <T> T deserialize(
            byte[] bytes,
            Class<T> clazz) throws Exception {

        return objectMapper.readValue(bytes, clazz);
    }

    @Override
    public Object convert(Object value, Type targetType) {
        // JSON 已经解出了正确类型时，直接复用。例如 String、Integer 和装箱的 int。
        if (targetType instanceof Class<?> type) {
            if (value == null && !type.isPrimitive()) {
                return null;
            }
            Class<?> expected = type.isPrimitive() ? ClassUtil.wrapperType(type) : type;
            if (expected.isInstance(value)) {
                return value;
            }
        }
        // List<User> 不能只判断外层 List。Map -> User、Integer -> Long 也要保留转换。
        JavaType javaType = objectMapper.constructType(targetType);
        return objectMapper.convertValue(value, javaType);
    }

    @Override
    public byte type() {
        return SerializerType.JSON;
    }
}

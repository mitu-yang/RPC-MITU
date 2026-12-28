package com.mitu.rpc.common.serializer.impl;

import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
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
    //JDK 原生序列化和 JSON 序列化还原对象的方式不同。JDK 序列化能够保留对象的类型信息，而 JSON 通常只保存数据，不完整保留 Java 类型信息。
    //json反序列化时，需要使用 JavaType 来指定类型信息，根据指定类型构建对象，从而实现对象的还原
    public Object convert(Object value, Type targetType) {

        JavaType javaType = objectMapper
                .getTypeFactory()
                .constructType(targetType);//将传入的 Type 转换成 Jackson 能理解的 JavaType。

        return objectMapper.convertValue(value, javaType);
    }

    @Override
    public byte type() {
        return SerializerType.JSON;
    }
}
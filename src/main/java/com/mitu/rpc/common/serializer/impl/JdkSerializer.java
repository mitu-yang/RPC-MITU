package com.mitu.rpc.common.serializer.impl;

import com.mitu.rpc.common.serializer.Serializer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Type;
import com.mitu.rpc.common.serializer.SerializerType;

public class JdkSerializer implements Serializer {

    @Override
    public byte[] serialize(Object obj) throws Exception {

        ByteArrayOutputStream bos =
                new ByteArrayOutputStream();

        try (ObjectOutputStream oos =
                     new ObjectOutputStream(bos)) {

            oos.writeObject(obj);

            oos.flush();

            return bos.toByteArray();
        }
    }

    @Override
    public <T> T deserialize(
            byte[] bytes,
            Class<T> clazz) throws Exception {

        try (ObjectInputStream ois =
                     new ObjectInputStream(
                         new ByteArrayInputStream(bytes))) {

            Object obj = ois.readObject();

            return clazz.cast(obj);
        }
    }

    @Override
    public Object convert(Object value, Type targetType) {
        return value;
    }

    //不用map   用使用 SPI 以后，Java 只能帮我们找到实现对象。
    //Java 并不知道你自定义通信协议中约定的编号是多少。
    //因此我们需要让每个序列化器自己提供编号。
    @Override
    public byte type() {
        return SerializerType.JDK;
    }
}
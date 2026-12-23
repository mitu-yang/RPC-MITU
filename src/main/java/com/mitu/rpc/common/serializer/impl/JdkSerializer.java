package com.mitu.rpc.common.serializer.impl;

import com.mitu.rpc.common.serializer.Serializer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Type;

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
}
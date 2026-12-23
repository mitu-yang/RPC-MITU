package com.mitu.rpc.common.serializer;

import com.mitu.rpc.common.serializer.impl.JdkSerializer;
import com.mitu.rpc.common.serializer.impl.JsonSerializer;


import java.util.Map;

public final class SerializerFactory {

    private static final Map<Byte, Serializer>
            SERIALIZERS = Map.of(

            SerializerType.JDK,
            new JdkSerializer(),

            SerializerType.JSON,
            new JsonSerializer()
    );

    public static Serializer getSerializer(byte type) {

        Serializer serializer = SERIALIZERS.get(type);

        if (serializer == null) {

            throw new IllegalArgumentException(
                    "不支持的序列化器：" + type
            );
        }

        return serializer;
    }

    private SerializerFactory() {
    }
}
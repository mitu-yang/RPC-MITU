package com.mitu.rpc.common.serializer;

import com.mitu.rpc.common.serializer.impl.JdkSerializer;
import com.mitu.rpc.common.serializer.impl.JsonSerializer;

import com.mitu.rpc.common.serializer.impl.JdkSerializer;

import com.mitu.rpc.common.serializer.impl.JsonSerializer;
import com.mitu.rpc.common.spi.SpiLoader;

import java.util.Map;
import java.util.Set;

public final class SerializerFactory {

    private static final Map<Byte, Serializer> SERIALIZERS =
            SpiLoader.load(
                    Serializer.class,
                    Serializer::type   //等价于：serializer -> serializer.type()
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


    /**
     * 获取当前支持的全部序列化编号
     */
    public static Set<Byte> supportedTypes() {

        return SERIALIZERS.keySet();
    }
}
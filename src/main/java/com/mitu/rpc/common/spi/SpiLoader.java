package com.mitu.rpc.common.spi;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.function.Function;

public final class SpiLoader {

    private SpiLoader() {}

    /**
     * 加载指定接口的所有SPI实现
     *
     * @param api   SPI接口
     * @param keyOf 从实现对象中提取唯一标识的方法
     * @param <K>   Map的Key类型
     * @param <T>   SPI接口类型
     */
    //加载组件	K	T	最终返回值
    //序列化器	Byte	Serializer	Map<Byte, Serializer>
    //负载均衡提供者	String	LoadBalanceProvider	Map<String, LoadBalanceProvider>

    //load(PayService.class, service -> service.getName())  从每个实现类对象中获取名称。

    //在使用spi找到实现类的时候   顺便调用自己的标识的额方法，作为key放入map里面
    public static <K, T> Map<K, T> load(Class<T> api, Function<T, K> keyOf) {

        // 1. 保存加载出来的实现对象
        Map<K, T> result = new HashMap<>();

        // 2. 使用Java原生SPI加载实现
        //对应的配置文件的写法：
        //目录名：META-INF/services      这是 Java SPI 约定的资源目录。
        //文件名：com.mitu.rpc.common.serializer.Serializer    这是资源文件的名称，必须和接口的全限定名完全一致。
        //文件内容：com.mitu.rpc.common.serializer.impl.JsonSerializer         实现类全限定名
        ServiceLoader<T> loader = ServiceLoader.load(api);


        // 3. 遍历所有实现
        for (T impl : loader) {
            // 4. 从当前实现中获取唯一标识
            K key = Objects.requireNonNull(keyOf.apply(impl), "SPI实现的标识不能为空");

            // 5. 保存实现，并检测标识是否重复
            //防止使用的标识冲突，后加载的实现可能直接覆盖前面的实现。
            T old = result.putIfAbsent(key, impl);
            if (old != null) {
                throw new IllegalStateException(
                        "SPI实现标识重复：" + key
                                + "，冲突实现类："
                                + old.getClass().getName()
                                + " 和 "
                                + impl.getClass().getName()
                );
            }
        }
        // 6. 没有找到任何实现
        if (result.isEmpty()) {
            throw new IllegalStateException("未找到SPI实现：" + api.getName());
        }
        // 7. 返回不可修改的Map
        return Map.copyOf(result);
    }
}
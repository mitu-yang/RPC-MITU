package com.mitu.rpc.server;

import com.mitu.rpc.common.message.RpcRequest;
import com.mitu.rpc.common.serializer.Serializer;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Type;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 服务提供者：服务端的「本地服务注册表」
 *
 * 作用：把「接口 → 实现类实例」的映射保存在服务端 JVM 内存里。
 * 客户端发来的 RpcRequest 里只有接口全限定名（interfaceName），
 * 服务端就靠这张表找到对应的实现类实例，再反射调用方法。
 */
public class ServiceProvider {

    // 同一接口的所有连接、业务线程共享这张只读方法表。实例和方法表一起发布。
    private final Map<String, RegisteredService> serviceMap = new ConcurrentHashMap<>();

    private record RegisteredService(Object instance, Map<MethodKey, ServiceMethod> methods) {}

    // 方法可能重载。List 按元素比较，两次反序列化得到的 Class 数组也能匹配。
    private record MethodKey(String name, List<Class<?>> types) {
        static MethodKey of(String name, Class<?>[] types) {
            return new MethodKey(name, types == null ? List.of() : Arrays.asList(types));
        }
    }

    // 缓存声明信息，不缓存某次调用的参数和结果。
    private record ServiceMethod(Method method, Type[] parameterTypes) {}

    /**
     * 注册服务：把一个接口和它的实现类实例对应起来
     *
     * @param interfaceClass 服务接口的 Class 对象，例如 UserService.class
     * @param service        服务接口的实现类实例，例如 new UserServiceImpl()
     */
    public void register(Class<?> interfaceClass, Object service) {

        // 1. 校验传入的类型是否为接口
        // 2. 校验当前服务对象是否实现了该接口
        if (!interfaceClass.isInterface() || !interfaceClass.isInstance(service)) {//类似于service instanceof UserService
            throw new IllegalArgumentException("服务对象与接口不匹配：" + interfaceClass.getName());
        }

        // 获得接口全限定名
        String name = interfaceClass.getName();

        // 注册时只扫描接口公开的实例方法，保留 List<User> 等泛型信息。
        Map<MethodKey, ServiceMethod> methods = new HashMap<>();
        for (Method method : interfaceClass.getMethods()) {
            if (Modifier.isStatic(method.getModifiers()) || method.isBridge()) {
                continue;
            }
            MethodKey key = MethodKey.of(method.getName(), method.getParameterTypes());
            methods.put(key, new ServiceMethod(method, method.getGenericParameterTypes()));
        }
        RegisteredService registered = new RegisteredService(service, Map.copyOf(methods));
        if (serviceMap.putIfAbsent(name, registered) != null) {
            throw new IllegalStateException("重复注册 RPC 接口：" + name);
        }
    }

    /**
     * 根据接口全限定名查找服务实现类实例
     *
     * @param interfaceName 接口全限定名（来自 RpcRequest.interfaceName）
     * @return 对应的服务实现类实例
     * @throws IllegalArgumentException 找不到对应服务时抛出，由上层捕获并返回失败响应
     */
    public Object getService(String interfaceName) {
        return lookup(interfaceName).instance();
    }

    private RegisteredService lookup(String interfaceName) {
        RegisteredService service = serviceMap.get(interfaceName);
        // 没注册过或者名字写错了：明确抛出异常，避免返回 null 后上层反射时出现难以排查的 NPE
        if (service == null) {
            throw new IllegalArgumentException("未找到服务：" + interfaceName);
        }
        return service;
    }

    /** BIO 和 Netty 统一从已注册接口中查找方法，调用仍在当前业务线程执行。 */
    public Object invoke(RpcRequest request, Serializer serializer) throws ReflectiveOperationException {
        RegisteredService service = lookup(request.getInterfaceName());
        MethodKey key = MethodKey.of(request.getMethodName(), request.getParamTypes());
        ServiceMethod cached = service.methods().get(key);
        if (cached == null) {
            throw new NoSuchMethodException(request.getInterfaceName() + "." + key.name() + key.types());
        }

        Object[] args = request.getParams();
        int count = args == null ? 0 : args.length;
        if (count != cached.parameterTypes().length) {
            throw new IllegalArgumentException("RPC请求参数数量不匹配");
        }
        for (int i = 0; i < count; i++) {
            args[i] = serializer.convert(args[i], cached.parameterTypes()[i]);
        }
        return cached.method().invoke(service.instance(), args);
    }

    /**
     * 获取当前服务端已经注册的所有服务名称
     */
    public Set<String> getServiceNames() {
        return Set.copyOf(serviceMap.keySet());
    }
}

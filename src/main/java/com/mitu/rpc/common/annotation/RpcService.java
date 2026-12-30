package com.mitu.rpc.common.annotation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

//类型	可以标注的位置
//TYPE	类、接口等类型声明
//METHOD	方法
//FIELD	成员变量
//PARAMETER	方法参数
//CONSTRUCTOR	构造方法
@Target(ElementType.TYPE)
//策略	保留时间
//SOURCE	源代码阶段
//CLASS	编译到 class 文件中，但普通运行时反射无法读取
//RUNTIME	运行期间可以通过反射读取
@Retention(RetentionPolicy.RUNTIME)
public @interface RpcService {
    // 当前实现类需要对外提供的服务接口
    Class<?> interfaceClass();

}

//使用方法：@RpcService(interfaceClass = UserService.class)
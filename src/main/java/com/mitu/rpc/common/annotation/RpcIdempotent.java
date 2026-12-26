package com.mitu.rpc.common.annotation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 标记允许自动重试的幂等RPC方法
 */
@Target(ElementType.METHOD)  //指定这个注解可以使用的位置。这里规定只能标记在方法上。
@Retention(RetentionPolicy.RUNTIME)//表示该注解在程序运行期间仍然保留，可以通过反射读取。
public @interface RpcIdempotent {

}
package com.mitu.rpc.common.message;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * RPC 请求消息：客户端把「调哪个接口的哪个方法、参数是什么」封装成该对象发给服务端
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RpcRequest implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 接口全限定名，例如 com.mitu.rpc.common.service.UserService */
    private String interfaceName;

    /** 方法名，例如 getUserByUserId */
    private String methodName;

    /** 方法参数值 */
    private Object[] params;

    /** 方法参数类型，反射 getMethod 时需要 */
    private Class<?>[] paramTypes;
}

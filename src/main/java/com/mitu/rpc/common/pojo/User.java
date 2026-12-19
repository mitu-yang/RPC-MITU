package com.mitu.rpc.common.pojo;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * 示例业务实体
 */
@Data
@Builder
//会自动生成一个无参构造函数。
// 通常是为了方便使用反射、序列化框架（如 Jackson）或者在创建对象时不传入参数的情况。
@NoArgsConstructor
@AllArgsConstructor
public class User implements Serializable {
    //实现了 Serializable 接口，表示该类可以序列化。
    //它是用来保证「序列化和反序列化两端的类版本对得上」的固定编号，
    // v1 用 ObjectOutputStream 传对象时必须重视。
    private static final long serialVersionUID = 1L;
    private Integer id;
    private String userName;
    private Boolean gender;
}

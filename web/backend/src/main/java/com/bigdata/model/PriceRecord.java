package com.bigdata.model;

import lombok.Data;
import java.util.Date;

/**
 * 价格数据实体
 */
@Data
public class PriceRecord {
    private String id;
    private String category;        // 品类
    private String classification;  // 分类
    private String province;       // 省份
    private String city;           // 城市
    private String county;         // 区县/报价地点
    private String date;           // 日期
    private Double price;          // 价格
    private String priceType;      // 价格类型
    private String unit;           // 单位
    private String source;         // 数据来源
    private Date createTime;       // 创建时间
}
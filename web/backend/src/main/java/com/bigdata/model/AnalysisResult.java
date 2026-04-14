package com.bigdata.model;

import lombok.Data;

/**
 * 分析结果实体
 */
@Data
public class AnalysisResult {
    private String id;
    private String yearMonth;      // 年月
    private String province;       // 省份
    private String city;           // 城市
    private Double avgPrice;       // 平均价格
    private Double maxPrice;       // 最高价
    private Double minPrice;       // 最低价
    private Double changeRate;     // 环比涨跌
    private Double yoyChange;      // 同比变化
    private Double volatility;     // 波动性
    private Integer rankPrice;     // 价格排名
    private Integer rankChange;    // 涨幅排名
}
package com.bigdata.model;

import lombok.Data;

/**
 * 预测结果实体
 */
@Data
public class ForecastResult {
    private String id;
    private String category;        // 品类
    private String date;           // 预测日期
    private Double predictedPrice; // 预测价格
    private Double confidence;     // 置信度
    private String modelType;      // 模型类型
    private Double ma7;           // 7日移动平均
    private Double ma30;           // 30日移动平均
    private Double trend;          // 趋势系数
}
package com.bigdata.service;

import org.apache.hadoop.hbase.client.Result;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.stream.Collectors;

/**
 * 预测服务
 */
@Service
public class ForecastService {

    @Autowired
    private HBaseService hBaseService;

    private static final String FORECAST_TABLE = "forecast";

    private boolean matchesText(String actual, String expected) {
        return expected == null || expected.isEmpty() || (actual != null && actual.contains(expected));
    }

    private Map<String, Object> toForecastItem(Result rs) {
        Map<String, Object> item = new HashMap<>();
        item.put("category", hBaseService.getString(rs, "base", "category"));
        item.put("classification", hBaseService.getString(rs, "base", "Classification"));
        item.put("province", hBaseService.getString(rs, "base", "province"));
        item.put("city", hBaseService.getString(rs, "base", "city"));
        item.put("county", hBaseService.getString(rs, "base", "county"));
        item.put("date", hBaseService.getString(rs, "base", "date"));
        item.put("predictedPrice", hBaseService.getDouble(rs, "pred", "predictedPrice"));
        item.put("confidence", null);
        item.put("modelType", hBaseService.getString(rs, "pred", "modelType"));
        item.put("ma7", hBaseService.getDouble(rs, "feature", "ma7"));
        item.put("ma30", hBaseService.getDouble(rs, "feature", "ma30"));
        item.put("trend", hBaseService.getDouble(rs, "feature", "changeRate"));
        return item;
    }

    /**
     * 获取预测结果
     */
    public Map<String, Object> getForecast(String category, String classification, String date) {
        Map<String, Object> result = new HashMap<>();
        result.put("code", 200);
        result.put("message", "success");

        List<Result> raw = hBaseService.scan(hBaseService.tableName(FORECAST_TABLE), null, 10000);
        Map<String, Object> data = raw.stream()
                .filter(rs -> {
                    String currentCategory = hBaseService.getString(rs, "base", "category");
                    String currentClassification = hBaseService.getString(rs, "base", "Classification");
                    String currentDate = hBaseService.getString(rs, "base", "date");
                    boolean matchedCategory = matchesText(currentCategory, category);
                    boolean matchedClassification = matchesText(currentClassification, classification);
                    boolean matchedDate = date == null || date.isEmpty() || date.equals(currentDate);
                    return matchedCategory && matchedClassification && matchedDate;
                })
                .sorted(Comparator.comparing(rs -> Optional.ofNullable(hBaseService.getString(rs, "base", "date")).orElse("")))
                .map(this::toForecastItem)
                .findFirst()
                .orElse(null);

        result.put("data", data);
        return result;
    }

    /**
     * 获取未来N天预测
     */
    public Map<String, Object> getFutureForecast(String category, String classification, int days) {
        Map<String, Object> result = new HashMap<>();
        result.put("code", 200);
        result.put("message", "success");

        List<Result> raw = hBaseService.scan(hBaseService.tableName(FORECAST_TABLE), null, 30000);
        List<Map<String, Object>> forecasts = raw.stream()
                .map(this::toForecastItem)
                .filter(x -> matchesText(String.valueOf(x.get("category")), category))
                .filter(x -> matchesText(String.valueOf(x.get("classification")), classification))
                .sorted(Comparator.comparing(x -> String.valueOf(x.get("date"))))
                .limit(days)
                .collect(Collectors.toList());

        result.put("data", forecasts);
        return result;
    }

    /**
     * 运行预测任务
     */
    public Map<String, Object> runForecast(String category, String classification) {
        Map<String, Object> result = new HashMap<>();
        result.put("code", 200);
        StringBuilder message = new StringBuilder("预测任务触发请求已接收，请通过调度脚本执行 scheduler/scripts/forecast.sh");
        if ((category != null && !category.isEmpty()) || (classification != null && !classification.isEmpty())) {
            message.append("，当前筛选条件：")
                    .append(category == null || category.isEmpty() ? "全部品类" : category)
                    .append(" / ")
                    .append(classification == null || classification.isEmpty() ? "全部分类" : classification);
        }
        result.put("message", message.toString());
        result.put("data", new HashMap<>());
        return result;
    }

    /**
     * 获取预测筛选项元数据
     */
    public Map<String, Object> getFilterOptions() {
        List<Result> raw = hBaseService.scan(hBaseService.tableName(FORECAST_TABLE), null, 30000);
        Set<String> categories = new TreeSet<>();
        Set<String> classifications = new TreeSet<>();

        for (Result rs : raw) {
            String category = hBaseService.getString(rs, "base", "category");
            String classification = hBaseService.getString(rs, "base", "Classification");
            if (category != null && !category.isEmpty()) {
                categories.add(category);
            }
            if (classification != null && !classification.isEmpty()) {
                classifications.add(classification);
            }
        }

        Map<String, Object> data = new HashMap<>();
        data.put("categories", new ArrayList<>(categories));
        data.put("classifications", new ArrayList<>(classifications));

        Map<String, Object> result = new HashMap<>();
        result.put("code", 200);
        result.put("message", "success");
        result.put("data", data);
        return result;
    }
}
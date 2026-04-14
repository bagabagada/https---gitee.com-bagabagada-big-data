package com.bigdata.service;

import org.apache.hadoop.hbase.client.Result;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.stream.Collectors;

/**
 * 分析服务
 */
@Service
public class AnalysisService {

    @Autowired
    private HBaseService hBaseService;

    private static final String ANALYSIS_TABLE = "analysis";
    private static final String HOT_TABLE = "hot_query";

    /**
     * 获取月度统计
     */
    public Map<String, Object> getMonthlyAnalysis(String province, String yearMonth) {
        Map<String, Object> result = new HashMap<>();
        result.put("code", 200);
        result.put("message", "success");

        List<Result> raw = hBaseService.scan(hBaseService.tableName(ANALYSIS_TABLE), yearMonth, 20000);
        List<Map<String, Object>> data = raw.stream().map(rs -> {
            Map<String, Object> item = new HashMap<>();
            item.put("province", hBaseService.getString(rs, "base", "province"));
            item.put("city", hBaseService.getString(rs, "base", "city"));
            item.put("avgPrice", hBaseService.getDouble(rs, "stat", "price"));
            item.put("maxPrice", hBaseService.getDouble(rs, "stat", "maxPrice"));
            item.put("minPrice", hBaseService.getDouble(rs, "stat", "minPrice"));
            item.put("changeRate", hBaseService.getDouble(rs, "stat", "changeRate"));
            return item;
        }).filter(x -> province == null || province.isEmpty() || String.valueOf(x.get("province")).contains(province))
          .collect(Collectors.toList());

        result.put("data", data);
        return result;
    }

    /**
     * 获取年度统计
     */
    public Map<String, Object> getYearlyAnalysis(String province, int year) {
        List<Result> raw = hBaseService.scan(hBaseService.tableName(ANALYSIS_TABLE), String.valueOf(year), 40000);
        Map<String, List<Double>> grouped = new HashMap<>();
        for (Result rs : raw) {
            String p = hBaseService.getString(rs, "base", "province");
            if (province != null && !province.isEmpty() && (p == null || !p.contains(province))) {
                continue;
            }
            Double v = hBaseService.getDouble(rs, "stat", "price");
            if (p != null && v != null) {
                grouped.computeIfAbsent(p, k -> new ArrayList<>()).add(v);
            }
        }

        List<Map<String, Object>> data = grouped.entrySet().stream().map(e -> {
            Map<String, Object> m = new HashMap<>();
            m.put("province", e.getKey());
            m.put("avgPrice", e.getValue().stream().mapToDouble(x -> x).average().orElse(0.0));
            m.put("year", year);
            return m;
        }).collect(Collectors.toList());

        Map<String, Object> result = new HashMap<>();
        result.put("code", 200);
        result.put("message", "success");
        result.put("data", data);
        return result;
    }

    /**
     * 获取区域对比
     */
    public Map<String, Object> getRegionCompare(String startDate, String endDate) {
        Map<String, Object> result = new HashMap<>();
        result.put("code", 200);
        result.put("message", "success");

        List<Result> raw = hBaseService.scan(hBaseService.tableName(HOT_TABLE), null, 30000);
        Map<String, List<Double>> regionPrice = new HashMap<>();
        Map<String, Integer> regionVolume = new HashMap<>();

        for (Result rs : raw) {
            String date = hBaseService.getString(rs, "base", "date");
            if (date == null || date.compareTo(startDate) < 0 || date.compareTo(endDate) > 0) {
                continue;
            }
            String province = hBaseService.getString(rs, "base", "province");
            Double price = hBaseService.getDouble(rs, "stat", "price");
            Integer count = hBaseService.getInt(rs, "stat", "recordCount");
            String region = toRegion(province);
            if (price != null) {
                regionPrice.computeIfAbsent(region, k -> new ArrayList<>()).add(price);
            }
            regionVolume.put(region, regionVolume.getOrDefault(region, 0) + (count == null ? 0 : count));
        }

        List<Map<String, Object>> regions = regionPrice.entrySet().stream().map(e -> {
            Map<String, Object> item = new HashMap<>();
            item.put("region", e.getKey());
            item.put("avgPrice", e.getValue().stream().mapToDouble(x -> x).average().orElse(0.0));
            item.put("volume", regionVolume.getOrDefault(e.getKey(), 0));
            return item;
        }).collect(Collectors.toList());

        result.put("data", regions);
        return result;
    }

    /**
     * 获取价格波动分析
     */
    public Map<String, Object> getVolatility(String province, String startDate, String endDate) {
        List<Result> raw = hBaseService.scan(hBaseService.tableName(ANALYSIS_TABLE), null, 30000);
        List<Double> vols = new ArrayList<>();
        for (Result rs : raw) {
            String p = hBaseService.getString(rs, "base", "province");
            if (province != null && !province.isEmpty() && (p == null || !p.contains(province))) {
                continue;
            }
            Double vol = hBaseService.getDouble(rs, "trend", "volatility");
            if (vol != null) {
                vols.add(vol);
            }
        }

        Map<String, Object> result = new HashMap<>();
        result.put("code", 200);
        result.put("message", "success");
        Map<String, Object> data = new HashMap<>();
        data.put("avgVolatility", vols.stream().mapToDouble(x -> x).average().orElse(0.0));
        data.put("maxVolatility", vols.stream().mapToDouble(x -> x).max().orElse(0.0));
        data.put("minVolatility", vols.stream().mapToDouble(x -> x).min().orElse(0.0));
        data.put("sampleSize", vols.size());
        result.put("data", data);
        return result;
    }

    /**
     * 获取热点地区
     */
    public Map<String, Object> getHotRegions(String startDate, String endDate) {
        Map<String, Object> result = new HashMap<>();
        result.put("code", 200);
        result.put("message", "success");

        List<Result> raw = hBaseService.scan(hBaseService.tableName(HOT_TABLE), null, 30000);
        Map<String, Double> score = new HashMap<>();
        for (Result rs : raw) {
            String date = hBaseService.getString(rs, "base", "date");
            if (date == null || date.compareTo(startDate) < 0 || date.compareTo(endDate) > 0) {
                continue;
            }
            String p = hBaseService.getString(rs, "base", "province");
            Double s = hBaseService.getDouble(rs, "rank", "hot_score");
            if (p != null && s != null) {
                score.put(p, score.getOrDefault(p, 0.0) + s);
            }
        }

        List<Map<String, Object>> hotRegions = score.entrySet().stream()
                .sorted((a, b) -> Double.compare(b.getValue(), a.getValue()))
                .limit(10)
                .map(e -> {
                    Map<String, Object> item = new HashMap<>();
                    item.put("name", e.getKey());
                    item.put("value", e.getValue().intValue());
                    return item;
                }).collect(Collectors.toList());

        result.put("data", hotRegions);
        return result;
    }

    /**
     * 获取所有省份
     */
    public List<String> getProvinces() {
        List<Result> raw = hBaseService.scan(hBaseService.tableName(HOT_TABLE), null, 50000);
        Set<String> set = new HashSet<>();
        for (Result rs : raw) {
            String p = hBaseService.getString(rs, "base", "province");
            if (p != null && !p.isEmpty()) {
                set.add(p);
            }
        }
        if (!set.isEmpty()) {
            List<String> list = new ArrayList<>(set);
            Collections.sort(list);
            return list;
        }
        return Collections.emptyList();
    }

    private String toRegion(String province) {
        if (province == null) {
            return "其他";
        }
        if (Arrays.asList("北京", "天津", "河北", "山西", "内蒙古").contains(province)) {
            return "华北";
        }
        if (Arrays.asList("上海", "江苏", "浙江", "安徽", "福建", "江西", "山东").contains(province)) {
            return "华东";
        }
        if (Arrays.asList("广东", "广西", "海南").contains(province)) {
            return "华南";
        }
        if (Arrays.asList("河南", "湖北", "湖南").contains(province)) {
            return "华中";
        }
        if (Arrays.asList("四川", "贵州", "云南", "重庆", "西藏").contains(province)) {
            return "西南";
        }
        if (Arrays.asList("陕西", "甘肃", "青海", "宁夏", "新疆").contains(province)) {
            return "西北";
        }
        if (Arrays.asList("辽宁", "吉林", "黑龙江").contains(province)) {
            return "东北";
        }
        return "其他";
    }
}
package com.bigdata.service;

import com.bigdata.model.PriceRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.apache.hadoop.hbase.client.Result;

import java.util.*;
import java.util.stream.Collectors;

/**
 * 价格服务
 */
@Service
public class PriceService {

    @Autowired
    private HBaseService hBaseService;

    private static final String CLEAN_TABLE = "clean_detail";

    private boolean matchesText(String actual, String expected) {
        return expected == null || expected.isEmpty() || (actual != null && actual.contains(expected));
    }

    private boolean matchFilters(PriceRecord record, String province, String city, String category, String classification) {
        return matchesText(record.getProvince(), province)
                && matchesText(record.getCity(), city)
                && matchesText(record.getCategory(), category)
                && matchesText(record.getClassification(), classification);
    }

    private List<PriceRecord> loadCleanRecords(int limit) {
        return hBaseService.scan(hBaseService.tableName(CLEAN_TABLE), null, limit).stream()
                .map(this::fromClean)
                .collect(Collectors.toList());
    }

    private String displayCity(String city, String county, String province) {
        if (city != null && !city.isEmpty()) {
            return city;
        }
        if (county != null && (county.endsWith("市") || county.endsWith("州") || county.endsWith("盟") || county.endsWith("地区"))) {
            return county;
        }
        if (province != null && (province.equals("北京市") || province.equals("上海市") || province.equals("天津市") || province.equals("重庆市"))) {
            return province;
        }
        return "";
    }

    private PriceRecord fromClean(Result rs) {
        PriceRecord record = new PriceRecord();
        record.setId(Optional.ofNullable(hBaseService.getString(rs, "base", "id")).orElse(UUID.randomUUID().toString()));
        record.setCategory(hBaseService.getString(rs, "base", "category"));
        record.setClassification(hBaseService.getString(rs, "base", "Classification"));
        String province = hBaseService.getString(rs, "base", "province");
        String city = hBaseService.getString(rs, "base", "city");
        String county = hBaseService.getString(rs, "base", "county");
        String priceType = hBaseService.getString(rs, "price", "priceType");

        record.setProvince(province);
        record.setCounty(county);
        record.setCity(displayCity(city, county, province));
        record.setDate(hBaseService.getString(rs, "base", "date"));
        record.setPrice(hBaseService.getDouble(rs, "price", "price"));
        record.setPriceType(priceType);
        record.setUnit(priceType);
        record.setSource(hBaseService.getString(rs, "meta", "source"));
        return record;
    }

    /**
     * 获取最新价格数据
     */
    public Map<String, Object> getLatestPrices(String province, String city, String category, String classification) {
        List<PriceRecord> records = loadCleanRecords(20000).stream()
                .filter(r -> matchFilters(r, province, city, category, classification))
                .sorted(Comparator.comparing(PriceRecord::getDate, Comparator.nullsLast(String::compareTo)).reversed())
                .limit(50)
                .collect(Collectors.toList());

        Map<String, Object> result = new HashMap<>();
        result.put("code", 200);
        result.put("message", "success");
        result.put("data", records);
        return result;
    }

    /**
     * 获取历史价格数据
     */
        public Map<String, Object> getHistoryPrices(String province, String city,
                              String category, String classification,
                              String startDate, String endDate) {
        List<PriceRecord> records = loadCleanRecords(20000).stream()
            .filter(r -> matchFilters(r, province, city, category, classification))
                .filter(r -> r.getDate() != null && r.getDate().compareTo(startDate) >= 0 && r.getDate().compareTo(endDate) <= 0)
                .sorted(Comparator.comparing(PriceRecord::getDate))
                .collect(Collectors.toList());

        Map<String, Object> result = new HashMap<>();
        result.put("code", 200);
        result.put("message", "success");
        result.put("data", records);
        return result;
    }

    /**
     * 获取价格趋势数据
     */
    public Map<String, Object> getPriceTrend(String province, String category, String classification, String startDate, String endDate) {
        Map<String, List<Double>> grouped = new HashMap<>();
        for (PriceRecord record : loadCleanRecords(20000)) {
            String date = record.getDate();
            Double price = record.getPrice();
            if (date == null || price == null) {
                continue;
            }
            if (!matchFilters(record, province, null, category, classification)) {
                continue;
            }
            if (date.compareTo(startDate) < 0 || date.compareTo(endDate) > 0) {
                continue;
            }
            grouped.computeIfAbsent(date, k -> new ArrayList<>()).add(price);
        }

        List<Map<String, Object>> trend = grouped.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .map(e -> {
                    Map<String, Object> m = new HashMap<>();
                    m.put("date", e.getKey());
                    m.put("price", e.getValue().stream().mapToDouble(x -> x).average().orElse(0.0));
                    return m;
                }).collect(Collectors.toList());

        Map<String, Object> result = new HashMap<>();
        result.put("code", 200);
        result.put("message", "success");
        result.put("data", trend);
        return result;
    }

    /**
     * 获取价格分布数据
     */
    public Map<String, Object> getPriceDistribution(String date, String category, String classification) {
        Map<String, List<Double>> grouped = new HashMap<>();
        for (PriceRecord record : loadCleanRecords(20000)) {
            if (record.getDate() == null || !record.getDate().equals(date)) {
                continue;
            }
            if (!matchFilters(record, null, null, category, classification)) {
                continue;
            }
            String province = record.getProvince();
            Double price = record.getPrice();
            if (province != null && price != null) {
                grouped.computeIfAbsent(province, k -> new ArrayList<>()).add(price);
            }
        }

        List<Map<String, Object>> distribution = grouped.entrySet().stream().map(e -> {
            Map<String, Object> item = new HashMap<>();
            item.put("name", e.getKey());
            item.put("value", e.getValue().stream().mapToDouble(x -> x).average().orElse(0.0));
            return item;
        }).collect(Collectors.toList());

        Map<String, Object> result = new HashMap<>();
        result.put("code", 200);
        result.put("message", "success");
        result.put("data", distribution);
        return result;
    }

    /**
     * 获取价格对比数据
     */
    public Map<String, Object> getPriceCompare(String category, String classification, String startDate, String endDate) {
        Map<String, List<Double>> grouped = new HashMap<>();
        for (PriceRecord record : loadCleanRecords(20000)) {
            String date = record.getDate();
            if (date == null || date.compareTo(startDate) < 0 || date.compareTo(endDate) > 0) {
                continue;
            }
            if (!matchFilters(record, null, null, category, classification)) {
                continue;
            }
            String province = record.getProvince();
            Double price = record.getPrice();
            if (province != null && price != null) {
                grouped.computeIfAbsent(province, k -> new ArrayList<>()).add(price);
            }
        }

        List<Map<String, Object>> data = grouped.entrySet().stream().map(e -> {
            Map<String, Object> m = new HashMap<>();
            m.put("province", e.getKey());
            m.put("avgPrice", e.getValue().stream().mapToDouble(x -> x).average().orElse(0.0));
            m.put("count", e.getValue().size());
            return m;
        }).sorted((a, b) -> Double.compare((double) b.get("avgPrice"), (double) a.get("avgPrice")))
          .collect(Collectors.toList());

        Map<String, Object> result = new HashMap<>();
        result.put("code", 200);
        result.put("message", "success");
        result.put("data", data);
        return result;
    }

    /**
     * 获取筛选项元数据
     */
    public Map<String, Object> getFilterOptions() {
        Set<String> categories = new TreeSet<>();
        Set<String> classifications = new TreeSet<>();
        Set<String> provinces = new TreeSet<>();

        for (PriceRecord record : loadCleanRecords(20000)) {
            if (record.getCategory() != null && !record.getCategory().isEmpty()) {
                categories.add(record.getCategory());
            }
            if (record.getClassification() != null && !record.getClassification().isEmpty()) {
                classifications.add(record.getClassification());
            }
            if (record.getProvince() != null && !record.getProvince().isEmpty()) {
                provinces.add(record.getProvince());
            }
        }

        Map<String, Object> data = new HashMap<>();
        data.put("categories", new ArrayList<>(categories));
        data.put("classifications", new ArrayList<>(classifications));
        data.put("provinces", new ArrayList<>(provinces));

        Map<String, Object> result = new HashMap<>();
        result.put("code", 200);
        result.put("message", "success");
        result.put("data", data);
        return result;
    }
}
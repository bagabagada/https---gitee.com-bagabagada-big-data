package com.bigdata.service;

import org.apache.hadoop.hbase.client.Result;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.*;

/**
 * 数据链路健康状态服务
 */
@Service
public class DataHealthService {

    @Autowired
    private HBaseService hBaseService;

    private Map<String, Object> tableStat(String simpleTable, String dateFamily, String dateQualifier) {
        List<Result> rows = hBaseService.scan(hBaseService.tableName(simpleTable), null, 100000);
        String latest = null;
        for (Result rs : rows) {
            String d = hBaseService.getString(rs, dateFamily, dateQualifier);
            if (d != null && (latest == null || d.compareTo(latest) > 0)) {
                latest = d;
            }
        }

        Map<String, Object> stat = new HashMap<>();
        stat.put("table", hBaseService.tableName(simpleTable));
        stat.put("rowCount", rows.size());
        stat.put("latestDate", latest == null ? "N/A" : latest);
        stat.put("status", rows.isEmpty() ? "empty" : "ok");
        return stat;
    }

    public Map<String, Object> getHealth() {
        Map<String, Object> data = new HashMap<>();
        List<Map<String, Object>> tables = new ArrayList<>();

        tables.add(tableStat("clean_detail", "base", "date"));
        tables.add(tableStat("hot_query", "base", "date"));
        tables.add(tableStat("analysis", "base", "year_month"));
        tables.add(tableStat("forecast", "base", "date"));

        int total = 0;
        int ok = 0;
        for (Map<String, Object> t : tables) {
            total += (int) t.get("rowCount");
            if ("ok".equals(t.get("status"))) {
                ok++;
            }
        }

        data.put("tables", tables);
        data.put("totalRows", total);
        data.put("tablesHealthy", ok);
        data.put("health", ok >= 3 ? "healthy" : "warning");
        data.put("checkedAt", new Date().toString());

        Map<String, Object> result = new HashMap<>();
        result.put("code", 200);
        result.put("message", "success");
        result.put("data", data);
        return result;
    }
}

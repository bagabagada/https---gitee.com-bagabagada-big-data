package com.bigdata.service;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.filter.PrefixFilter;
import org.apache.hadoop.hbase.util.Bytes;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import javax.annotation.PreDestroy;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * HBase 访问服务
 */
@Service
public class HBaseService {

    @Value("${hbase.zookeeper-quorum:localhost}")
    private String zkQuorum;

    @Value("${hbase.zookeeper-property.clientPort:2181}")
    private String zkPort;

    @Value("${hbase.namespace:pork_price}")
    private String namespace;

    private Connection connection;

    private synchronized void initConnection() throws IOException {
        if (connection != null && !connection.isClosed()) {
            return;
        }
        Configuration config = HBaseConfiguration.create();
        config.set("hbase.zookeeper.quorum", zkQuorum);
        config.set("hbase.zookeeper.property.clientPort", zkPort);
        connection = ConnectionFactory.createConnection(config);
    }

    public String tableName(String simpleName) {
        return namespace + ":" + simpleName;
    }

    public List<Result> scan(String tableName, String prefix, int limit) {
        List<Result> results = new ArrayList<>();
        try {
            initConnection();
            try (Table table = connection.getTable(TableName.valueOf(tableName))) {
                Scan scan = new Scan();
                if (prefix != null && !prefix.isEmpty()) {
                    scan.setFilter(new PrefixFilter(Bytes.toBytes(prefix)));
                }
                if (limit > 0) {
                    scan.setLimit(limit);
                }
                try (ResultScanner scanner = table.getScanner(scan)) {
                    for (Result r : scanner) {
                        results.add(r);
                    }
                }
            }
        } catch (Exception ignored) {
            // HBase 不可用时返回空数据，避免接口整体失败
        }
        return results;
    }

    public String getString(Result r, String family, String qualifier) {
        byte[] v = r.getValue(Bytes.toBytes(family), Bytes.toBytes(qualifier));
        return v == null ? null : Bytes.toString(v);
    }

    public Double getDouble(Result r, String family, String qualifier) {
        String s = getString(r, family, qualifier);
        if (s == null || s.isEmpty()) {
            return null;
        }
        try {
            return Double.parseDouble(s);
        } catch (Exception e) {
            return null;
        }
    }

    public Integer getInt(Result r, String family, String qualifier) {
        String s = getString(r, family, qualifier);
        if (s == null || s.isEmpty()) {
            return null;
        }
        try {
            return Integer.parseInt(s);
        } catch (Exception e) {
            return null;
        }
    }

    @PreDestroy
    public void close() {
        if (connection != null) {
            try {
                connection.close();
            } catch (IOException ignored) {
            }
        }
    }
}

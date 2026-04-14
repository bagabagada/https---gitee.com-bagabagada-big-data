package com.bigdata.controller;

import com.bigdata.service.PriceService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;
import java.util.Map;

/**
 * 价格数据控制器
 */
@RestController
@RequestMapping(value = "/api/price", produces = "application/json;charset=UTF-8")
@CrossOrigin(origins = "*")
public class PriceController {

    @Autowired
    private PriceService priceService;

    /**
     * 获取最新价格数据
     */
    @GetMapping("/latest")
    public Map<String, Object> getLatestPrices(
            @RequestParam(required = false) String province,
            @RequestParam(required = false) String city,
            @RequestParam(required = false) String category,
            @RequestParam(required = false, name = "Classification") String classification) {
        return priceService.getLatestPrices(province, city, category, classification);
    }

    /**
     * 获取历史价格数据
     */
    @GetMapping("/history")
    public Map<String, Object> getHistoryPrices(
            @RequestParam(required = false) String province,
            @RequestParam(required = false) String city,
            @RequestParam(required = false) String category,
            @RequestParam(required = false, name = "Classification") String classification,
            @RequestParam String startDate,
            @RequestParam String endDate) {
        return priceService.getHistoryPrices(province, city, category, classification, startDate, endDate);
    }

    /**
     * 获取价格趋势数据
     */
    @GetMapping("/trend")
    public Map<String, Object> getPriceTrend(
            @RequestParam(required = false) String province,
            @RequestParam(required = false) String category,
            @RequestParam(required = false, name = "Classification") String classification,
            @RequestParam String startDate,
            @RequestParam String endDate) {
        return priceService.getPriceTrend(province, category, classification, startDate, endDate);
    }

    /**
     * 获取价格分布数据（用于地图/热力图）
     */
    @GetMapping("/distribution")
    public Map<String, Object> getPriceDistribution(
            @RequestParam String date,
            @RequestParam(required = false) String category,
            @RequestParam(required = false, name = "Classification") String classification) {
        return priceService.getPriceDistribution(date, category, classification);
    }

    /**
     * 获取价格对比数据
     */
    @GetMapping("/compare")
    public Map<String, Object> getPriceCompare(
            @RequestParam(required = false) String category,
            @RequestParam(required = false, name = "Classification") String classification,
            @RequestParam String startDate,
            @RequestParam String endDate) {
        return priceService.getPriceCompare(category, classification, startDate, endDate);
    }

    /**
     * 获取筛选项元数据
     */
    @GetMapping("/filters")
    public Map<String, Object> getFilterOptions() {
        return priceService.getFilterOptions();
    }
}